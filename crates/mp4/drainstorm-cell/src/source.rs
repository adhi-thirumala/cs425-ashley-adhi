//! Feeds the source drop. The cell (not the drop) reads `input_src_file` and pushes one tuple per
//! line into the source drop, an identity operator, so the source stays stateless like every
//! other drop: the cell owns its rate, its progress (via acks), and later its durable log.

use std::{
  io::Write as _,
  sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
  },
  time::Duration,
};

use bytes::{BufMut, Bytes, BytesMut};
use drainstorm_shared::{Ack, SourceSpec, ToDrop, Tuple, TupleBatch, tid::Tid, to_drop};
use tokio::{
  fs::File,
  io::AsyncReadExt,
  sync::mpsc,
  time::{self, MissedTickBehavior},
};
use tonic::Status;
use uuid::Uuid;

use crate::types::{DropSender, InProgress};

/// Max lines handed to the source drop but not yet acked (logged by the cell and handed to the
/// forwarder). Bounds the work in flight; big enough that the source never waits on a single
/// batch's DKVS write.
const WINDOW: usize = 16384;

/// Lines per message to the source drop when unthrottled. Throttled (INPUT_RATE), each line is
/// sent on its own tick.
const BATCH: usize = 512;

/// The file is read this much at a time; every line is a zero-copy slice of a chunk.
const CHUNK: usize = 1 << 20;

pub struct SourceLines {
  file: File,
  buf: BytesMut,
  eof: bool,
}

impl SourceLines {
  /// the next line, without its `\n` (or `\r\n`); None at the end of the file
  async fn next_line(&mut self) -> std::io::Result<Option<Bytes>> {
    let mut searched = 0;
    loop {
      if let Some(i) = self.buf[searched..].iter().position(|&b| b == b'\n') {
        let mut line = self.buf.split_to(searched + i + 1);
        line.truncate(searched + i);
        if line.last() == Some(&b'\r') {
          line.truncate(line.len() - 1);
        }
        return Ok(Some(line.freeze()));
      }
      searched = self.buf.len();
      if self.eof {
        return Ok((!self.buf.is_empty()).then(|| self.buf.split().freeze()));
      }
      // a new chunk once the old one is used up; lines handed out keep theirs alive
      self.buf.reserve(CHUNK);
      if self.file.read_buf(&mut self.buf).await? == 0 {
        self.eof = true;
      }
    }
  }
}

pub async fn open(file: &str) -> Result<SourceLines, Status> {
  let f = File::open(file)
    .await
    .map_err(|e| Status::failed_precondition(format!("can't open input file {file}: {e}")))?;
  Ok(SourceLines { file: f, buf: BytesMut::new(), eof: false })
}

/// Line `n` becomes tuple id `[n]`, key `n`, value the line. `rate` caps tuples/sec; unset or 0
/// means unthrottled. Sets `done` once every line is read and acked.
pub async fn feed(
  spec: SourceSpec,
  mut lines: SourceLines,
  drop: DropSender,
  id: Uuid,
  in_progress: InProgress,
  done: Arc<AtomicBool>,
) {
  let mut ticker = spec.rate.filter(|&r| r > 0).map(|r| {
    let mut t = time::interval(Duration::from_secs_f64(1.0 / r as f64));
    t.set_missed_tick_behavior(MissedTickBehavior::Delay);
    t
  });
  let batch_size = if ticker.is_some() { 1 } else { BATCH };
  // acks come in batches (one message per batch the cell flushes), so this never fills
  let (ack_tx, mut acks) = mpsc::channel(WINDOW);
  let mut in_flight = 0usize;
  let mut next = 0u64;
  let mut eof = false;

  while !eof {
    if let Some(t) = &mut ticker {
      t.tick().await;
    }
    while let Ok(ack) = acks.try_recv() {
      in_flight -= acked(ack);
    }
    while in_flight + batch_size > WINDOW {
      // never None: we hold ack_tx
      in_flight -= acks.recv().await.map_or(0, acked);
    }

    // a batch's ids and keys are slices of one buffer each
    let mut ids = BytesMut::with_capacity(batch_size * 8);
    let mut keys = BytesMut::with_capacity(batch_size * 8);
    let mut tuples = Vec::with_capacity(batch_size);
    while tuples.len() < batch_size {
      match lines.next_line().await {
        Ok(Some(line)) => {
          let id = Tid::from_parts(&[next]).unwrap_or_default().split_wire(&mut ids);
          let _ = write!((&mut keys).writer(), "{next}");
          tuples.push(Tuple { id, key: keys.split().freeze(), value: line });
          next += 1;
        }
        Ok(None) => {
          eof = true;
          break;
        }
        Err(e) => {
          log(&format!("reading {}: {e}", spec.file));
          eof = true;
          break;
        }
      }
    }
    if tuples.is_empty() {
      break;
    }

    // this batch is lines first..next
    let n = tuples.len();
    let first = next - n as u64;
    let line_tid = |line: u64| Tid::from_parts(&[line]).unwrap_or_default();
    {
      let mut in_progress = in_progress.lock().unwrap();
      let this_drop = in_progress.entry(id).or_default();
      for line in first..next {
        this_drop.insert(line_tid(line), ack_tx.clone());
      }
    }
    let sent = drop
      .send(Ok(ToDrop {
        msg: Some(to_drop::Msg::Tuples(TupleBatch { tuples })),
      }))
      .await;
    if sent.is_err() {
      log("source drop's channel closed");
      if let Some(this_drop) = in_progress.lock().unwrap().get_mut(&id) {
        for line in first..next {
          this_drop.remove(&line_tid(line));
        }
      }
      return;
    }
    in_flight += n;
  }

  // keep the receiver alive until everything sent is acked, so those ack sends don't fail
  while in_flight > 0 {
    in_flight -= acks.recv().await.map_or(0, acked);
  }
  done.store(true, Ordering::Relaxed);
}

/// how many lines an ack message acks
fn acked(ack: Result<Ack, Status>) -> usize {
  ack.map_or(0, |a| a.ids.len())
}

/// everything logged here is something going wrong (or about to), so warn
fn log(msg: &str) {
  tracing::warn!("{msg}");
}
