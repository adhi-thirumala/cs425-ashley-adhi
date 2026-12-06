//! Feeds the source drop. The cell (not the drop) reads `input_src_file` and pushes one tuple per
//! line into the source drop, an identity operator, so the source stays stateless like every
//! other drop: the cell owns its rate, its progress (via acks), and later its durable log.

use std::{
  sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
  },
  time::Duration,
};

use drainstorm_shared::{SourceSpec, ToDrop, Tuple, TupleId, to_drop};
use tokio::{
  fs::File,
  io::{AsyncBufReadExt, BufReader, Lines},
  sync::mpsc,
  time::{self, MissedTickBehavior},
};
use tonic::Status;
use uuid::Uuid;

use crate::types::{DropSender, InProgress};

/// Max lines handed to the source drop but not yet acked (output logged by the cell). Also the
/// ack channel's capacity, so `handle_from_drop` never blocks sending us an ack.
const WINDOW: usize = 128;

pub type SourceLines = Lines<BufReader<File>>;

pub async fn open(file: &str) -> Result<SourceLines, Status> {
  let f = File::open(file)
    .await
    .map_err(|e| Status::failed_precondition(format!("can't open input file {file}: {e}")))?;
  Ok(BufReader::new(f).lines())
}

/// Line `n` becomes tuple id `[n]`, key `<file>:<n>`, value the line. `rate` caps tuples/sec;
/// unset or 0 means unthrottled. Sets `done` once every line is read and acked.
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
  let (ack_tx, mut acks) = mpsc::channel(WINDOW);
  let mut in_flight = 0usize;

  for n in 0u64.. {
    let line = match lines.next_line().await {
      Ok(Some(line)) => line,
      Ok(None) => break,
      Err(e) => {
        log(&format!("reading {}: {e}", spec.file));
        break;
      }
    };
    if let Some(t) = &mut ticker {
      t.tick().await;
    }
    while acks.try_recv().is_ok() {
      in_flight -= 1;
    }
    if in_flight == WINDOW {
      // never None: we hold ack_tx
      acks.recv().await;
      in_flight -= 1;
    }

    in_progress.lock().unwrap().entry(id).or_default().insert(vec![n], ack_tx.clone());
    let tuple = Tuple {
      id: Some(TupleId { path: vec![n] }),
      key: format!("{}:{n}", spec.file),
      value: line.into_bytes(),
    };
    let sent = drop
      .send(Ok(ToDrop {
        msg: Some(to_drop::Msg::Tuple(tuple)),
      }))
      .await;
    if sent.is_err() {
      log("source drop's channel closed");
      if let Some(this_drop) = in_progress.lock().unwrap().get_mut(&id) {
        this_drop.remove([n].as_slice());
      }
      return;
    }
    in_flight += 1;
  }

  // keep the receiver alive until everything sent is acked, so those ack sends don't fail
  while in_flight > 0 {
    acks.recv().await;
    in_flight -= 1;
  }
  done.store(true, Ordering::Relaxed);
}

/// everything logged here is something going wrong (or about to), so warn
fn log(msg: &str) {
  tracing::warn!("{msg}");
}
