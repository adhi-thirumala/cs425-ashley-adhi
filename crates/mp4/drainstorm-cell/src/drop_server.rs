use std::sync::{Arc, Mutex};

use bytes::Bytes;
use drainstorm_shared::{
  Ack, AckStatus, FromDrop, ToDrop, Tuple, drop_service_server::DropService, mode::Mode, tid::Tid,
};
use tokio::{sync::oneshot, time::Instant};
use tokio_stream::{StreamExt, wrappers::ReceiverStream};
use tonic::{Request, Response, Status, Streaming};
use drainstorm_shared::audit::Audit;
use uuid::Uuid;

use crate::{
  durable_log::{BatchWriter, encode_processed, log_prefix, output_prefix},
  types::{AckSender, DropReceiver, DropShared},
};

pub struct DDropServer {
  id: Uuid,
  /// the stage this drop's outputs go to, fixed at start (see Forward::Output)
  next_stage: usize,
  receiver: Mutex<Option<DropReceiver>>,
  shared: DropShared,
  /// this run's audit trail: every output tuple is recorded
  audit: Arc<Audit>,
  /// final stage only: (dkvs_dest_file, output_task). its outputs go to the console and DKVS
  /// instead of the forwarder
  final_output: Option<(String, u64)>,
  /// `{id}#LOG` batches written by earlier runs (from the replay); this run writes after them
  log_batches: u64,
  /// log the outputs sent on (`O` lines), so a restarted run can resend the unacked ones. false
  /// for the source: its outputs are its input lines, which it can always read again from its file
  log_outputs: bool,
  /// dropped once this run's last batch is flushed, so the cell can wait for that before the
  /// drop restarts (one writer per log)
  flushed: Mutex<Option<oneshot::Sender<()>>>,
}

pub struct DropConfig {
  pub id: Uuid,
  pub next_stage: usize,
  pub final_output: Option<(String, u64)>,
  pub log_batches: u64,
  pub log_outputs: bool,
}

impl DDropServer {
  pub fn new(
    config: DropConfig,
    receiver: DropReceiver,
    shared: DropShared,
    audit: Arc<Audit>,
    flushed: oneshot::Sender<()>,
  ) -> Self {
    let DropConfig { id, next_stage, final_output, log_batches, log_outputs } = config;
    Self {
      id,
      next_stage,
      receiver: Mutex::new(Some(receiver)),
      shared,
      audit,
      final_output,
      log_batches,
      log_outputs,
      flushed: Mutex::new(Some(flushed)),
    }
  }
}

#[tonic::async_trait]
impl DropService for DDropServer {
  type RunStream = ReceiverStream<Result<ToDrop, Status>>;
  async fn run(
    &self,
    request: Request<Streaming<FromDrop>>,
  ) -> Result<Response<Self::RunStream>, Status> {
    let receiver = self
      .receiver
      .lock()
      .unwrap()
      .take()
      .ok_or_else(|| Status::already_exists("drop already connected"))?;
    let shared = &self.shared;
    let batcher = Batcher {
      id: self.id,
      next_stage: self.next_stage,
      log: BatchWriter::new(log_prefix(&self.id), shared.dkvs.clone(), &shared.alive, Some(self.log_batches)),
      final_output: self.final_output.as_ref().map(|(dest, task)| {
        BatchWriter::new(output_prefix(dest, *task), shared.dkvs.clone(), &shared.alive, None)
      }),
      log_outputs: self.log_outputs && self.final_output.is_none(),
      source: !self.log_outputs,
      shared: shared.clone(),
      audit: self.audit.clone(),
      pending: Vec::new(),
      outputs: Vec::new(),
    };
    let flushed = self.flushed.lock().unwrap().take();
    tokio::spawn(async move {
      batcher.run(request.into_inner()).await;
      drop(flushed);
    });

    Ok(ReceiverStream::new(receiver).into())
  }
}

/// one drop run's outputs, flushed in batches: its durable log and (final stage) its output are
/// written to DKVS before the inputs are marked done and acked, and before outputs move on
struct Batcher {
  id: Uuid,
  next_stage: usize,
  log: BatchWriter,
  final_output: Option<BatchWriter>,
  /// write `O` lines (see DDropServer::log_outputs); never for the final stage, whose outputs
  /// are stored as the job's result instead
  log_outputs: bool,
  /// the source task (fed by its own cell, not by upstream cells)
  source: bool,
  shared: DropShared,
  audit: Arc<Audit>,
  /// processed inputs not yet flushed: each one's id, its wire id (kept to ack it with, no copy)
  /// and how many of `outputs` (in order) it produced
  pending: Vec<(Tid, Bytes, usize)>,
  outputs: Vec<Tuple>,
}

impl Batcher {
  async fn run(mut self, mut from_drop: Streaming<FromDrop>) {
    if let Some(out) = &mut self.final_output
      && let Err(e) = out.open().await
    {
      log_msg(&format!("failed to open final output: {e}"));
    }
    let batch = self.shared.batch;
    let mut deadline = None;
    loop {
      tokio::select! {
        msg = from_drop.next() => match msg {
          Some(Ok(FromDrop { inputs, counts, outputs })) => {
            if inputs.len() != counts.len() || counts.iter().map(|&c| c as usize).sum::<usize>() != outputs.len() {
              log_msg("malformed FromDrop: inputs, counts and outputs don't line up");
              continue;
            }
            for (wire, count) in inputs.into_iter().zip(counts) {
              match Tid::from_wire(&wire) {
                Some(tid) => self.pending.push((tid, wire, count as usize)),
                None => log_msg("input with a bad tuple id"),
              }
            }
            self.outputs.extend(outputs);
            if self.pending.len() >= batch.max_entries {
              self.flush().await;
              deadline = None;
            } else if deadline.is_none() && !self.pending.is_empty() {
              deadline = Some(Instant::now() + batch.max_delay);
            }
          }
          Some(Err(e)) => {
            log_msg(&format!("drop stream failed: {e}"));
            break;
          }
          None => break,
        },
        _ = tokio::time::sleep_until(deadline.unwrap_or_else(Instant::now)), if deadline.is_some() => {
          self.flush().await;
          deadline = None;
        }
      }
    }
    // whatever the drop sent before it exited still counts as processed
    self.flush().await;
  }

  /// each pending input with the outputs it produced
  fn with_outputs<'a>(
    pending: &'a [(Tid, Bytes, usize)],
    outputs: &'a [Tuple],
  ) -> impl Iterator<Item = (&'a Tid, &'a [Tuple])> {
    pending.iter().scan(0, move |start, (tid, _, count)| {
      let slice = &outputs[*start..*start + count];
      *start += count;
      Some((tid, slice))
    })
  }

  async fn flush(&mut self) {
    if self.pending.is_empty() {
      return;
    }
    let pending = std::mem::take(&mut self.pending);
    let outputs = std::mem::take(&mut self.outputs);
    let exactly_once = matches!(**self.shared.mode.load(), Mode::ExactlyOnce(()));

    // final stage: the outputs are the job's result, stored to DKVS (one line per output value)
    // and printed to the console
    let final_lines = self.final_output.as_ref().map(|_| {
      let mut lines = Vec::with_capacity(outputs.iter().map(|t| t.value.len() + 1).sum());
      for t in &outputs {
        lines.extend_from_slice(&t.value);
        lines.push(b'\n');
      }
      lines
    });
    // exactly-once: log the inputs (and the outputs sent on, so a restart can resend unacked
    // ones) before they're marked done and acked, so upstream only stops resending once recorded
    let log_lines = exactly_once.then(|| {
      let mut lines = Vec::new();
      for (input, sent) in Self::with_outputs(&pending, &outputs) {
        encode_processed(input, if self.log_outputs { sent } else { &[] }, &mut lines);
      }
      lines
    });
    // the two writes go to different keys, so they run concurrently
    let store_output = async {
      if let (Some(out), Some(lines)) = (&mut self.final_output, &final_lines)
        && let Err(e) = out.write(lines).await
      {
        log_msg(&format!("failed to store final output: {e}"));
      }
    };
    let store_log = async {
      if let Some(lines) = &log_lines
        && let Err(e) = self.log.write(lines).await
      {
        // still done in memory (the cell never fails); only a restart elsewhere loses it
        log_msg(&format!("failed to durably log inputs: {e}"));
      }
    };
    tokio::join!(store_output, store_log);
    if let Some(lines) = &final_lines {
      print!("{}", String::from_utf8_lossy(lines));
    }
    // the source has no upstream cell sending it duplicates, so nothing reads its done set
    if exactly_once && !self.source {
      let mut done = self.shared.done.lock().unwrap();
      let done = done.entry(self.id).or_default();
      done.extend(pending.iter().map(|(tid, _, _)| *tid));
    }

    // spec: every output tuple goes in the task's audit trail (one write for the whole batch)
    self.audit.log_all(Self::with_outputs(&pending, &outputs).flat_map(|(input, sent)| {
      sent.iter().map(move |t| OutputLine { tuple: t, input })
    }));

    // forwarded before the inputs leave in_progress, so the cell never reports zero outstanding
    // work while these outputs are in flight
    let outputs = if self.final_output.is_none() { outputs } else { Vec::new() };
    if !self.shared.forward(self.id, self.next_stage, outputs).await {
      log_msg("forwarder gone");
    }

    // done is marked before leaving in_progress, so handle_from_cell (which checks in_progress,
    // then done) always sees one of them. one ack message per upstream stream
    let mut groups: Vec<(AckSender, Vec<Bytes>)> = Vec::new();
    {
      let mut in_progress = self.shared.in_progress.lock().unwrap();
      let mut this_drop = in_progress.get_mut(&self.id);
      for (tid, wire, _) in pending {
        let ack_tx = this_drop.as_mut().and_then(|d| d.remove(&tid));
        match ack_tx {
          Some(tx) => match groups.iter_mut().find(|(g, _)| g.same_channel(&tx)) {
            Some((_, ids)) => ids.push(wire),
            None => groups.push((tx, vec![wire])),
          },
          None => log_msg("no pending ack for input"),
        }
      }
    }
    for (tx, ids) in groups {
      let ack = Ack {
        ids,
        status: AckStatus::Ok as i32,
      };
      if tx.send(Ok(ack)).await.is_err() {
        log_msg("upstream ack stream closed");
      }
    }
  }
}

/// an output's audit line, written straight into the batch's text (no per-tuple String)
struct OutputLine<'a> {
  tuple: &'a Tuple,
  input: &'a Tid,
}

impl std::fmt::Display for OutputLine<'_> {
  fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
    write!(
      f,
      "output {:?} key={:?} value={} (from input {:?})",
      Tid::from_wire(&self.tuple.id).unwrap_or_default(),
      String::from_utf8_lossy(&self.tuple.key),
      String::from_utf8_lossy(&self.tuple.value),
      self.input,
    )
  }
}

/// everything logged here is something going wrong (or about to), so warn
fn log_msg(msg: &str) {
  tracing::warn!("{msg}");
}
