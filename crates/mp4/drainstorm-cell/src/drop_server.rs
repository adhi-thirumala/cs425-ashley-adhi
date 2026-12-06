use std::sync::{Arc, Mutex};

use drainstorm_shared::{
  Ack, AckStatus, FromDrop, Output, ToDrop, Tuple, TupleId, drop_service_server::DropService,
  from_drop, mode::Mode,
};
use tokio::{sync::oneshot, time::Instant};
use tokio_stream::{StreamExt, wrappers::ReceiverStream};
use tonic::{Request, Response, Status, Streaming};
use drainstorm_shared::audit::Audit;
use uuid::Uuid;

use crate::{
  durable_log::{BatchWriter, encode_processed, log_prefix, output_prefix},
  types::{DropReceiver, DropShared},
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
  /// dropped once this run's last batch is flushed, so the cell can wait for that before the
  /// drop restarts (one writer per log)
  flushed: Mutex<Option<oneshot::Sender<()>>>,
}

impl DDropServer {
  pub fn new(
    id: Uuid,
    next_stage: usize,
    receiver: DropReceiver,
    shared: DropShared,
    audit: Arc<Audit>,
    final_output: Option<(String, u64)>,
    log_batches: u64,
    flushed: oneshot::Sender<()>,
  ) -> Self {
    Self {
      id,
      next_stage,
      receiver: Mutex::new(Some(receiver)),
      shared,
      audit,
      final_output,
      log_batches,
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
      shared: shared.clone(),
      audit: self.audit.clone(),
      pending: Vec::new(),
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
  shared: DropShared,
  audit: Arc<Audit>,
  /// processed inputs not yet flushed, with their outputs
  pending: Vec<(TupleId, Vec<Tuple>)>,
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
          Some(Ok(FromDrop { msg: Some(from_drop::Msg::Output(Output { input: Some(input), tuples })) })) => {
            self.pending.push((input, tuples));
            if self.pending.len() >= batch.max_entries {
              self.flush().await;
              deadline = None;
            } else if deadline.is_none() {
              deadline = Some(Instant::now() + batch.max_delay);
            }
          }
          Some(Ok(FromDrop { msg: Some(from_drop::Msg::Ack(_)) })) => {}
          Some(Ok(_)) => log_msg("FromDrop without an output or input id"),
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

  async fn flush(&mut self) {
    if self.pending.is_empty() {
      return;
    }
    let pending = std::mem::take(&mut self.pending);
    let exactly_once = matches!(**self.shared.mode.load(), Mode::ExactlyOnce(()));

    // final stage: the outputs are the job's result, stored to DKVS (one line per output value)
    // and printed to the console
    if let Some(out) = &mut self.final_output {
      let mut lines = Vec::new();
      for value in pending.iter().flat_map(|(_, tuples)| tuples).map(|t| &t.value) {
        lines.extend_from_slice(value);
        lines.push(b'\n');
      }
      if let Err(e) = out.write(&lines).await {
        log_msg(&format!("failed to store final output: {e}"));
      }
      print!("{}", String::from_utf8_lossy(&lines));
    }

    // exactly-once: log the inputs (and the outputs sent on, so a restart can resend unacked
    // ones) before they're marked done and acked, so upstream only stops resending once recorded
    if exactly_once {
      let mut lines = Vec::new();
      for (input, tuples) in &pending {
        let sent_on: &[Tuple] = if self.final_output.is_some() { &[] } else { tuples };
        encode_processed(&input.path, sent_on, &mut lines);
      }
      if let Err(e) = self.log.write(&lines).await {
        // still done in memory (the cell never fails); only a restart elsewhere loses it
        log_msg(&format!("failed to durably log inputs: {e}"));
      }
      let mut done = self.shared.done.lock().unwrap();
      let done = done.entry(self.id).or_default();
      done.extend(pending.iter().map(|(input, _)| input.path.clone()));
    }

    let mut outputs = Vec::new();
    for (input, tuples) in pending.iter() {
      for t in tuples {
        self.audit.log(format_args!(
          "output {:?} key={:?} value={:?} (from input {:?})",
          t.id.as_ref().map(|i| &i.path),
          t.key,
          String::from_utf8_lossy(&t.value),
          input.path,
        ));
      }
      if self.final_output.is_none() {
        outputs.extend(tuples.iter().cloned());
      }
    }
    // forwarded before the inputs leave in_progress, so the cell never reports zero outstanding
    // work while these outputs are in flight
    if !self.shared.forward(self.id, self.next_stage, outputs).await {
      log_msg("forwarder gone");
    }

    // done is marked before leaving in_progress, so handle_from_cell (which checks in_progress,
    // then done) always sees one of them
    for (input, _) in pending {
      let ack_tx = self
        .shared
        .in_progress
        .lock()
        .unwrap()
        .get_mut(&self.id)
        .and_then(|this_drop| this_drop.remove(&input.path));
      match ack_tx {
        Some(ack_tx) => {
          let ack = Ack {
            id: Some(input),
            status: AckStatus::Ok as i32,
          };
          if ack_tx.send(Ok(ack)).await.is_err() {
            log_msg("upstream ack stream closed");
          }
        }
        None => log_msg("no pending ack for input"),
      }
    }
  }
}

/// everything logged here is something going wrong (or about to), so warn
fn log_msg(msg: &str) {
  tracing::warn!("{msg}");
}
