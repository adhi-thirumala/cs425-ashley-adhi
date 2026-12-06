use std::sync::{Arc, Mutex};

use drainstorm_shared::{
  Ack, AckStatus, FromDrop, Output, ToDrop, drop_service_server::DropService, from_drop,
  mode::Mode,
};
use tokio_stream::{StreamExt, wrappers::ReceiverStream};
use tonic::{Request, Response, Status, Streaming};
use drainstorm_shared::audit::Audit;
use uuid::Uuid;

use crate::{
  durable_log::{ChunkWriter, output_prefix},
  types::{DropReceiver, DropShared, Forward},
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
}

impl DDropServer {
  pub fn new(
    id: Uuid,
    next_stage: usize,
    receiver: DropReceiver,
    shared: DropShared,
    audit: Arc<Audit>,
    final_output: Option<(String, u64)>,
  ) -> Self {
    Self {
      id,
      next_stage,
      receiver: Mutex::new(Some(receiver)),
      shared,
      audit,
      final_output,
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

    tokio::spawn(handle_from_drop(
      self.id,
      self.next_stage,
      request.into_inner(),
      self.shared.clone(),
      ChunkWriter::log(&self.id, self.shared.dkvs.clone(), &self.shared.alive),
      self.final_output.as_ref().map(|(dest, task)| {
        ChunkWriter::new(output_prefix(dest, *task), self.shared.dkvs.clone(), &self.shared.alive)
      }),
      self.audit.clone(),
    ));

    Ok(ReceiverStream::new(receiver).into())
  }
}

async fn handle_from_drop(
  id: Uuid,
  next_stage: usize,
  mut from_drop: Streaming<FromDrop>,
  shared: DropShared,
  mut log: ChunkWriter,
  mut final_output: Option<ChunkWriter>,
  audit: Arc<Audit>,
) {
  if let Some(out) = &mut final_output
    && let Err(e) = out.open().await
  {
    log_msg(&format!("failed to open final output: {e}"));
  }
  let DropShared { in_progress, forward, mode, done, .. } = shared;
  while let Some(msg) = from_drop.next().await {
    let Ok(msg) = msg else {
      log_msg("drop stream failed");
      break;
    };

    match msg.msg {
      Some(from_drop::Msg::Output(Output { input, tuples })) => {
        let Some(input) = input else {
          log_msg("output missing input id");
          continue;
        };
        let input_path = input.path.clone();

        // final stage: the outputs are the job's result. printed to the console (continuously)
        // and stored to DKVS (one put per input, as `key,value` lines) before the input is
        // marked done and acked, so an acked input's results are always stored
        if let Some(out) = &mut final_output
          && !tuples.is_empty()
        {
          let mut lines = String::new();
          for t in &tuples {
            let line = format!("{},{}", t.key, String::from_utf8_lossy(&t.value));
            println!("{line}");
            lines.push_str(&line);
            lines.push('\n');
          }
          if let Err(e) = out.append(lines.as_bytes()).await {
            log_msg(&format!("failed to store final output: {e}"));
          }
        }

        // order matters: log + mark done before acking, so upstream only stops resending
        // once the input is recorded. done is marked before leaving in_progress, so
        // handle_from_cell (which checks in_progress, then done) always sees one of them
        if matches!(**mode.load(), Mode::ExactlyOnce(())) {
          if let Err(e) = log.append_input(&input.path).await {
            // still done in memory (the cell never fails); only a restart elsewhere loses it
            log_msg(&format!("failed to durably log input: {e}"));
          }
          done.lock().unwrap().entry(id).or_default().insert(input.path.clone());
        }

        let ack_tx = in_progress
          .lock()
          .unwrap()
          .get_mut(&id)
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

        for t in &tuples {
          audit.log(format_args!(
            "output {:?} key={:?} value={:?} (from input {:?})",
            t.id.as_ref().map(|i| &i.path),
            t.key,
            String::from_utf8_lossy(&t.value),
            input_path,
          ));
        }
        // final outputs were stored above; everything else goes on to the next stage
        if tuples.is_empty() || final_output.is_some() {
          continue;
        }
        if forward.send(Forward::Output { next_stage, tuples }).await.is_err() {
          log_msg("forwarder gone");
          return;
        }
      }
      Some(from_drop::Msg::Ack(_)) => {}
      None => log_msg("empty FromDrop"),
    }
  }
}

/// everything logged here is something going wrong (or about to), so warn
fn log_msg(msg: &str) {
  tracing::warn!("{msg}");
}
