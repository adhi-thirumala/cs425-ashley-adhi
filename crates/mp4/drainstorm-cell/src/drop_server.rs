use std::sync::Mutex;

use drainstorm_shared::{
  Ack, AckStatus, FromDrop, Output, ToDrop, drop_service_server::DropService, from_drop,
  mode::Mode,
};
use tokio_stream::{StreamExt, wrappers::ReceiverStream};
use tonic::{Request, Response, Status, Streaming};
use uuid::Uuid;

use crate::{
  durable_log::LogWriter,
  types::{DropReceiver, DropShared, Forward},
};

pub struct DDropServer {
  id: Uuid,
  receiver: Mutex<Option<DropReceiver>>,
  shared: DropShared,
}

impl DDropServer {
  pub fn new(id: Uuid, receiver: DropReceiver, shared: DropShared) -> Self {
    Self {
      id,
      receiver: Mutex::new(Some(receiver)),
      shared,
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
      request.into_inner(),
      self.shared.clone(),
      LogWriter::new(self.id, self.shared.dkvs.clone(), &self.shared.alive),
    ));

    Ok(ReceiverStream::new(receiver).into())
  }
}

async fn handle_from_drop(
  id: Uuid,
  mut from_drop: Streaming<FromDrop>,
  shared: DropShared,
  mut log: LogWriter,
) {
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

        // order matters: log + mark done before acking, so upstream only stops resending
        // once the input is recorded. done is marked before leaving in_progress, so
        // handle_from_cell (which checks in_progress, then done) always sees one of them
        if matches!(**mode.load(), Mode::ExactlyOnce(())) {
          if let Err(e) = log.append(&input.path).await {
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

        if tuples.is_empty() {
          continue;
        }
        if forward.send(Forward::Output { from: id, tuples }).await.is_err() {
          log_msg("forwarder gone");
          return;
        }
      }
      Some(from_drop::Msg::Ack(_)) => {}
      None => log_msg("empty FromDrop"),
    }
  }
}

fn log_msg(msg: &str) {}
