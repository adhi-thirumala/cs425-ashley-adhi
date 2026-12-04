use std::{
  collections::HashMap,
  sync::{Arc, Mutex},
};

use drainstorm_shared::{
  Ack, AckStatus, FromDrop, Output, ToDrop, Tuple, TupleId, drop_service_server::DropService,
  from_drop,
};
use tokio::sync::mpsc;
use tokio_stream::{StreamExt, wrappers::ReceiverStream};
use tonic::{Request, Response, Status, Streaming};
use uuid::Uuid;

pub type AckSender = mpsc::Sender<Result<Ack, Status>>;
pub type PendingAcks = Arc<Mutex<HashMap<Vec<u64>, AckSender>>>;
pub struct Forward {
  pub from: Uuid,
  pub tuple: Tuple,
}
pub type ForwardSender = mpsc::Sender<Forward>;

pub struct DDropServer {
  id: Uuid,
  receiver: Mutex<Option<mpsc::Receiver<Result<ToDrop, Status>>>>,
  pending_acks: PendingAcks,
  forward: ForwardSender,
}

impl DDropServer {
  pub fn new(
    id: Uuid,
    receiver: mpsc::Receiver<Result<ToDrop, Status>>,
    pending_acks: PendingAcks,
    forward: ForwardSender,
  ) -> Self {
    Self {
      id,
      receiver: Mutex::new(Some(receiver)),
      pending_acks,
      forward,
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
    let from_drop = request.into_inner();

    let receiver = self
      .receiver
      .lock()
      .unwrap()
      .take()
      .ok_or_else(|| Status::already_exists("drop already connected"))?;

    tokio::spawn(handle_from_drop(
      self.id,
      from_drop,
      self.pending_acks.clone(),
      self.forward.clone(),
    ));

    Ok(ReceiverStream::new(receiver).into())  // such that the cell sends directly to the drop
  }
}

async fn handle_from_drop(
  id: Uuid,
  mut from_drop: Streaming<FromDrop>,
  pending_acks: PendingAcks,
  forward: ForwardSender,
) {
  while let Some(msg) = from_drop.next().await {
    let Ok(msg) = msg else {
      log("drop stream failed");
      break;
    };

    match msg.msg {
      Some(from_drop::Msg::Output(Output { input, tuples })) => {
        let Some(input) = input else {
          log("output missing input id");
          continue;
        };

        durably_log(&input, &tuples).await;

        let ack_tx = pending_acks.lock().unwrap().remove(&input.path);
        match ack_tx {
          Some(ack_tx) => {
            let ack = Ack {
              id: Some(input),
              status: AckStatus::Ok as i32,
            };
            if ack_tx.send(Ok(ack)).await.is_err() {
              log("upstream ack stream closed");
            }
          }
          None => log("no pending ack for input"),
        }

        for tuple in tuples {
          if forward.send(Forward { from: id, tuple }).await.is_err() {
            log("forwarder gone");
            return;
          }
        }
      }
      Some(from_drop::Msg::Ack(_)) => {}
      None => log("empty FromDrop"),
    }
  }
}

/// stub: persist (input id, outputs) so they survive a crash, e.g. via dkvs
// TODO(later): the cell owns durable logs on behalf of its drops (drops are stateless).
//   - one log per drop (keyed by DropId), holding processed input ids + their outputs
//   - on drop (re)start, the cell replays its log: skip inputs already processed,
//     re-forward logged outputs that weren't acked downstream
//   - exactly-once dedup in feed_tuples checks this log before handing a tuple to the drop
async fn durably_log(input: &TupleId, outputs: &[Tuple]) {}

fn log(msg: &str) {}
