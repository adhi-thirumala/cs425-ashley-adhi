use std::{collections::HashMap, sync::Arc, time::Duration};

use arc_swap::ArcSwap;
use dkvs_client::Client;
use drainstorm_shared::{Ack, AckStatus, ProcessRequest, Tuple, cell_service_client::CellServiceClient};
use tokio::{sync::mpsc, time::Instant};
use tokio_stream::{StreamExt, wrappers::ReceiverStream};
use tonic::transport::Channel;
use uuid::Uuid;

use crate::{
  topology::{Route, Topo},
  types::{Alive, Cells, Forward},
};

const RESEND_AFTER: Duration = Duration::from_secs(5);
const RESEND_CHECK: Duration = Duration::from_secs(1);

struct Unacked {
  from: Uuid,
  tuple: Tuple,
  sent_at: Instant,
}

enum StreamEvent {
  Ack { ack: Ack, generation: u64 },
  Closed { vm: u64, generation: u64 },
}

enum Sent {
  Sent,
  Failed,
  Last,
  Unknown,
}

struct Downstreams {
  cells: Cells,
  open: HashMap<u64, (u64, mpsc::Sender<ProcessRequest>)>,
  next_generation: u64,
  first_live: u64,
  events: mpsc::UnboundedSender<StreamEvent>,
}

impl Downstreams {
  async fn send(&mut self, vm: u64, req: ProcessRequest) -> bool {
    if !self.open.contains_key(&vm) {
      let Some(client) = self.cells.get(&vm).cloned() else {
        log(&format!("no client for vm {vm}"));
        return false;
      };
      let generation = self.next_generation;
      self.next_generation += 1;
      let tx = open_stream(vm, generation, client, self.events.clone());
      self.open.insert(vm, (generation, tx));
    }

    let tx = self.open[&vm].1.clone();
    if tx.send(req).await.is_err() {
      self.open.remove(&vm);
      return false;
    }
    true
  }

  fn reset(&mut self) {
    self.open.clear();
    self.first_live = self.next_generation;
  }

  fn live(&self, generation: u64) -> bool {
    generation >= self.first_live
  }

  fn closed(&mut self, vm: u64, generation: u64) {
    if self.open.get(&vm).is_some_and(|(g, _)| *g == generation) {
      self.open.remove(&vm);
    }
  }
}

fn open_stream(
  vm: u64,
  generation: u64,
  mut client: CellServiceClient<Channel>,
  events: mpsc::UnboundedSender<StreamEvent>,
) -> mpsc::Sender<ProcessRequest> {
  let (tx, rx) = mpsc::channel(1024);
  tokio::spawn(async move {
    match client.process(ReceiverStream::new(rx)).await {
      Ok(response) => {
        let mut acks = response.into_inner();
        while let Some(Ok(ack)) = acks.next().await {
          if events.send(StreamEvent::Ack { ack, generation }).is_err() {
            return; // forwarder gone
          }
        }
      }
      Err(e) => log(&format!("failed to open Process stream to vm {vm}: {e}")),
    }
    let _ = events.send(StreamEvent::Closed { vm, generation });
  });
  tx
}

async fn send_tuple(topo: &ArcSwap<Topo>, downstreams: &mut Downstreams, from: &Uuid, tuple: &Tuple) -> Sent {
  // cloned out so the ArcSwap guard isn't held across the send
  let dest = match topo.load().get_next_drop(from, &tuple.key) {
    Route::Next(dest) => dest.clone(),
    Route::Last => return Sent::Last,
    Route::Unknown => return Sent::Unknown,
  };
  let req = ProcessRequest {
    dest: dest.id,
    tuple: Some(tuple.clone()),
  };
  if downstreams.send(dest.vm, req).await {
    Sent::Sent
  } else {
    Sent::Failed
  }
}

pub async fn forwarder(
  mut outputs: mpsc::Receiver<Forward>,
  topo: Arc<ArcSwap<Topo>>,
  cells: Cells,
  dkvs: Client,
  alive: Alive,
) {
  let (events_tx, mut events) = mpsc::unbounded_channel();
  let mut downstreams = Downstreams {
    cells,
    open: HashMap::new(),
    next_generation: 0,
    first_live: 0,
    events: events_tx,
  };
  let mut unacked: HashMap<Vec<u64>, Unacked> = HashMap::new();
  let mut check = tokio::time::interval(RESEND_CHECK);

  loop {
    tokio::select! {
      output = outputs.recv() => {
        let (from, tuples) = match output {
          None => break,
          Some(Forward::Output { from, tuples }) => (from, tuples),
          Some(Forward::Reset) => {
            unacked.clear();
            downstreams.reset();
            continue;
          }
        };

        for tuple in tuples {
          let Some(id) = tuple.id.clone() else {
            log("output tuple missing id");
            continue;
          };
          match send_tuple(&topo, &mut downstreams, &from, &tuple).await {
            Sent::Last => write_final(&dkvs, &alive, &tuple).await,
            Sent::Unknown => log("output from a drop not in the topology"),
            Sent::Sent | Sent::Failed => {
              let sent_at = Instant::now();
              unacked.insert(id.path, Unacked { from, tuple, sent_at });
            }
          }
        }
      }

      Some(event) = events.recv() => match event {
        StreamEvent::Ack { generation, .. } if !downstreams.live(generation) => {}
        StreamEvent::Ack { ack: Ack { id: Some(id), status }, .. } if status == AckStatus::Ok as i32 => {
          unacked.remove(&id.path);
        }
        StreamEvent::Ack { .. } => {}
        StreamEvent::Closed { vm, generation } => downstreams.closed(vm, generation),
      },

      _ = check.tick() => {
        let now = Instant::now();
        let mut gone = vec![];
        for (path, u) in unacked.iter_mut().filter(|(_, u)| now - u.sent_at >= RESEND_AFTER) {
          match send_tuple(&topo, &mut downstreams, &u.from, &u.tuple).await {
            Sent::Sent | Sent::Failed => u.sent_at = now,
            Sent::Unknown => gone.push(path.clone()),
            Sent::Last => gone.push(path.clone()),
          }
        }
        for path in gone {
          log("dropping unacked tuple with no route");
          unacked.remove(&path);
        }
      }
    }
  }
}

/// stub: last stage's outputs go to the job's output (DKVS, prefixed by dkvs_dest_file)
// TODO: needs the dest file name, which DropSpec doesn't carry yet
async fn write_final(dkvs: &Client, alive: &Alive, tuple: &Tuple) {}

fn log(msg: &str) {}
