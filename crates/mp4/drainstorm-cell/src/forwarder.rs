use std::{
  collections::HashMap,
  sync::{Arc, atomic::Ordering},
  time::Duration,
};

use arc_swap::ArcSwap;
use dgroup_member::types::Member;
use dkvs_client::Client;
use drainstorm_shared::{Ack, AckStatus, ProcessRequest, Tuple, cell_service_client::CellServiceClient};
use tokio::{sync::mpsc, time::Instant};
use tokio_stream::{StreamExt, wrappers::ReceiverStream};
use tonic::transport::Channel;
use uuid::Uuid;

use crate::{
  durable_log::{BatchWriter, ack_prefix, encode_acked},
  topology::{Route, Topo},
  types::{BatchConfig, Cells, Forward, Outstanding},
};

const RESEND_AFTER: Duration = Duration::from_secs(5);
const RESEND_CHECK: Duration = Duration::from_secs(1);

struct Unacked {
  /// the drop that output it
  from: Uuid,
  /// exactly-once: log its ack to `from`'s DKVS log
  track: bool,
  next_stage: usize,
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

async fn send_tuple(topo: &ArcSwap<Topo>, downstreams: &mut Downstreams, next_stage: usize, tuple: &Tuple) -> Sent {
  // cloned out so the ArcSwap guard isn't held across the send
  let dest = match topo.load().route(next_stage, tuple) {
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

fn settle(outstanding: &Outstanding, n: u64) {
  outstanding.fetch_sub(n, Ordering::Relaxed);
}

/// sends every drop's outputs on to the next stage and resends them until acked. exactly-once
/// acks are passed to `ack_logger`, which records them in the sending drop's DKVS log
pub async fn forwarder(
  mut outputs: mpsc::Receiver<Forward>,
  topo: Arc<ArcSwap<Topo>>,
  cells: Cells,
  outstanding: Outstanding,
  acked: mpsc::UnboundedSender<AckLog>,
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
        let (from, next_stage, tuples, track) = match output {
          None => break,
          Some(Forward::Output { from, next_stage, tuples, track }) => (from, next_stage, tuples, track),
          Some(Forward::Forget(from)) => {
            let before = unacked.len();
            unacked.retain(|_, u| u.from != from);
            settle(&outstanding, (before - unacked.len()) as u64);
            let _ = acked.send(AckLog::Forget(from));
            continue;
          }
          Some(Forward::Reset) => {
            unacked.clear();
            downstreams.reset();
            outstanding.store(0, Ordering::Relaxed);
            let _ = acked.send(AckLog::Reset);
            continue;
          }
        };

        for tuple in tuples {
          let Some(id) = tuple.id.clone() else {
            log("output tuple missing id");
            settle(&outstanding, 1);
            continue;
          };
          match send_tuple(&topo, &mut downstreams, next_stage, &tuple).await {
            // final-stage drops store their own output (handle_from_drop), so this shouldn't happen
            Sent::Last => {
              log("final output reached the forwarder; dropped");
              settle(&outstanding, 1);
            }
            // Unknown: the stage has no drops right now; keep it and retry, never drop it
            Sent::Sent | Sent::Failed | Sent::Unknown => {
              let sent_at = Instant::now();
              let unacked_tuple = Unacked { from, track, next_stage, tuple, sent_at };
              // the same output again (its input was reprocessed): counted once, kept once
              if unacked.insert(id.path, unacked_tuple).is_some() {
                settle(&outstanding, 1);
              }
            }
          }
        }
      }

      Some(event) = events.recv() => match event {
        StreamEvent::Ack { generation, .. } if !downstreams.live(generation) => {}
        StreamEvent::Ack { ack: Ack { id: Some(id), status }, .. } if status == AckStatus::Ok as i32 => {
          if let Some(u) = unacked.remove(&id.path) {
            settle(&outstanding, 1);
            if u.track {
              let _ = acked.send(AckLog::Acked(u.from, id.path));
            }
          }
        }
        StreamEvent::Ack { .. } => {}
        StreamEvent::Closed { vm, generation } => downstreams.closed(vm, generation),
      },

      _ = check.tick() => {
        let now = Instant::now();
        for u in unacked.values_mut().filter(|u| now - u.sent_at >= RESEND_AFTER) {
          // Last can't happen here (next_stage doesn't change, and Last outputs never get in)
          send_tuple(&topo, &mut downstreams, u.next_stage, &u.tuple).await;
          u.sent_at = now;
        }
      }
    }
  }
}

pub enum AckLog {
  /// drop `from`'s output `path` was acked by the next stage
  Acked(Uuid, Vec<u64>),
  /// drop `from` died: flush what's buffered for it and close its writer, so a run restarted on
  /// this cell counts the batches afresh
  Forget(Uuid),
  Reset,
}

/// batches acked outputs into each sending drop's `{id}#ACK` log (spec: a task tracks which of its
/// tuples the next stage has processed). losing a buffered ack only means a restarted drop
/// resends that output, which the next stage rejects as a duplicate
pub async fn ack_logger(
  mut acks: mpsc::UnboundedReceiver<AckLog>,
  dkvs: Client,
  alive: Arc<[Member]>,
  batch: BatchConfig,
) {
  let mut buffered: HashMap<Uuid, (Vec<u8>, usize)> = HashMap::new();
  let mut writers: HashMap<Uuid, BatchWriter> = HashMap::new();
  let mut tick = tokio::time::interval(batch.max_delay);

  let flush = async |id: Uuid, lines: Vec<u8>, writers: &mut HashMap<Uuid, BatchWriter>| {
    let writer = writers
      .entry(id)
      .or_insert_with(|| BatchWriter::new(ack_prefix(&id), dkvs.clone(), &alive, None));
    if let Err(e) = writer.write(&lines).await {
      log(&format!("failed to log acks for drop {id}: {e}"));
    }
  };

  loop {
    tokio::select! {
      msg = acks.recv() => match msg {
        None => break,
        Some(AckLog::Acked(from, path)) => {
          let (lines, n) = buffered.entry(from).or_default();
          encode_acked(&path, lines);
          *n += 1;
          if *n >= batch.max_entries {
            let (lines, _) = buffered.remove(&from).unwrap_or_default();
            flush(from, lines, &mut writers).await;
          }
        }
        Some(AckLog::Forget(from)) => {
          if let Some((lines, _)) = buffered.remove(&from) {
            flush(from, lines, &mut writers).await;
          }
          writers.remove(&from);
        }
        Some(AckLog::Reset) => {
          buffered.clear();
          writers.clear();
        }
      },
      _ = tick.tick() => {
        for (id, (lines, _)) in std::mem::take(&mut buffered) {
          flush(id, lines, &mut writers).await;
        }
      }
    }
  }
}

fn log(msg: &str) {
  tracing::warn!("{msg}");
}
