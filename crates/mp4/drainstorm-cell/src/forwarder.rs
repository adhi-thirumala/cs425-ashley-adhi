use std::{
  collections::HashMap,
  sync::{Arc, atomic::Ordering},
  time::Duration,
};

use arc_swap::ArcSwap;
use bytes::Bytes;
use dgroup_member::types::Member;
use dkvs_client::Client;
use drainstorm_shared::{
  Ack, AckStatus, DropId, ProcessRequest,
  cell_service_client::CellServiceClient,
  packed::{PackedBatchBuilder, PackedBatchRef},
  tid::Tid,
};
use rustc_hash::FxHashMap;
use tokio::{sync::mpsc, time::Instant};
use tokio_stream::{StreamExt, wrappers::ReceiverStream};
use tonic::transport::Channel;
use uuid::Uuid;

use crate::{
  durable_log::{BatchWriter, ack_prefix, encode_acked_batch},
  source,
  topology::{RouteIndex, Topo},
  types::{BatchConfig, Cells, Forward, Outstanding},
};

const RESEND_AFTER: Duration = Duration::from_secs(5);
const RESEND_CHECK: Duration = Duration::from_secs(1);
const WRONG_CELL_MIN_RETRY: Duration = Duration::from_millis(50);

/// While this many outputs await acks, the forwarder takes no new ones: the drops' batchers then
/// block handing it more, which stops them acking their inputs (or granting source credits),
/// exerting end-to-end backpressure.
const MAX_UNACKED: usize = 65_536;

struct UnackedBatch {
  /// the drop that output this batch
  from: Uuid,
  /// exactly-once: log its acks to `from`'s DKVS log
  track: bool,
  next_stage: usize,
  /// valid `PackedBatch` payload
  payload: Bytes,
  count: u32,
  sent_at: Instant,
  /// set when downstream returned `WrongCell` before `WRONG_CELL_MIN_RETRY` elapsed, so the 1s
  /// `check` tick resends promptly without waiting `RESEND_AFTER`
  wrong_cell: bool,
}

enum StreamEvent {
  Ack { ack: Ack, generation: u64 },
  Closed { vm: u64, generation: u64 },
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

fn settle(outstanding: &Outstanding, n: u64) {
  if n > 0 {
    outstanding.fetch_sub(n, Ordering::Relaxed);
  }
}

struct SendState<'a> {
  topo: &'a ArcSwap<Topo>,
  downstreams: &'a mut Downstreams,
  unacked: &'a mut FxHashMap<u64, UnackedBatch>,
  total_unacked: &'a mut usize,
  next_batch_id: &'a mut u64,
  outstanding: &'a Outstanding,
}

async fn route_and_send_source(
  from: Uuid,
  next_stage: usize,
  first_line: u64,
  count: u32,
  raw_lines: Bytes,
  track: bool,
  state: &mut SendState<'_>,
) {
  let sent_at = Instant::now();
  let to_send: Vec<(u64, Option<DropId>, u64, Bytes)> = {
    let topo = state.topo.load();
    let Some(drops) = topo.stage_drops(next_stage) else {
      log("final output reached the forwarder; dropped");
      settle(state.outstanding, count as u64);
      return;
    };
    if drops.is_empty() {
      // Transient topology gap: pack into one batch and keep unacked for the resend timer.
      let mut builder = PackedBatchBuilder::with_capacity(raw_lines.len() + count as usize * 32);
      let mut ibuf = itoa::Buffer::new();
      for (i, line) in source::iter_raw_lines(&raw_lines).enumerate() {
        let n = first_line + i as u64;
        let key = ibuf.format(n).as_bytes();
        let tid = Tid::line_only(n);
        builder.push_tid(&tid, key, line);
      }
      let actual = builder.len();
      if actual < count {
        settle(state.outstanding, (count - actual) as u64);
      }
      if actual > 0 {
        let batch_id = *state.next_batch_id;
        *state.next_batch_id += 1;
        state.unacked.insert(
          batch_id,
          UnackedBatch {
            from,
            track,
            next_stage,
            payload: builder.finish(),
            count: actual,
            sent_at,
            wrong_cell: false,
          },
        );
        *state.total_unacked += actual as usize;
      }
      return;
    }

    let per_drop_cap = (raw_lines.len() / drops.len())
      .saturating_add((count as usize / drops.len()) * 24)
      .saturating_add(64);
    let mut builders: Vec<PackedBatchBuilder> = (0..drops.len())
      .map(|_| PackedBatchBuilder::with_capacity(per_drop_cap))
      .collect();
    let mut ibuf = itoa::Buffer::new();
    let mut routed = 0u32;
    for (i, line) in source::iter_raw_lines(&raw_lines).enumerate() {
      let n = first_line + i as u64;
      let key = ibuf.format(n).as_bytes();
      let tid = Tid::line_only(n);
      if let RouteIndex::Drop(idx) = topo.route_index(next_stage, key, line) {
        builders[idx].push_tid(&tid, key, line);
        routed += 1;
      }
    }
    if routed < count {
      settle(state.outstanding, (count - routed) as u64);
    }

    let mut out = Vec::with_capacity(drops.len());
    for (idx, builder) in builders.into_iter().enumerate() {
      if builder.is_empty() {
        continue;
      }
      let b_count = builder.len();
      let payload = builder.finish();
      let batch_id = *state.next_batch_id;
      *state.next_batch_id += 1;
      state.unacked.insert(
        batch_id,
        UnackedBatch {
          from,
          track,
          next_stage,
          payload: payload.clone(),
          count: b_count,
          sent_at,
          wrong_cell: false,
        },
      );
      *state.total_unacked += b_count as usize;
      out.push((drops[idx].vm, drops[idx].id.clone(), batch_id, payload));
    }
    out
  };

  for (vm, dest, batch_id, packed) in to_send {
    state
      .downstreams
      .send(
        vm,
        ProcessRequest {
          dest,
          tuples: Vec::new(),
          batch_id,
          packed,
        },
      )
      .await;
  }
}

async fn route_and_send_packed(
  from: Uuid,
  next_stage: usize,
  batches: Vec<Bytes>,
  expected_count: usize,
  track: bool,
  state: &mut SendState<'_>,
) {
  let sent_at = Instant::now();
  let to_send: Vec<(u64, Option<DropId>, u64, Bytes)> = {
    let topo = state.topo.load();
    let Some(drops) = topo.stage_drops(next_stage) else {
      log("final output reached the forwarder; dropped");
      settle(state.outstanding, expected_count as u64);
      return;
    };
    if drops.is_empty() {
      let mut stored = 0usize;
      for b in batches {
        let Some(r) = PackedBatchRef::parse(&b) else {
          continue;
        };
        let c = r.len();
        if c == 0 {
          continue;
        }
        let batch_id = *state.next_batch_id;
        *state.next_batch_id += 1;
        state.unacked.insert(
          batch_id,
          UnackedBatch {
            from,
            track,
            next_stage,
            payload: b,
            count: c,
            sent_at,
            wrong_cell: false,
          },
        );
        *state.total_unacked += c as usize;
        stored += c as usize;
      }
      if stored < expected_count {
        settle(state.outstanding, (expected_count - stored) as u64);
      }
      return;
    }

    // Zero-copy fast path when there is a single downstream drop and a single batch
    if drops.len() == 1 && batches.len() == 1 {
      let payload = batches.into_iter().next().unwrap();
      let b_count = PackedBatchRef::parse(&payload).map_or(0, |r| r.len());
      if (b_count as usize) < expected_count {
        settle(state.outstanding, (expected_count - b_count as usize) as u64);
      }
      if b_count == 0 {
        return;
      }
      let batch_id = *state.next_batch_id;
      *state.next_batch_id += 1;
      state.unacked.insert(
        batch_id,
        UnackedBatch {
          from,
          track,
          next_stage,
          payload: payload.clone(),
          count: b_count,
          sent_at,
          wrong_cell: false,
        },
      );
      *state.total_unacked += b_count as usize;
      vec![(drops[0].vm, drops[0].id.clone(), batch_id, payload)]
    } else {
      let total_bytes: usize = batches.iter().map(|b| b.len()).sum();
      let per_drop_cap = (total_bytes / drops.len()).saturating_add(64);
      let mut builders: Vec<PackedBatchBuilder> = (0..drops.len())
        .map(|_| PackedBatchBuilder::with_capacity(per_drop_cap))
        .collect();
      let mut routed = 0usize;
      for b in &batches {
        let Some(r) = PackedBatchRef::parse(b) else {
          continue;
        };
        for t in r.iter() {
          if let RouteIndex::Drop(idx) = topo.route_index(next_stage, t.key, t.value) {
            builders[idx].push(t.id_wire, t.key, t.value);
            routed += 1;
          }
        }
      }
      if routed < expected_count {
        settle(state.outstanding, (expected_count - routed) as u64);
      }

      let mut out = Vec::with_capacity(drops.len());
      for (idx, builder) in builders.into_iter().enumerate() {
        if builder.is_empty() {
          continue;
        }
        let b_count = builder.len();
        let payload = builder.finish();
        let batch_id = *state.next_batch_id;
        *state.next_batch_id += 1;
        state.unacked.insert(
          batch_id,
          UnackedBatch {
            from,
            track,
            next_stage,
            payload: payload.clone(),
            count: b_count,
            sent_at,
            wrong_cell: false,
          },
        );
        *state.total_unacked += b_count as usize;
        out.push((drops[idx].vm, drops[idx].id.clone(), batch_id, payload));
      }
      out
    }
  };

  for (vm, dest, batch_id, packed) in to_send {
    state
      .downstreams
      .send(
        vm,
        ProcessRequest {
          dest,
          tuples: Vec::new(),
          batch_id,
          packed,
        },
      )
      .await;
  }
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
  let mut unacked: FxHashMap<u64, UnackedBatch> = FxHashMap::default();
  let mut total_unacked: usize = 0;
  let mut next_batch_id: u64 = 1;
  let mut check = tokio::time::interval(RESEND_CHECK);

  loop {
    tokio::select! {
      output = outputs.recv(), if total_unacked < MAX_UNACKED => {
        match output {
          None => break,
          Some(Forward::SourceChunk { from, next_stage, first_line, count, raw_lines, track }) => {
            let mut state = SendState {
              topo: &topo,
              downstreams: &mut downstreams,
              unacked: &mut unacked,
              total_unacked: &mut total_unacked,
              next_batch_id: &mut next_batch_id,
              outstanding: &outstanding,
            };
            route_and_send_source(from, next_stage, first_line, count, raw_lines, track, &mut state).await;
          }
          Some(Forward::PackedOutput { from, next_stage, batches, count, track }) => {
            let mut state = SendState {
              topo: &topo,
              downstreams: &mut downstreams,
              unacked: &mut unacked,
              total_unacked: &mut total_unacked,
              next_batch_id: &mut next_batch_id,
              outstanding: &outstanding,
            };
            route_and_send_packed(from, next_stage, batches, count, track, &mut state).await;
          }
          Some(Forward::Forget(from)) => {
            let mut removed_tuples = 0usize;
            unacked.retain(|_, u| {
              if u.from == from {
                removed_tuples += u.count as usize;
                false
              } else {
                true
              }
            });
            total_unacked = total_unacked.saturating_sub(removed_tuples);
            settle(&outstanding, removed_tuples as u64);
            let _ = acked.send(AckLog::Forget(from));
          }
          Some(Forward::Reset) => {
            unacked.clear();
            total_unacked = 0;
            downstreams.reset();
            outstanding.store(0, Ordering::Relaxed);
            let _ = acked.send(AckLog::Reset);
          }
        }
      }

      Some(event) = events.recv() => match event {
        StreamEvent::Ack { generation, .. } if !downstreams.live(generation) => {}
        StreamEvent::Ack { ack: Ack { batch_ids, status, .. }, .. } if status == AckStatus::Ok as i32 => {
          let mut to_log: FxHashMap<Uuid, Vec<Tid>> = FxHashMap::default();
          for batch_id in batch_ids {
            if let Some(u) = unacked.remove(&batch_id) {
              total_unacked = total_unacked.saturating_sub(u.count as usize);
              settle(&outstanding, u.count as u64);
              if u.track
                && let Some(r) = PackedBatchRef::parse(&u.payload)
              {
                let entry = to_log.entry(u.from).or_default();
                entry.reserve(r.len() as usize);
                for t in r.iter() {
                  if let Some(tid) = t.tid() {
                    entry.push(tid);
                  }
                }
              }
            }
          }
          for (from, tids) in to_log {
            if !tids.is_empty() {
              let _ = acked.send(AckLog::Acked(from, tids));
            }
          }
        }
        StreamEvent::Ack { ack: Ack { batch_ids, status, .. }, .. } if status == AckStatus::WrongCell as i32 => {
          let now = Instant::now();
          let mut resend_now = Vec::new();
          for batch_id in batch_ids {
            if let Some(u) = unacked.get_mut(&batch_id) {
              if now.saturating_duration_since(u.sent_at) >= WRONG_CELL_MIN_RETRY {
                resend_now.push(batch_id);
              } else {
                u.wrong_cell = true;
              }
            }
          }
          for batch_id in resend_now {
            if let Some(u) = unacked.remove(&batch_id) {
              total_unacked = total_unacked.saturating_sub(u.count as usize);
              let mut state = SendState {
                topo: &topo,
                downstreams: &mut downstreams,
                unacked: &mut unacked,
                total_unacked: &mut total_unacked,
                next_batch_id: &mut next_batch_id,
                outstanding: &outstanding,
              };
              route_and_send_packed(
                u.from,
                u.next_stage,
                vec![u.payload],
                u.count as usize,
                u.track,
                &mut state,
              )
              .await;
            }
          }
        }
        StreamEvent::Ack { .. } => {}
        StreamEvent::Closed { vm, generation } => downstreams.closed(vm, generation),
      },

      _ = check.tick() => {
        let now = Instant::now();
        let due_ids: Vec<u64> = unacked
          .iter()
          .filter(|(_, u)| u.wrong_cell || now.saturating_duration_since(u.sent_at) >= RESEND_AFTER)
          .map(|(&id, _)| id)
          .collect();
        for batch_id in due_ids {
          if let Some(u) = unacked.remove(&batch_id) {
            total_unacked = total_unacked.saturating_sub(u.count as usize);
            let mut state = SendState {
              topo: &topo,
              downstreams: &mut downstreams,
              unacked: &mut unacked,
              total_unacked: &mut total_unacked,
              next_batch_id: &mut next_batch_id,
              outstanding: &outstanding,
            };
            route_and_send_packed(
              u.from,
              u.next_stage,
              vec![u.payload],
              u.count as usize,
              u.track,
              &mut state,
            )
            .await;
          }
        }
      }
    }
  }
}

pub enum AckLog {
  /// drop `from`'s outputs `tids` were acked by the next stage
  Acked(Uuid, Vec<Tid>),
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
  let mut buffered: HashMap<Uuid, Vec<Tid>> = HashMap::new();
  let mut writers: HashMap<Uuid, BatchWriter> = HashMap::new();
  let mut tick = tokio::time::interval(batch.max_delay);

  let flush = async |id: Uuid, mut tids: Vec<Tid>, writers: &mut HashMap<Uuid, BatchWriter>| {
    if tids.is_empty() {
      return;
    }
    let mut buf = Vec::with_capacity(tids.len().min(4096) * 4 + 32);
    encode_acked_batch(&mut tids, &mut buf);
    let writer = writers
      .entry(id)
      .or_insert_with(|| BatchWriter::new(ack_prefix(&id), dkvs.clone(), &alive, None));
    if let Err(e) = writer.write_bytes(Bytes::from(buf)).await {
      log(&format!("failed to log acks for drop {id}: {e}"));
    }
  };

  loop {
    tokio::select! {
      msg = acks.recv() => match msg {
        None => break,
        Some(AckLog::Acked(from, tids)) => {
          let entry = buffered.entry(from).or_default();
          entry.extend(tids);
          if entry.len() >= batch.max_entries {
            let tids = buffered.remove(&from).unwrap_or_default();
            flush(from, tids, &mut writers).await;
          }
        }
        Some(AckLog::Forget(from)) => {
          if let Some(tids) = buffered.remove(&from) {
            flush(from, tids, &mut writers).await;
          }
          writers.remove(&from);
        }
        Some(AckLog::Reset) => {
          buffered.clear();
          writers.clear();
        }
      },
      _ = tick.tick() => {
        for (id, tids) in std::mem::take(&mut buffered) {
          flush(id, tids, &mut writers).await;
        }
      }
    }
  }
}

fn log(msg: &str) {
  tracing::warn!("{msg}");
}
