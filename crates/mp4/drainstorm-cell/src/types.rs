use std::{
  collections::HashMap,
  path::PathBuf,
  sync::{
    Arc, Mutex,
    atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
  },
  time::Duration,
};

use arc_swap::ArcSwap;
use bytes::Bytes;
use dgroup_member::types::Member;
use dkvs_client::Client;
use drainstorm_shared::{
  Ack, Rejection, ToDrop, Tuple, cell_service_client::CellServiceClient, mode::Mode,
  packed::PackedBatchBuilder, tid::Tid, tid_set::TidSet,
};
use rustc_hash::FxHashMap;
use tokio::{sync::mpsc, task::JoinHandle};
use tonic::{Status, transport::Channel};
use uuid::Uuid;

pub struct CellInfo {
  pub vm: u8,
  pub machines: PathBuf,
  pub cell_port: u16,
  pub leader: u64,
  pub eye_port: u16,
  pub batch: BatchConfig,
}

/// when a drop's processed inputs (and the acks its outputs get) are flushed to DKVS: after
/// `max_entries` of them, or `max_delay` after the first unflushed one, whichever comes first.
/// `max_entries = 1` writes every tuple on its own. upstream resends after 5s, so keep
/// `max_delay` well under that
#[derive(Clone, Copy, Debug)]
pub struct BatchConfig {
  pub max_entries: usize,
  pub max_delay: Duration,
}

pub type Alive = Arc<[Member]>;

pub type SharedMode = Arc<ArcSwap<Mode>>;

pub type Cells = HashMap<u64, CellServiceClient<Channel>>;

pub type DropSender = mpsc::Sender<Result<ToDrop, Status>>;
pub type DropReceiver = mpsc::Receiver<Result<ToDrop, Status>>;
pub type DropServerHandle = JoinHandle<Result<(), tonic::transport::Error>>;

/// Dense segmented bitset of processed tuple ids per drop (used in exactly-once mode).
pub type Done = Arc<Mutex<HashMap<Uuid, TidSet>>>;

pub type AckSender = mpsc::Sender<Result<Ack, Status>>;

pub struct PendingBatch {
  pub upstream_batch_id: u64,
  pub ack_tx: AckSender,
  /// Optional countdown gate when a batch had both fresh tuples and already-in-progress duplicates;
  /// `None` on the zero-duplicate fast path.
  pub gate: Option<Arc<AtomicUsize>>,
}

pub struct DupWaiter {
  pub ack_tx: AckSender,
  pub upstream_batch_id: u64,
  pub remaining: Arc<AtomicUsize>,
}

#[derive(Default)]
pub struct DropInProgress {
  /// Dense bitset of tids currently in-flight inside this drop (populated in exactly-once mode).
  pub tids: TidSet,
  /// Pending upstream batches keyed by cell-local `local_batch_id` (populated in EO mode).
  pub batches: FxHashMap<u64, PendingBatch>,
  /// Extra ack targets attached ONLY when an already-in-progress duplicate arrives (rare failover path).
  pub dup_waiters: FxHashMap<Tid, Vec<DupWaiter>>,
  /// Total tuples currently in-flight for this drop (fast O(1) read for `report_rates`).
  pub tuple_count: usize,
}

pub type InProgress = Arc<Mutex<HashMap<Uuid, DropInProgress>>>;

pub enum Forward {
  /// Source chunk: raw `\n`-delimited lines `first_line..first_line+count`, routed directly by forwarder.
  SourceChunk {
    from: Uuid,
    next_stage: usize,
    first_line: u64,
    count: u32,
    raw_lines: Bytes,
    track: bool,
  },
  /// Packed output batches from a stage drop (each `Bytes` is a valid `PackedBatch`).
  PackedOutput {
    from: Uuid,
    next_stage: usize,
    batches: Vec<Bytes>,
    count: usize,
    track: bool,
  },
  /// drop `from` died (exactly-once): stop resending its outputs. they are in its DKVS log, and
  /// its restarted run resends whichever were never acked
  Forget(Uuid),
  Reset,
}
pub type ForwardSender = mpsc::Sender<Forward>;

/// outputs handed to the forwarder (counted before the send) and not yet acked downstream; with
/// the in-progress inputs, what the cell reports as outstanding work
pub type Outstanding = Arc<AtomicU64>;

/// duplicates rejected since the last rate report; sent to the eye with it (the leader's audit
/// trail records every rejection, with the vm and task that rejected it)
pub type Rejections = Arc<Mutex<Vec<Rejection>>>;

#[derive(Clone)]
pub struct DropShared {
  pub in_progress: InProgress,
  pub forward: ForwardSender,
  pub outstanding: Outstanding,
  /// set once this cell's source has read all its input and flushed every line to the forwarder
  pub source_done: Arc<AtomicBool>,
  pub mode: SharedMode,
  pub dkvs: Client,
  pub alive: Alive,
  pub done: Done,
  pub batch: BatchConfig,
}

impl DropShared {
  /// Hands a raw source chunk to the forwarder, counting it as outstanding first.
  pub async fn forward_source(
    &self,
    from: Uuid,
    next_stage: usize,
    first_line: u64,
    count: u32,
    raw_lines: Bytes,
  ) -> bool {
    if count == 0 {
      return true;
    }
    let track = matches!(**self.mode.load(), Mode::ExactlyOnce(()));
    self.outstanding.fetch_add(count as u64, Ordering::Relaxed);
    self
      .forward
      .send(Forward::SourceChunk {
        from,
        next_stage,
        first_line,
        count,
        raw_lines,
        track,
      })
      .await
      .is_ok()
  }

  /// Hands packed output batches to the forwarder, counting them as outstanding first.
  pub async fn forward_packed(
    &self,
    from: Uuid,
    next_stage: usize,
    batches: Vec<Bytes>,
    count: usize,
  ) -> bool {
    if count == 0 || batches.is_empty() {
      return true;
    }
    let track = matches!(**self.mode.load(), Mode::ExactlyOnce(()));
    self.outstanding.fetch_add(count as u64, Ordering::Relaxed);
    self
      .forward
      .send(Forward::PackedOutput {
        from,
        next_stage,
        batches,
        count,
        track,
      })
      .await
      .is_ok()
  }

  /// Packs `tuples` (e.g. `replayed.unacked` on restart) into `PackedBatch` chunks and forwards them.
  pub async fn forward_tuples(&self, from: Uuid, next_stage: usize, tuples: Vec<Tuple>) -> bool {
    if tuples.is_empty() {
      return true;
    }
    const CHUNK: usize = 4096;
    for chunk in tuples.chunks(CHUNK) {
      let est: usize = 4
        + chunk
          .iter()
          .map(|t| 9 + t.id.len() + t.key.len() + t.value.len())
          .sum::<usize>();
      let mut builder = PackedBatchBuilder::with_capacity(est);
      for t in chunk {
        builder.push(&t.id, &t.key, &t.value);
      }
      if !self
        .forward_packed(from, next_stage, vec![builder.finish()], chunk.len())
        .await
      {
        return false;
      }
    }
    true
  }
}
