use std::{
  collections::HashMap,
  path::PathBuf,
  sync::{
    Arc, Mutex,
    atomic::{AtomicBool, AtomicU64, Ordering},
  },
  time::Duration,
};

use drainstorm_shared::{
  Ack, Rejection, ToDrop, Tuple, cell_service_client::CellServiceClient, mode::Mode, tid::Tid,
};
use arc_swap::ArcSwap;
use rustc_hash::{FxHashMap, FxHashSet};
use dgroup_member::types::Member;
use dkvs_client::Client;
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

/// per-tuple maps and sets are keyed by `Tid` (a Copy value: no allocation per insert) and use
/// FxHash: SipHash showed up in the cell's profile, and tuple ids come from our own pipeline
pub type Done = Arc<Mutex<HashMap<Uuid, FxHashSet<Tid>>>>;

pub type AckSender = mpsc::Sender<Result<Ack, Status>>;
pub type InProgress = Arc<Mutex<HashMap<Uuid, FxHashMap<Tid, AckSender>>>>;

pub enum Forward {
  /// drop `from`'s outputs, and the stage they go to (fixed when the drop starts, so outputs still
  /// route after the drop leaves the topology, e.g. while draining). `track`: exactly-once, so
  /// the acks they get are logged to `from`'s DKVS log
  Output {
    from: Uuid,
    next_stage: usize,
    tuples: Vec<Tuple>,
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
  /// set once this cell's source has read all its input and had every line acked
  pub source_done: Arc<AtomicBool>,
  pub mode: SharedMode,
  pub dkvs: Client,
  pub alive: Alive,
  pub done: Done,
  pub batch: BatchConfig,
}

impl DropShared {
  /// hands drop `from`'s outputs to the forwarder, counting them as outstanding first so the
  /// cell never looks idle while they sit in the channel. false if the forwarder is gone
  pub async fn forward(&self, from: Uuid, next_stage: usize, tuples: Vec<Tuple>) -> bool {
    if tuples.is_empty() {
      return true;
    }
    let track = matches!(**self.mode.load(), Mode::ExactlyOnce(()));
    self.outstanding.fetch_add(tuples.len() as u64, Ordering::Relaxed);
    self
      .forward
      .send(Forward::Output {
        from,
        next_stage,
        tuples,
        track,
      })
      .await
      .is_ok()
  }
}
