use std::{
  collections::{HashMap, HashSet},
  path::PathBuf,
  sync::{Arc, Mutex},
};

use drainstorm_shared::{
  Ack, Rejection, ToDrop, Tuple, cell_service_client::CellServiceClient, mode::Mode,
};
use arc_swap::ArcSwap;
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
}

pub type Alive = Arc<[Member]>;

pub type SharedMode = Arc<ArcSwap<Mode>>;

pub type Cells = HashMap<u64, CellServiceClient<Channel>>;

pub type DropSender = mpsc::Sender<Result<ToDrop, Status>>;
pub type DropReceiver = mpsc::Receiver<Result<ToDrop, Status>>;
pub type DropServerHandle = JoinHandle<Result<(), tonic::transport::Error>>;

pub type Done = Arc<Mutex<HashMap<Uuid, HashSet<Vec<u64>>>>>;

pub type AckSender = mpsc::Sender<Result<Ack, Status>>;
pub type InProgress = Arc<Mutex<HashMap<Uuid, HashMap<Vec<u64>, AckSender>>>>;

pub enum Forward {
  /// a drop's outputs, and the stage they go to (fixed when the drop starts, so outputs still
  /// route after the drop leaves the topology, e.g. while draining)
  Output { next_stage: usize, tuples: Vec<Tuple> },
  Reset,
}
pub type ForwardSender = mpsc::Sender<Forward>;

/// duplicates rejected since the last rate report; sent to the eye with it (the leader's audit
/// trail records every rejection, with the vm and task that rejected it)
pub type Rejections = Arc<Mutex<Vec<Rejection>>>;

#[derive(Clone)]
pub struct DropShared {
  pub in_progress: InProgress,
  pub forward: ForwardSender,
  pub mode: SharedMode,
  pub dkvs: Client,
  pub alive: Alive,
  pub done: Done,
}
