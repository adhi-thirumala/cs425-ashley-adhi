use std::{
  collections::{HashMap, HashSet},
  path::PathBuf,
  sync::{Arc, Mutex},
};

use drainstorm_shared::{
  Ack, ToDrop, Tuple, cell_service_client::CellServiceClient, mode::Mode,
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
  Output { from: Uuid, tuples: Vec<Tuple> },
  Reset,
}
pub type ForwardSender = mpsc::Sender<Forward>;

#[derive(Clone)]
pub struct DropShared {
  pub in_progress: InProgress,
  pub forward: ForwardSender,
  pub mode: SharedMode,
  pub dkvs: Client,
  pub alive: Alive,
  pub done: Done,
}
