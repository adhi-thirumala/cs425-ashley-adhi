use std::{
  collections::HashMap,
  path::PathBuf,
  sync::{Arc, Mutex},
};

use drainstorm_shared::{
  Ack, ToDrop, Tuple, cell_service_client::CellServiceClient, mode::Mode,
};
use tokio::sync::mpsc;
use tonic::{Status, transport::Channel};
use uuid::Uuid;

pub struct CellInfo {
  pub vm: u8,
  pub mode: Mode,
  pub machines: PathBuf,
  pub cell_port: u16,
}

pub type Cells = HashMap<u64, CellServiceClient<Channel>>;

pub type DropSender = mpsc::Sender<Result<ToDrop, Status>>;
pub type DropReceiver = mpsc::Receiver<Result<ToDrop, Status>>;

pub type AckSender = mpsc::Sender<Result<Ack, Status>>;
pub type PendingAcks = Arc<Mutex<HashMap<Vec<u64>, AckSender>>>;

pub enum Forward {
  Output { from: Uuid, tuple: Tuple },
  Reset,
}
pub type ForwardSender = mpsc::Sender<Forward>;
