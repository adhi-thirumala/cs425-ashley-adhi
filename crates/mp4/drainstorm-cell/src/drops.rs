use std::collections::HashMap;

use drainstorm_shared::ToDrop;
use tokio::{process::Child, sync::mpsc, task::JoinHandle};
use tonic::Status;
use uuid::Uuid;

pub type DropSender = mpsc::Sender<Result<ToDrop, Status>>;

pub struct DropInfo {
  pub server: JoinHandle<Result<(), tonic::transport::Error>>,
  pub child: Child, 
  pub sender: DropSender,
  /// Source drop only: the task feeding it lines from the input file.
  pub feeder: Option<JoinHandle<()>>,
}

#[derive(Default)]
pub struct Drops {
  drops: HashMap<Uuid, DropInfo>,
}

impl Drops {
  pub fn add(&mut self, id: Uuid, info: DropInfo) {
    self.drops.insert(id, info);
  }

  pub fn remove(&mut self, id: &Uuid) -> Option<DropInfo> {
    self.drops.remove(id)
  }

  pub fn take_all(&mut self) -> Vec<(Uuid, DropInfo)> {
    self.drops.drain().collect()
  }

  pub fn sender(&self, id: &Uuid) -> Option<DropSender> {
    self.drops.get(id).map(|info| info.sender.clone())
  }
}
