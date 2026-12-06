use std::{
  collections::HashMap,
  sync::atomic::{AtomicU64, Ordering},
};

use tokio::{sync::oneshot, task::JoinHandle};
use uuid::Uuid;

use crate::types::DropSender;

pub struct DropInfo {
  pub sender: DropSender,
  pub kill: oneshot::Sender<()>,
  pub watcher: JoinHandle<()>,
  pub instance: u64,
  /// Source drop only: the task feeding it lines from the input file.
  pub feeder: Option<JoinHandle<()>>,
}

pub fn next_instance() -> u64 {
  static NEXT: AtomicU64 = AtomicU64::new(0);
  NEXT.fetch_add(1, Ordering::Relaxed)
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

  pub fn remove_instance(&mut self, id: &Uuid, instance: u64) -> bool {
    if self.drops.get(id).is_some_and(|info| info.instance == instance) {
      self.drops.remove(id);
      true
    } else {
      false
    }
  }

  pub fn take_all(&mut self) -> Vec<(Uuid, DropInfo)> {
    self.drops.drain().collect()
  }

  pub fn sender(&self, id: &Uuid) -> Option<DropSender> {
    self.drops.get(id).map(|info| info.sender.clone())
  }
}
