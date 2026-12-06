use std::{
  collections::HashMap,
  sync::{
    Arc,
    atomic::{AtomicU64, Ordering},
  },
};

use tokio::{sync::oneshot, task::JoinHandle};
use uuid::Uuid;

use crate::types::DropSender;
use drainstorm_shared::audit::Audit;

pub struct DropInfo {
  pub sender: DropSender,
  pub kill: oneshot::Sender<()>,
  pub watcher: JoinHandle<()>,
  pub instance: u64,
  pub feeder: Option<JoinHandle<()>>,
  pub received: Arc<AtomicU64>,
  /// this run's audit trail
  pub audit: Arc<Audit>,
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

  /// the drop's audit trail, if it's here
  pub fn audit(&self, id: &Uuid) -> Option<Arc<Audit>> {
    self.drops.get(id).map(|info| info.audit.clone())
  }

  pub fn feed(&self, id: &Uuid) -> Option<(DropSender, Arc<AtomicU64>)> {
    self
      .drops
      .get(id)
      .map(|info| (info.sender.clone(), info.received.clone()))
  }

  pub fn take_counts(&self) -> Vec<(Uuid, u64)> {
    self
      .drops
      .iter()
      .map(|(&id, info)| (id, info.received.swap(0, Ordering::Relaxed)))
      .collect()
  }
}
