use std::{collections::HashMap, net::IpAddr, time::SystemTime};
use tokio::sync::{mpsc, oneshot};

use crate::gossip::check_fail;

pub mod health {
  tonic::include_proto!("health.v1");
}

#[derive(PartialEq, Eq, Hash, Clone)]
pub struct Member {
  pub ip: IpAddr,
  pub port: u16,
}

#[derive(PartialEq, Eq, Hash, Clone)]
pub struct Health {
  pub timestamp: SystemTime,
  pub sus: Status,
}

#[derive(PartialEq, Eq, Hash, Clone)]
pub enum Status {
  Alive,
  Suspicious,
  Failed,
}

/// bespoke data structure nonsense
pub struct MembershipList {
  map: HashMap<Member, usize>,
  arr: Vec<(Member, Health)>,
}

pub enum MembershipListCommand {
  Merge(health::GossipRequest),
  MarkSuspicious,
  Get(Member, oneshot::Sender<Option<Health>>),
  Delete(Member),
}

impl MembershipList {
  pub fn new() -> Self {
    Self {
      map: HashMap::new(),
      arr: Vec::new(),
    }
  }

  pub fn merge_entry(
    &mut self,
    member: Member,
    health: Health,
    sender: mpsc::Sender<MembershipListCommand>,
  ) {
    match self.map.get(&member) {
      Some(idx) => {
        self.update(*idx, member, health);
      }
      None => {
        self.insert(member.clone(), health.clone());
        tokio::spawn(async move { check_fail(member, health, sender).await });
      }
    }
  }

  /// returns a clone
  pub fn get(&mut self, member: Member) -> Option<Health> {
    return match self.map.get(&member) {
      Some(val) => Some(self.arr[*val].1.clone()),
      None => None,
    };
  }

  pub fn update(&mut self, idx: usize, member: Member, health: Health) {
    if health.timestamp > self.arr[idx].1.timestamp {
      self.arr[idx] = (member, health);
    }
  }

  pub fn insert(&mut self, member: Member, health: Health) {
    self.map.insert(member.clone(), self.arr.len());
    self.arr.push((member, health));
  }

  pub fn delete(&mut self, member: Member) {
    let idx = match self.map.get(&member) {
      Some(num) => *num,
      None => {
        return;
      }
    };
    if let Some(entry) = self.map.get_mut(&(self.arr[self.arr.len() - 1].0)) {
      *entry = idx;
    }
    self.arr.swap_remove(idx);
    self.map.remove(&member);
  }
}

impl Default for MembershipList {
  fn default() -> Self {
    Self::new()
  }
}

impl From<health::Status> for Status {
  fn from(value: health::Status) -> Self {
    match value {
      health::Status::Unspecified => panic!("if we send this intentionally just nuke everything"),
      health::Status::Alive => Self::Alive,
      health::Status::Sus => Self::Suspicious,
      health::Status::Failed => Self::Failed,
    }
  }
}
