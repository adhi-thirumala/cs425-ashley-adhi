use std::{collections::HashMap, net::IpAddr, time::SystemTime};
use tokio::sync::oneshot;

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
  Get(Member, oneshot::Sender<Health>),
  Delete(Member),
}

impl MembershipList {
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
