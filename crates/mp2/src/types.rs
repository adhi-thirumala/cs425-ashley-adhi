use prost_types::Timestamp;
use rand::{rngs::ThreadRng, seq::index::sample};
use std::{collections::HashMap, net::IpAddr, time::SystemTime};
use tokio::sync::{mpsc, oneshot};

use crate::{gossip::check_fail, time, types};

pub mod health {
  tonic::include_proto!("health.v1");
}

#[derive(PartialEq, Eq, Hash, Clone)]
pub struct Member {
  pub ip: IpAddr,
  pub port: u16,
  pub timestamp: SystemTime,
}

#[derive(PartialEq, Eq, Hash, Clone)]
pub struct Health {
  pub sus: Status,
  pub counter: u64,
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
  Get(Member, oneshot::Sender<Option<Health>>),
  MarkDead(Member),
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

  // should restart t_fail
  pub fn update(&mut self, idx: usize, member: Member, health: Health) {
    if health.counter > self.arr[idx].1.counter {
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

  pub fn mark_dead(&mut self, member: Member) {
    let Some(idx) = self.map.get(&member) else {
      return;
    };
    let Some(val) = self.arr.get_mut(*idx) else {
      return;
    };
    val.1.sus = Status::Failed;
  }

  pub fn alive_list(&self) -> health::GossipRequest {
    let mut nodes: Vec<health::Node> = Vec::new();
    self.arr.iter().for_each(|val| {
      nodes.push(health::Node {
        time: Some(Timestamp::from(val.0.timestamp)),
        port: val.0.port.into(),
        sus: health::Status::from(val.1.sus.clone()).into(),
        counter: val.1.counter,
        addr: Some(val.0.ip.into()),
      });
    });

    health::GossipRequest { nodes }
  }

  pub fn get_targets(&self, rng: &mut ThreadRng) -> Vec<&Member> {
    sample(rng, self
      .arr
      .iter()
      .filter(|entry| entry.1.sus == Status::Alive)
      .count(), time::FANOUT)
      .into_vec()
      .into_iter()
      .map(|index| &self.arr[index].0)
      .collect::<Vec<_>>()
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

impl From<Status> for health::Status {
  fn from(value: Status) -> Self {
    match value {
      Status::Alive => health::Status::Alive,
      Status::Suspicious => health::Status::Sus,
      Status::Failed => health::Status::Failed,
    }
  }
}

impl From<IpAddr> for health::node::Addr {
  fn from(value: IpAddr) -> Self {
    match value {
      IpAddr::V4(ipv4_addr) => types::health::node::Addr::V4(ipv4_addr.to_bits()),
      IpAddr::V6(ipv6_addr) => types::health::node::Addr::V6(ipv6_addr.octets().to_vec()),
    }
  }
}

impl TryFrom<health::node::Addr> for IpAddr {
  type Error = &'static str;
  fn try_from(value: health::node::Addr) -> Result<Self, Self::Error> {
    match value {
      health::node::Addr::V4(num) => Ok(IpAddr::V4(num.into())),
      health::node::Addr::V6(items) => {
        let nums: [u8; 16] = items.try_into().map_err(|_| "malformed v6 array")?;
        Ok(IpAddr::V6(nums.into()))
      }
    }
  }
}
