use anyhow::{Result, anyhow, bail};
use atomic_float::AtomicF32;
use prost_types::Timestamp;
use rand::{rngs::ThreadRng, seq::index::sample};
use std::{collections::HashMap, net::IpAddr, sync::{Arc, atomic::AtomicBool}, time::SystemTime};
use tokio::sync::{mpsc::Sender, oneshot};

use crate::{time, types};

pub mod health {
  tonic::include_proto!("health.v1");
}

#[derive(PartialEq, Eq, Hash, Clone, Copy)]
pub struct Member {
  pub ip: IpAddr,
  pub port: u16,
  pub timestamp: SystemTime,
}

#[derive(Clone, Copy)]
pub struct Health {
  pub sus: Status,
  pub counter: u64,
}

#[derive(PartialEq, Eq, Hash, Clone, Copy)]
pub enum Status {
  Alive,
  Suspicious,
  Failed,
}

/// bespoke data structure nonsense
pub struct MembershipList {
  pub map: HashMap<Member, usize>,
  pub arr: Vec<(Member, Health, Sender<Health>)>,
}

pub enum MembershipListCommand {
  Merge(health::GossipRequest),
  Get(Member, oneshot::Sender<Option<Health>>),
  MarkDead {
    member: Member,
    health: Health,
  },
  Delete {
    member: Member,
    health: Health,
    success: oneshot::Sender<bool>,
  },
  Targets(oneshot::Sender<Vec<Member>>),
  AliveList(oneshot::Sender<health::GossipRequest>),
  Inc {
    member: Member,
  },
}

impl MembershipList {
  pub fn new() -> Self {
    Self {
      map: HashMap::new(),
      arr: Vec::new(),
    }
  }

  pub fn get(&mut self, member: Member) -> Option<Health> {
    return match self.map.get(&member) {
      Some(val) => Some(self.arr[*val].1),
      None => None,
    };
  }

  pub fn update(&mut self, idx: usize, sus: Status, counter: u64) -> Result<()> {
    if counter > self.arr[idx].1.counter {
      let Some(val) = self.arr.get_mut(idx) else {
        bail!("updated index that doesn't exist");
      };
      val.1.sus = sus;
      val.1.counter = counter;
      val.2.blocking_send(val.1)?;
    }
    return Ok(());
  }

  pub fn insert(&mut self, member: Member, health: Health, sender: Sender<Health>) {
    self.map.insert(member, self.arr.len());
    self.arr.push((member, health, sender));
  }

  pub fn delete(&mut self, member: Member, health: Health) -> bool {
    let idx = match self.map.get(&member) {
      Some(idx) => *idx,
      None => {
        return false;
      }
    };
    if let Some(entry) = self.map.get_mut(&(self.arr[self.arr.len() - 1].0)) {
      *entry = idx;
    }
    if health.counter >= self.arr[idx].1.counter {
      self.arr.swap_remove(idx);
      self.map.remove(&member);
      return true;
    }
    return false;
  }

  pub fn mark_dead(&mut self, member: Member, health: Health) {
    let Some(idx) = self.map.get(&member) else {
      return;
    };
    let Some(val) = self.arr.get_mut(*idx) else {
      return;
    };
    if health.counter >= val.1.counter {
      val.1.sus = Status::Failed;
    }
  }

  pub fn alive_list(&self) -> health::GossipRequest {
    let mut nodes: Vec<health::Node> = Vec::new();
    self.arr.iter().for_each(|val| {
      nodes.push(health::Node {
        time: Some(Timestamp::from(val.0.timestamp)),
        port: val.0.port.into(),
        sus: health::Status::from(val.1.sus).into(),
        counter: val.1.counter,
        addr: Some(val.0.ip.into()),
      });
    });

    health::GossipRequest { nodes }
  }

  pub fn get_targets(&self, rng: &mut ThreadRng) -> Vec<Member> {
    sample(
      rng,
      self
        .arr
        .iter()
        .filter(|entry| entry.1.sus == Status::Alive)
        .count(),
      time::FANOUT,
    ) //don't need to make into a vec, just keep chaining since we can make it an iter for free
    .into_iter()
    .map(|index| self.arr[index].0)
    .collect::<Vec<_>>()
  }

  pub fn increment(&mut self, member: Member) {
    let Some(idx) = self.map.get(&member) else {
      return;
    };
    let Some(val) = self.arr.get_mut(*idx) else {
      return;
    };
    val.1.counter += 1; // if a u64 counter increases every 300ns, it takes ~175,000 years to overflow
  }
}

#[derive(Clone)]
pub struct MembershipServer {
  pub(crate) info: Member,
  pub(crate) suspicion_enabled: Arc<AtomicBool>,
  pub(crate) drop_rate: Arc<AtomicF32>,
  pub(crate) list: Sender<MembershipListCommand>,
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
  type Error = anyhow::Error;
  fn try_from(value: health::node::Addr) -> Result<Self, Self::Error> {
    match value {
      health::node::Addr::V4(num) => Ok(IpAddr::V4(num.into())),
      health::node::Addr::V6(items) => {
        let nums: [u8; 16] = items
          .try_into()
          .map_err(|_| anyhow!("malformed v6 array"))?;
        Ok(IpAddr::V6(nums.into()))
      }
    }
  }
}
