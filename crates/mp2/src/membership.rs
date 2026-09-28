use std::collections::HashMap;

use crate::constants;
use crate::gossip::check_fail;
use crate::types::{Health, Member, Status, health};
use anyhow::Context;
use anyhow::{Result, anyhow, bail};
use prost_types::Timestamp;
use rand::rngs::ThreadRng;
use rand::seq::index::sample;
use tokio::sync::mpsc::{self, Sender};
use tokio::sync::oneshot;
use tracing::info;

/// bespoke data structure nonsense
pub struct MembershipList {
  map: HashMap<Member, usize>,
  arr: Vec<(Member, Health, Sender<Health>)>,
}

pub enum MembershipListCommand {
  Merge(health::GossipRequest),
  // Get(Member, oneshot::Sender<Option<Health>>),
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
  Switch(bool),
}

impl MembershipList {
  pub fn new() -> Self {
    Self {
      map: HashMap::new(),
      arr: Vec::new(),
    }
  }

  pub async fn start(
    &mut self,
    mut receiver: mpsc::Receiver<MembershipListCommand>,
    sender: mpsc::Sender<MembershipListCommand>,
  ) -> Result<()> {
    let mut rng = rand::rng();
    loop {
      let Some(command) = receiver.recv().await else {
        continue;
      };
      match command {
        MembershipListCommand::Merge(new_list) => self.merge(new_list, &sender)?,
        // MembershipListCommand::Get(member, sender) => match self.get(member) {
        //   Some(health) => {
        //     sender
        //       .send(Some(health))
        //       .map_err(|_| anyhow!("failed to send get result back"))?;
        //   }
        //   None => (),
        // },
        MembershipListCommand::MarkDead { member, health } => {
          self.mark_dead(member, health);
        }
        MembershipListCommand::Delete {
          member,
          health,
          success,
        } => {
          success
            .send(self.delete(member, health))
            .map_err(|_| anyhow!("send failed"))?;
        }
        MembershipListCommand::Targets(sender) => sender
          .send(self.get_targets(&mut rng))
          .map_err(|_| anyhow!("failed to send back to request caller"))?,
        MembershipListCommand::AliveList(sender) => sender
          .send(self.alive_list())
          .map_err(|_| anyhow!("failed to send back to request caller"))?,
        MembershipListCommand::Inc { member } => self.increment(member),
        MembershipListCommand::Switch(suspicion_enabled) => self.switch(suspicion_enabled),
      };
    }
  }

  pub fn merge(
    &mut self,
    incoming: health::GossipRequest,
    sender: &mpsc::Sender<MembershipListCommand>,
  ) -> Result<()> {
    incoming.nodes.into_iter().try_for_each(|node| {
      let sus = node.sus();
      let addr = node.addr;
      let ip = addr
        .context("not v4 or v6")?
        .try_into()
        .map_err(|_| anyhow!("failed to convert into ip"))?;

      let port: u16 = node.port.try_into().map_err(|_| anyhow!("too big port"))?;
      let timestamp = match node.time {
        Some(t) => t
          .try_into()
          .map_err(|_| anyhow!("could not convert node timestamp"))?,
        None => bail!("node is missing timestamp"),
      };
      let member = Member {
        ip,
        port,
        timestamp,
      };
      match self.map.get(&member) {
        Some(idx) => {
          self.update(*idx, sus.into(), node.counter)?;
        }
        None => {
          let (tx, rx) = mpsc::channel(32);
          let health = Health {
            sus: sus.into(),
            counter: node.counter,
          };
          info!(
            "Node <{}, {}, {:?}> has joined",
            member.ip, member.port, member.timestamp
          );
          self.insert(member, health, tx.clone());
          let sender = sender.clone();
          tokio::spawn(async move { check_fail(member, health, sender, rx).await });
        }
      }
      Ok(())
    })?;
    Ok(())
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
      constants::FANOUT,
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

  // fn get(&mut self, member: Member) -> Option<Health> {
  //   match self.map.get(&member) {
  //     Some(val) => Some(self.arr[*val].1),
  //     None => None,
  //   }
  // }

  fn update(&mut self, idx: usize, sus: Status, counter: u64) -> Result<()> {
    if counter > self.arr[idx].1.counter {
      let Some(val) = self.arr.get_mut(idx) else {
        bail!("updated index that doesn't exist");
      };
      val.1.sus = sus;
      val.1.counter = counter;
      val.2.blocking_send(val.1)?;
    }
    Ok(())
  }

  fn insert(&mut self, member: Member, health: Health, sender: Sender<Health>) {
    self.map.insert(member, self.arr.len());
    self.arr.push((member, health, sender));
  }

  fn delete(&mut self, member: Member, health: Health) -> bool {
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
      info!(
        "Node <{}, {}, {:?} has been deleted",
        member.ip, member.port, member.timestamp
      );
      return true;
    }
    false
  }

  fn switch(&mut self, suspicion_enabled: bool) {
    let status = if suspicion_enabled {
      Status::Suspicious
    } else {
      Status::Failed
    };
    let not_status = if suspicion_enabled {
      Status::Failed
    } else {
      Status::Suspicious
    };

    for entry in self.arr.iter_mut() {
      entry.1.counter = 0; // does this actually update?
      if entry.1.sus == not_status {
        entry.1.sus = status;
      }
    }
  }
}

impl Default for MembershipList {
  fn default() -> Self {
    Self::new()
  }
}
