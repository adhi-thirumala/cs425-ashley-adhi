use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering::Relaxed;
use std::time::{Duration, SystemTime};

use crate::constants;
use crate::gossip::check_fail;
use crate::types::health::membership_service_client::MembershipServiceClient;
use crate::types::health::{GossipRequest, Node};
use crate::types::{Health, Member, Status, SusList, health};
use anyhow::{Result, anyhow, bail};
use dshared::MAX_MESSAGE_SIZE;
use prost_types::Timestamp;
use rand::seq::IteratorRandom;
use tokio::sync::mpsc::{self, Sender};
use tokio::sync::oneshot;
use tonic::transport::{Channel, Endpoint};
use tracing::info;

pub(crate) type Rpc = MembershipServiceClient<Channel>;

/// Lazy: dials on the first RPC and redials after a failure, so one channel serves an address for
/// the life of the process.
pub(crate) fn rpc(addr: SocketAddr) -> Rpc {
  let channel = Endpoint::from_shared(format!("http://{addr}"))
    .expect("a SocketAddr is a valid URI authority")
    .connect_timeout(Duration::from_secs(5))
    // bounds RPCs over a connection whose peer vanished without a RST
    .timeout(Duration::from_secs(5))
    .connect_lazy();
  MembershipServiceClient::new(channel)
    .max_decoding_message_size(MAX_MESSAGE_SIZE)
    .max_encoding_message_size(MAX_MESSAGE_SIZE)
}

/// bespoke data structure nonsense
pub struct MembershipList {
  map: HashMap<Member, usize>,
  arr: Vec<(Member, Health, Sender<Health>)>,
  me: Member,
  counter: u64,
  suspicion_enabled: Arc<AtomicBool>,
  suspects: Arc<SusList>,
  /// keyed by address, not `Member`, so a rejoin reuses the channel; never pruned (one per address)
  channels: HashMap<SocketAddr, Rpc>,
}

pub enum MembershipListCommand {
  Merge(GossipRequest),
  // Get(Member, oneshot::Sender<Option<Health>>),
  MarkDead {
    member: Member,
    health: Health,
  },
  MarkSus {
    member: Member,
    health: Health,
  },
  Delete {
    member: Member,
    health: Health,
    success: oneshot::Sender<bool>,
  },
  Targets(oneshot::Sender<Vec<(Member, Rpc)>>),
  AliveList {
    sender: oneshot::Sender<GossipRequest>,
    increment: bool,
  },
  AliveListMembers {
    sender: oneshot::Sender<Vec<Member>>,
  },
  List(oneshot::Sender<GossipRequest>),
  ConfigList(oneshot::Sender<Vec<Rpc>>),
  Increment,
  Switch(bool),
}

impl MembershipList {
  pub fn new(port: u16, suspicion_enabled: Arc<AtomicBool>, suspects: Arc<SusList>) -> Self {
    Self {
      map: HashMap::new(),
      arr: Vec::new(),
      me: Member::me(port),
      counter: 0,
      suspicion_enabled,
      suspects,
      channels: HashMap::new(),
    }
  }

  pub async fn start(
    &mut self,
    mut receiver: mpsc::Receiver<MembershipListCommand>,
    sender: mpsc::Sender<MembershipListCommand>,
  ) -> Result<()> {
    loop {
      let Some(command) = receiver.recv().await else {
        continue;
      };
      match command {
        MembershipListCommand::Merge(new_list) => self.merge(new_list, &sender).await?,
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
          .send(self.get_targets())
          .map_err(|_| anyhow!("failed to send back to request caller"))?,
        MembershipListCommand::AliveList { sender, increment } => {
          if increment {
            self.increment();
          }
          sender
            .send(self.alive_list())
            .map_err(|_| anyhow!("failed to send back to request caller"))?
        }
        MembershipListCommand::ConfigList(sender) => sender
          .send(self.config_targets())
          .map_err(|_| anyhow!("failed to send back to request caller"))?,
        MembershipListCommand::Increment => self.increment(),
        MembershipListCommand::Switch(suspicion_enabled) => self.switch(suspicion_enabled).await?,
        MembershipListCommand::List(sender) => sender
          .send(self.list())
          .map_err(|_| anyhow!("failed to send back to request caller"))?,
        MembershipListCommand::MarkSus { member, health } => self.mark_sus(member, health),
        MembershipListCommand::AliveListMembers { sender } => sender
          .send(self.alive_list_machines())
          .map_err(|_| anyhow!("failed to send back to request caller"))?,
      };
    }
  }

  async fn merge(
    &mut self,
    incoming: GossipRequest,
    sender: &mpsc::Sender<MembershipListCommand>,
  ) -> Result<()> {
    for node in incoming.nodes {
      let sus = node.sus();
      let addr = node.socket_addr()?;
      let timestamp = match node.time {
        Some(t) => t
          .try_into()
          .map_err(|_| anyhow!("could not convert node timestamp"))?,
        None => bail!("node is missing timestamp"),
      };
      let member = Member { addr, timestamp };
      if member == self.me {
        continue;
      }
      match self.map.get(&member) {
        Some(idx) => {
          self.update(*idx, sus.into(), node.counter).await?;
        }
        None => {
          let health = Health {
            sus: sus.into(),
            counter: node.counter,
          };
          info!(
            "Node <{}, {}, {:?}> has joined",
            member.addr.ip(),
            member.addr.port(),
            member.timestamp
          );
          if health.sus == Status::Suspicious {
            self.suspects.list.push((member, SystemTime::now()));
          }
          self.insert(member, health, sender.clone());
        }
      }
    }
    Ok(())
  }

  fn mark_dead(&mut self, member: Member, health: Health) {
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

  fn mark_sus(&mut self, member: Member, health: Health) {
    let Some(idx) = self.map.get(&member) else {
      return;
    };
    let Some(val) = self.arr.get_mut(*idx) else {
      return;
    };
    if health.counter >= val.1.counter {
      if val.1.sus != Status::Suspicious {
        self.suspects.list.push((val.0, SystemTime::now()));
      }
      val.1.sus = Status::Suspicious;
    }
  }

  fn alive_list(&self) -> GossipRequest {
    let mut nodes = self
      .arr
      .iter()
      .filter(|val| val.1.sus == Status::Alive)
      .map(|val| Node {
        time: Some(Timestamp::from(val.0.timestamp)),
        port: val.0.addr.port().into(),
        sus: health::Status::from(val.1.sus).into(),
        counter: val.1.counter,
        addr: Some(val.0.addr.ip().into()),
      })
      .collect::<Vec<_>>();
    //push self
    nodes.push(Node {
      time: Some(Timestamp::from(self.me.timestamp)),
      port: self.me.addr.port().into(),
      sus: health::Status::Alive.into(),
      counter: self.counter,
      addr: Some(self.me.addr.ip().into()),
    });
    GossipRequest { nodes }
  }

  fn alive_list_machines(&self) -> Vec<Member> {
    let mut nodes = self
      .arr
      .iter()
      .filter(|val| val.1.sus == Status::Alive)
      .map(|val| val.0)
      .collect::<Vec<_>>();
    //push self
    nodes.push(self.me);
    nodes
  }

  // it turns out we should not disseminate failure messages, and only disseminate alive and suspicion
  fn list(&self) -> GossipRequest {
    let mut nodes = self
      .arr
      .iter()
      .filter(|val| val.1.sus != Status::Failed)
      .map(|val| Node {
        time: Some(Timestamp::from(val.0.timestamp)),
        port: val.0.addr.port().into(),
        sus: health::Status::from(val.1.sus).into(),
        counter: val.1.counter,
        addr: Some(val.0.addr.ip().into()),
      })
      .collect::<Vec<_>>();
    //push self
    nodes.push(Node {
      time: Some(Timestamp::from(self.me.timestamp)),
      port: self.me.addr.port().into(),
      sus: health::Status::Alive.into(),
      counter: self.counter,
      addr: Some(self.me.addr.ip().into()),
    });
    GossipRequest { nodes }
  }

  fn get_targets(&self) -> Vec<(Member, Rpc)> {
    self
      .arr
      .iter()
      .filter(|entry| entry.1.sus == Status::Alive)
      .sample(&mut rand::rng(), constants::FANOUT)
      .into_iter()
      .map(|entry| (entry.0, self.channel(entry.0)))
      .collect()
  }

  fn config_targets(&self) -> Vec<Rpc> {
    self
      .arr
      .iter()
      .filter(|item| item.1.sus == Status::Alive)
      .map(|item| self.channel(item.0))
      .collect()
  }

  fn channel(&self, member: Member) -> Rpc {
    self.channels[&member.addr].clone()
  }

  fn increment(&mut self) {
    self.counter += 1;
  }

  // fn get(&mut self, member: Member) -> Option<Health> {
  //   match self.map.get(&member) {
  //     Some(val) => Some(self.arr[*val].1),
  //     None => None,
  //   }
  // }

  async fn update(&mut self, idx: usize, sus: Status, counter: u64) -> Result<()> {
    let suspicion = self.suspicion_enabled.load(Relaxed);
    let Some(val) = self.arr.get_mut(idx) else {
      bail!("updated index that doesn't exist");
    };
    if !suspicion && counter == val.1.counter && sus == Status::Alive && val.1.sus == Status::Alive
    {
      val.2.send(val.1).await?;
    } else if (!suspicion && counter > val.1.counter)
      || (suspicion
        && ((sus == Status::Failed)
          || (counter == val.1.counter && sus == Status::Suspicious)
          || (counter > val.1.counter)))
    {
      if sus == Status::Suspicious && val.1.sus != Status::Suspicious {
        self.suspects.list.push((val.0, SystemTime::now()));
      }
      val.1.sus = sus;
      val.1.counter = counter;
      val.2.send(val.1).await?;
    }
    Ok(())
  }

  fn insert(
    &mut self,
    member: Member,
    health: Health,
    sender: mpsc::Sender<MembershipListCommand>,
  ) {
    self.map.insert(member, self.arr.len());
    let addr = member.addr;
    self.channels.entry(addr).or_insert_with(|| rpc(addr));
    let (tx, rx) = mpsc::channel(4);
    let sender = sender.clone();
    let suspicion_enabled_clone = self.suspicion_enabled.clone();
    tokio::spawn(
      async move { check_fail(member, health, sender, rx, suspicion_enabled_clone).await },
    );
    self.arr.push((member, health, tx));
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
        member.addr.ip(),
        member.addr.port(),
        member.timestamp
      );
      return true;
    }
    false
  }

  async fn switch(&mut self, suspicion_enabled: bool) -> Result<()> {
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
      entry.1.counter = 0;
      if entry.1.sus == not_status {
        entry.1.sus = status;
      }
      entry.2.send(entry.1).await?;
    }
    self.suspicion_enabled.store(suspicion_enabled, Relaxed);
    Ok(())
  }
}
