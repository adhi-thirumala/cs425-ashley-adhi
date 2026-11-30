use bytes::Bytes;
use clap::{Subcommand, ValueEnum};
use dgroup_member::{MembershipListCommand, types::Member};
use dkvs_client::{
  Client,
  error::{DKVSError, Op},
  hash,
  kv::Mode,
  ring_id,
};
use dshared::repl::Handler;
use hickory_resolver::Resolver;
use std::{collections::HashMap, time::SystemTime};
use tokio::{
  fs,
  sync::{mpsc, oneshot},
  task::JoinSet,
};

use crate::{
  db::Store,
  error::{Result, ServerError},
};

#[derive(Debug, Subcommand)]
#[command(rename_all = "snake_case")]
pub enum Commands {
  #[command(flatten)]
  Dgroup(dgroup_member::command::Commands),
  Put {
    key: String,
    filename: String,
  },
  Get {
    key: String,
    filename: String,
  },
  Ls {
    key: String,
  },
  Liststore,
  Getfromreplica {
    vm: String,
    port: u16,
    key: String,
    filename: String,
  },
  ListMemIds,
  Multiput {
    key: String,
    #[arg(required = true, num_args = 1..)]
    vms: Vec<u16>,
  },
  ConsistencyMode {
    #[arg(value_enum)]
    mode: Consistency,
  },
}

#[derive(ValueEnum, Clone, Copy, Debug)]
pub enum Consistency {
  Strong,
  #[value(name = "eventual-noRR")]
  EventualNoRr,
  #[value(name = "eventual-RR")]
  EventualRr,
}

impl From<Consistency> for Mode {
  fn from(value: Consistency) -> Self {
    match value {
      Consistency::Strong => Mode::Strong,
      Consistency::EventualNoRr => Mode::Eventual,
      Consistency::EventualRr => Mode::EventualRr,
    }
  }
}

pub struct Dkvs {
  pub client: Client,
  pub membership_sender: mpsc::Sender<MembershipListCommand>,
  pub store: Store,
  pub number_map: HashMap<u16, Member>,
  pub machine_num: u16,
  pub dgroup: dgroup_member::command::Context,
}

impl Handler for Dkvs {
  type Cmd = Commands;

  async fn handle(&self, cmd: Commands) -> anyhow::Result<String> {
    let res = match cmd {
      Commands::Dgroup(cmd) => return self.dgroup.handle(cmd).await,
      Commands::Put { key, filename } => self.put(key, filename).await,
      Commands::Get { key, filename } => self.get(key, filename).await,
      Commands::Ls { key } => self.ls(&key),
      Commands::Liststore => self.liststore().await,
      Commands::Getfromreplica {
        vm,
        port,
        key,
        filename,
      } => self.getfromreplica(vm, key, filename, port).await,
      Commands::ListMemIds => self.listmemids().await,
      Commands::Multiput { key, vms } => self.multiput(vms, key).await,
      Commands::ConsistencyMode { mode } => self.consistency_mode(mode).await,
    };
    Ok(res?)
  }
}

async fn write_to_file(filename: &str, bytes: Bytes) -> Result<()> {
  fs::write(filename, bytes)
    .await
    .map_err(|e| ServerError::Io {
      path: filename.into(),
      source: e,
    })
}

impl Dkvs {
  async fn alive(&self) -> Result<Vec<Member>> {
    let (sender, receive) = oneshot::channel();
    self
      .membership_sender
      .send(MembershipListCommand::AliveListMembers { sender })
      .await
      .map_err(|e| ServerError::Membership {
        error: e.to_string(),
      })?;
    receive.await.map_err(|e| ServerError::Membership {
      error: e.to_string(),
    })
  }

  async fn put(&self, key: String, filename: String) -> Result<String> {
    let value = fs::read(&filename).await.map_err(|e| ServerError::Io {
      path: filename.clone().into(),
      source: e,
    })?;
    let acks = self
      .client
      .put(key.clone(), value.into(), &self.alive().await?)
      .await?;
    Ok(format!(
      // maybe do that reverse dns stuff
      "{filename} written with {key} ({}) at nodes {acks:?}",
      hash(&key)
    ))
  }

  async fn get(&self, key: String, filename: String) -> Result<String> {
    match self.client.get(key.clone(), &self.alive().await?).await? {
      Some(entry) => {
        write_to_file(&filename, entry.value).await?;
        Ok(format!(
          "Successful GET, version ({}, {}, {}) value for {key} ({}) stored at {filename}",
          entry.timestamp,
          entry.addr,
          entry.port,
          hash(&key)
        ))
      }
      None => Ok(format!(
        "Successful GET, value for {key} ({}) was NOT FOUND",
        hash(&key)
      )),
    }
  }

  fn ls(&self, key: &str) -> Result<String> {
    let (replicas, _) = self.client.replicas(key, None, Op::Write)?;
    let hashes = replicas
      .into_iter()
      .map(|replica| (replica, ring_id(&replica)))
      .collect::<Vec<_>>();
    Ok(format!(
      "Key {key} ({}) is stored at {hashes:#?}",
      hash(key)
    ))
  }

  async fn liststore(&self) -> Result<String> {
    // machines do not know who they are
    let list = self
      .store
      .get_all()
      .await?
      .into_iter()
      .map(|key| {
        let h = hash(&key);
        (key, h)
      })
      .collect::<Vec<_>>();
    let ring_id = ring_id(&self.number_map[&self.machine_num]);
    Ok(format!(
      "Keys (hash) stored at {}:{} with ring_id {ring_id}\n{list:#?}",
      self.client.ip(),
      self.client.port()
    ))
  }

  async fn getfromreplica(
    &self,
    vm: String, // i suspect this is an annoying string for us
    key: String,
    filename: String,
    port: u16,
  ) -> Result<String> {
    let ip = Resolver::builder_tokio()?
      .build()?
      .lookup_ip(&vm)
      .await?
      .into_iter()
      .next()
      .ok_or(hickory_resolver::net::NetError::NoConnections)?;
    let member = Member {
      ip,
      port,
      timestamp: SystemTime::now(),
    };
    let resp = self
      .client
      .get_from(member, key.clone(), true)
      .await
      .map_err(|e| {
        if e.is_timeout() {
          DKVSError::Timeout {
            op: Op::Read,
            acks: 0,
            needed: 1,
          }
        } else {
          DKVSError::QuorumFailed {
            op: Op::Read,
            acks: 0,
            needed: 1,
            node_errors: vec![e],
          }
        }
      })?;
    match resp.entry {
      Some(entry) => {
        write_to_file(&filename, entry.value).await?;
        Ok(format!(
          "WROTE KEY {key} with VERSION ({}, {}, {}) TO FILE {filename} from {vm}:{port}",
          entry.addr, entry.port, entry.timestamp
        ))
      }
      None => Ok(format!("KEY {key} not NOT FOUND from {vm}:{port}")),
    }
  }

  async fn listmemids(&self) -> Result<String> {
    Ok(format!(
      "alive nodes: {:#?}\n ring: {:#?}",
      self.alive().await?,
      self.client.ring().iter().collect::<Vec<_>>()
    ))
  }

  async fn consistency_mode(&self, mode: Consistency) -> Result<String> {
    let mode: Mode = mode.into();
    let mut tasks = self
      .alive()
      .await?
      .into_iter()
      .map(|member| {
        let client = self.client.clone();
        async move { client.set_mode(member, mode).await.map(|()| member) }
      })
      .collect::<JoinSet<_>>();
    let mut acks = Vec::with_capacity(tasks.len());
    let mut errs = Vec::with_capacity(tasks.len());
    while let Some(val) = tasks.join_next().await {
      match val {
        Ok(Ok(mem)) => acks.push(mem),
        Ok(Err(e)) => {
          tracing::error!("receieved error when updating mode with error {}", e);
          errs.push(e);
        }
        Err(e) => tracing::error!("join error lmao {e}"),
      }
    }
    Ok(format!(
      "switched {acks:#?} to mode {mode:#?}. received errors {errs:#?}"
    ))
  }

  async fn multiput(&self, machines: Vec<u16>, key: String) -> Result<String> {
    let mut tasks = machines
      .into_iter()
      .map(|machine_num| {
        let (client, key) = (self.client.clone(), key.clone());
        let member = self.number_map[&machine_num];
        async move { client.multi_put(member, key).await.map(|()| member) }
      })
      .collect::<JoinSet<_>>();
    let mut acks = Vec::with_capacity(tasks.len());
    let mut errs = Vec::with_capacity(tasks.len());
    while let Some(val) = tasks.join_next().await {
      match val {
        Ok(Ok(mem)) => acks.push(mem),
        Ok(Err(e)) => {
          tracing::error!("receieved error when updating mode with error {}", e);
          errs.push(e);
        }
        Err(e) => tracing::error!("join error lmao {e}"),
      }
    }
    Ok(format!(
      "ran multiput on {acks:#?}, received errors {errs:#?}"
    ))
  }
}
