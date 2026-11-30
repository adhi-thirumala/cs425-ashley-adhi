use std::{collections::HashMap, path::Path};

use bytes::Bytes;
use clap::{Subcommand, ValueEnum};
use dgroup_member::{MembershipListCommand, types::Member};
use dshared::repl::Handler;
use tokio::{
  fs,
  sync::{mpsc, oneshot},
  task::JoinSet,
};

use crate::{
  Client,
  error::{Op, ReplError, ReplResult},
  kv::Mode,
  ring::{hash, ring_id},
};

/// REPL commands that only need a DKVS client, not a local store or membership node.
#[derive(Debug, Subcommand)]
#[command(rename_all = "snake_case")]
pub enum ClientCommands {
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
  Multiput {
    key: String,
    #[arg(required = true, num_args = 1..)]
    vms: Vec<u16>,
  },
  ConsistencyMode {
    #[arg(value_enum)]
    mode: ConsistencyArg,
  },
}

#[derive(ValueEnum, Clone, Copy, Debug)]
pub enum ConsistencyArg {
  Strong,
  #[value(name = "eventual-noRR")]
  EventualNoRr,
  #[value(name = "eventual-RR")]
  EventualRr,
}

impl From<ConsistencyArg> for Mode {
  fn from(value: ConsistencyArg) -> Self {
    match value {
      ConsistencyArg::Strong => Mode::Strong,
      ConsistencyArg::EventualNoRr => Mode::Eventual,
      ConsistencyArg::EventualRr => Mode::EventualRr,
    }
  }
}

/// Where the alive member list comes from.
pub enum Alive {
  /// Every ring member is assumed alive; for processes outside the membership group.
  Ring,
  /// Ask the local membership list.
  Membership(mpsc::Sender<MembershipListCommand>),
}

pub struct ClientHandler {
  pub client: Client,
  pub number_map: HashMap<u16, Member>,
  pub alive: Alive,
}

impl Handler for ClientHandler {
  type Cmd = ClientCommands;

  async fn handle(&self, cmd: ClientCommands) -> anyhow::Result<String> {
    let res = match cmd {
      ClientCommands::Put { key, filename } => self.put(key, filename).await,
      ClientCommands::Get { key, filename } => self.get(key, filename).await,
      ClientCommands::Ls { key } => self.ls(&key),
      ClientCommands::Multiput { key, vms } => self.multiput(vms, key).await,
      ClientCommands::ConsistencyMode { mode } => self.consistency_mode(mode).await,
    };
    Ok(res?)
  }
}

pub async fn write_to_file(filename: &str, bytes: Bytes) -> ReplResult<()> {
  fs::write(filename, bytes).await.map_err(|e| ReplError::Io {
    path: Path::new(filename).into(),
    source: e,
  })
}

impl ClientHandler {
  pub async fn alive(&self) -> ReplResult<Vec<Member>> {
    let sender = match &self.alive {
      Alive::Ring => return Ok(self.client.ring().values().copied().collect()),
      Alive::Membership(sender) => sender,
    };
    let (tx, rx) = oneshot::channel();
    sender
      .send(MembershipListCommand::AliveListMembers { sender: tx })
      .await
      .map_err(|e| ReplError::Membership {
        error: e.to_string(),
      })?;
    rx.await.map_err(|e| ReplError::Membership {
      error: e.to_string(),
    })
  }

  async fn put(&self, key: String, filename: String) -> ReplResult<String> {
    let value = fs::read(&filename).await.map_err(|e| ReplError::Io {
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

  async fn get(&self, key: String, filename: String) -> ReplResult<String> {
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

  fn ls(&self, key: &str) -> ReplResult<String> {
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

  async fn consistency_mode(&self, mode: ConsistencyArg) -> ReplResult<String> {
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

  async fn multiput(&self, machines: Vec<u16>, key: String) -> ReplResult<String> {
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
