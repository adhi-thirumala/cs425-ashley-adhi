use clap::Subcommand;
use dkvs_client::{
  error::{DKVSError, Op},
  hash,
  repl::{ClientCommands, ClientHandler, write_to_file},
  ring_id,
};
use dgroup_member::types::Member;
use dshared::repl::Handler;
use hickory_resolver::Resolver;
use std::time::SystemTime;

use crate::{db::Store, error::Result};

#[derive(Debug, Subcommand)]
#[command(rename_all = "snake_case")]
pub enum Commands {
  #[command(flatten)]
  Dgroup(dgroup_member::command::Commands),
  #[command(flatten)]
  Client(ClientCommands),
  Liststore,
  Getfromreplica {
    vm: String,
    port: u16,
    key: String,
    filename: String,
  },
  ListMemIds,
}

pub struct Dkvs {
  pub kv: ClientHandler,
  pub store: Store,
  pub machine_num: u16,
  pub dgroup: dgroup_member::command::Context,
}

impl Handler for Dkvs {
  type Cmd = Commands;

  async fn handle(&self, cmd: Commands) -> anyhow::Result<String> {
    let res = match cmd {
      Commands::Dgroup(cmd) => return self.dgroup.handle(cmd).await,
      Commands::Client(cmd) => return self.kv.handle(cmd).await,
      Commands::Liststore => self.liststore().await,
      Commands::Getfromreplica {
        vm,
        port,
        key,
        filename,
      } => self.getfromreplica(vm, key, filename, port).await,
      Commands::ListMemIds => self.listmemids().await,
    };
    Ok(res?)
  }
}

impl Dkvs {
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
    let ring_id = ring_id(&self.kv.number_map[&self.machine_num]);
    Ok(format!(
      "Keys (hash) stored at {}:{} with ring_id {ring_id}\n{list:#?}",
      self.kv.client.ip(),
      self.kv.client.port()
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
      .kv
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
      self.kv.alive().await?,
      self.kv.client.ring().iter().collect::<Vec<_>>()
    ))
  }
}
