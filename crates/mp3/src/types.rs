pub(crate) mod kv {
  tonic::include_proto!("kv.v1");
}

use std::{
  collections::{BTreeMap, HashMap},
  hash::{Hash, Hasher},
  path::PathBuf,
  sync::{Arc, RwLock},
  time::SystemTime,
};

use anyhow::anyhow;
use dgroup_member::types::Member;
use dshared::into_machines;
use hickory_resolver::Resolver;
pub use kv::Entry;
use tokio::task::JoinSet;
use xxhash_rust::xxh3::Xxh3;

use crate::repl;

// in my mind, the start up process looks like:
// 1. run with args for whatever hard initial state
// 2. give the membership service a few seconds to run and stabilize
// 3. construct config and namely the ring below
// 4. and then yeah
// what if we just hard code the list of nodes that should be there in some config - membership list
// is just a question of what nodes are alive - it's also a question of where they hash to
#[derive(Clone)]
pub(crate) struct Config {
  pub(crate) consistency: Arc<RwLock<Consistency>>,
  pub(crate) replication: usize,
  pub(crate) ip: String,
  pub(crate) port: u32,
  pub(crate) r: usize,
  pub(crate) w: usize,
}

#[derive(Clone, Copy)]
pub(crate) enum Consistency {
  Strong,
  Eventual { read_repair: bool },
}

pub(crate) type Ring = BTreeMap<u64, Member>;

pub async fn new_ring(path: &PathBuf) -> anyhow::Result<(Ring, HashMap<u16, Member>)> {
  let resolver = Resolver::builder_tokio()?.build()?;
  let mut handles = into_machines(path)
    .await?
    .into_iter()
    .map(|machine| {
      let resolver = resolver.clone();
      async move {
        let ip = resolver
          .lookup_ip(&machine.hostname)
          .await
          .map_err(|e| {
            anyhow!(
              "failed to resolve IP for hostname {} with error {}",
              machine.hostname,
              e.to_string()
            )
          })?
          .iter()
          .next()
          .ok_or_else(|| anyhow!("no dns records found for {}", machine.hostname))?;
        Ok::<_, anyhow::Error>((
          Member {
            ip,
            port: machine.port,
            timestamp: SystemTime::UNIX_EPOCH,
          },
          machine.machine_number,
        ))
      }
    })
    .collect::<JoinSet<_>>();
  let mut ring = Ring::new();
  let mut map = HashMap::new();
  while let Some(member) = handles.join_next().await {
    match member {
      Ok(Ok(member)) => {
        let mut hasher = Xxh3::default();
        member.0.hash(&mut hasher);
        map.insert(member.1, member.0);
        ring.insert(hasher.finish(), member.0);
      }
      Ok(Err(e)) => tracing::error!("{}", e.to_string()),
      Err(_) => tracing::error!("join error lmao"),
    }
  }
  Ok((ring, map))
}

impl From<repl::Consistency> for Consistency {
  fn from(value: repl::Consistency) -> Self {
    match value {
      repl::Consistency::Strong => Self::Strong,
      repl::Consistency::EventualNoRr => Self::Eventual { read_repair: false },
      repl::Consistency::EventualRr => Self::Eventual { read_repair: true },
    }
  }
}

impl From<kv::Mode> for Consistency {
  fn from(value: kv::Mode) -> Self {
    match value {
      kv::Mode::Unspecified => panic!("you are stupid if you make this"),
      kv::Mode::Strong => Self::Strong,
      kv::Mode::Eventual => Self::Eventual { read_repair: false },
      kv::Mode::EventualRr => Self::Eventual { read_repair: true },
    }
  }
}
