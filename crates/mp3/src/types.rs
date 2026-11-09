pub(crate) mod kv {
  tonic::include_proto!("kv.v1");
}

use std::{
  collections::{BTreeMap, HashMap},
  hash::{Hash, Hasher},
  net::SocketAddr,
  path::PathBuf,
  sync::{Arc, RwLock},
  time::{Duration, SystemTime},
};

use anyhow::anyhow;
use dgroup_member::types::Member;
use dshared::{MAX_MESSAGE_SIZE, into_machines};
use hickory_resolver::Resolver;
pub use kv::Entry;
use tokio::task::JoinSet;
use tonic::transport::{Channel, Endpoint};
use xxhash_rust::xxh3::Xxh3;

use crate::{
  constants::{ALIVE_INTERVAL, ALIVE_TIMEOUT, QUERY_DURATION},
  error::NodeError,
  repl,
  types::kv::dkv_service_client::DkvServiceClient,
};

#[derive(Clone)]
pub(crate) struct Config {
  pub(crate) consistency: Arc<RwLock<Consistency>>,
  pub(crate) replication: usize,
  pub(crate) ip: String,
  pub(crate) port: u32,
  pub(crate) r: usize,
  pub(crate) w: usize,
  pub(crate) channels: Arc<HashMap<SocketAddr, DkvServiceClient<Channel>>>,
}

#[derive(Clone, Copy)]
pub(crate) enum Consistency {
  Strong,
  Eventual { read_repair: bool },
}

pub(crate) type Ring = BTreeMap<u64, Member>;

pub fn new_conn_map(ring: &Ring) -> anyhow::Result<HashMap<SocketAddr, DkvServiceClient<Channel>>> {
  let mut map = HashMap::new();
  for val in ring.values() {
    let socket_addr = SocketAddr::new(val.ip, val.port);
    let connection = Endpoint::from_shared(format!("http://{socket_addr}"))
      .map_err(|e| NodeError::InvalidEndpoint(e))?
      .http2_keep_alive_interval(ALIVE_INTERVAL)
      .keep_alive_timeout(ALIVE_TIMEOUT)
      .keep_alive_while_idle(true)
      .timeout(QUERY_DURATION)
      .connect_timeout(Duration::from_secs(2))
      .connect_lazy();
    let client = DkvServiceClient::new(connection)
      .max_decoding_message_size(MAX_MESSAGE_SIZE)
      .max_encoding_message_size(MAX_MESSAGE_SIZE);
    map.insert(socket_addr, client);
  }
  Ok(map)
}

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
