use crate::{
  constants::{ALIVE_INTERVAL, ALIVE_TIMEOUT, QUERY_DURATION},
  error::{DKVSError, NodeError, NodeResult, Op, Result},
  types::{
    Config, Ring,
    kv::{Entry, GetRequest, GetResponse, PutRequest, dkv_service_client::DkvServiceClient},
  },
};
use bytes::Bytes;
use dgroup_member::types::Member;
use dshared::MAX_MESSAGE_SIZE;
use std::{
  error::Error,
  net::SocketAddr,
  time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::task::JoinSet;
use tonic::transport::Endpoint;
use xxhash_rust::xxh3::xxh3_64;

pub fn hash(k: &String) -> u64 {
  xxh3_64(k.as_bytes())
}

/// read from DB
/// Ok(Some(val)) - value exists
/// Ok(None) - no value for key
/// Err(e) - error when trying to do something
pub async fn get(
  k: String,
  config: &Config,
  members: &Vec<Member>,
  ring: &Ring,
) -> Result<Option<Entry>> {
  let cons = *config.consistency.read().unwrap();
  match cons {
    crate::types::Consistency::Strong => read_linearizable(k, config, members, ring).await,
    crate::types::Consistency::Eventual { .. } => read_eventual(k, config, members, ring).await,
  }
}

pub async fn put(
  k: String,
  v: Bytes,
  config: &Config,
  members: &Vec<Member>,
  ring: &Ring,
) -> Result<Vec<Member>> {
  let cons = *config.consistency.read().unwrap();
  match cons {
    crate::types::Consistency::Strong => write_linearizable(k, v, config, members, ring).await,
    crate::types::Consistency::Eventual { .. } => {
      let timestamp = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock is stupid and went backwards so nuke all of it")
        .as_nanos() as u64;
      write_eventual(k, v, config, members, ring, timestamp).await
    }
  }
}

pub async fn connect(
  member: Member,
  config: &Config,
) -> NodeResult<(DkvServiceClient<tonic::transport::Channel>, Member)> {
  tracing::debug!("trying to connect to {}:{}", member.ip, member.port);
  let socket_addr: SocketAddr = member.into();
  let connection = match config.channels.get(&socket_addr) {
    Some(conn) => conn.clone(),
    None => {
      let connection = match Endpoint::from_shared(format!("http://{socket_addr}"))
        .map_err(|e| NodeError::InvalidEndpoint(e))?
        .http2_keep_alive_interval(ALIVE_INTERVAL)
        .keep_alive_timeout(ALIVE_TIMEOUT)
        .keep_alive_while_idle(true)
        .timeout(QUERY_DURATION)
        .connect_timeout(Duration::from_secs(2))
        .connect()
        .await
      {
        Ok(conn) => DkvServiceClient::new(conn)
          .max_decoding_message_size(MAX_MESSAGE_SIZE)
          .max_encoding_message_size(MAX_MESSAGE_SIZE),
        Err(e) => {
          let mut source = e.source();
          while let Some(src) = source {
            tracing::error!("caused by {}", src);
            source = src.source();
          }
          return Err(NodeError::Connect { member, source: e });
        }
      };
      connection
    }
  };
  tracing::debug!("made connection to {}:{}", member.ip, member.port);

  Ok((connection, member))
}

pub(crate) async fn get_from_member(
  member: Member,
  k: String,
  value: bool,
  config: &Config,
) -> NodeResult<(GetResponse, Member)> {
  connect(member, config)
    .await?
    .0
    .get(tonic::Request::new(GetRequest { key: k, value }))
    .await
    .map_err(|e| NodeError::Rpc {
      member,
      source: Box::new(e),
    })
    .map(|resp| (resp.into_inner(), member))
}

pub fn get_replicas(
  k: &String,
  config: &Config,
  ring: &Ring,
  members: &Vec<Member>,
  op: Op,
  alive: bool,
) -> Result<(Vec<Member>, usize)> {
  let k_hash = hash(&k);
  let inter = ring
    .range(k_hash..)
    .chain(ring.range(..k_hash))
    .map(|(_, member)| member.clone())
    .take(config.replication);
  let replicas = if alive {
    inter
      .filter(|member| {
        for alive_member in members.iter() {
          if alive_member.ip == member.ip && alive_member.port == member.port {
            return true;
          }
        }
        false
      })
      .collect::<Vec<_>>()
  } else {
    inter.collect::<Vec<_>>()
  };

  let cons = *config.consistency.read().unwrap();
  let needed = match cons {
    crate::types::Consistency::Strong => (config.replication + 1).div_ceil(2),
    crate::types::Consistency::Eventual { .. } => match op {
      Op::Read => config.r,
      Op::Write => config.w,
    },
  };
  let conn_amount = replicas.len();
  if conn_amount < needed {
    return Err(DKVSError::NotEnoughReplicas {
      op,
      alive: conn_amount,
      needed,
    });
  }
  Ok((replicas, needed))
}

fn get_newest(results: Vec<GetResponse>) -> Option<Entry> {
  results
    .into_iter()
    .filter_map(|get_response| get_response.entry)
    .max_by(|a, b| {
      a.timestamp
        .cmp(&b.timestamp)
        .then_with(|| a.addr.cmp(&b.addr))
        .then_with(|| a.port.cmp(&b.port))
    })
}

async fn request_get(
  k: String,
  value: bool,
  config: &Config,
  members: &Vec<Member>,
  ring: &Ring,
) -> Result<Option<Entry>> {
  let (replicas, needed) = get_replicas(&k, config, ring, &members, Op::Read, true)?;
  let conn_amount = replicas.len();
  tracing::info!("Contacting {conn_amount} replicas: {replicas:#?}");
  let mut vt_pairs = replicas
    .into_iter()
    .map(|member| {
      let k = k.clone();
      let config = config.clone();
      async move { get_from_member(member, k, value, &config).await }
    })
    .collect::<JoinSet<_>>();

  let mut results = Vec::with_capacity(conn_amount);
  let mut errors = Vec::with_capacity(conn_amount);
  while results.len() < needed
    && let Some(val) = vt_pairs.join_next().await
  {
    match val {
      Ok(Ok(resp)) => {
        let status = if let Some(entry) = &resp.0.entry {
          format!("present with timestamp {}", entry.timestamp)
        } else {
          format!("absent")
        };
        tracing::info!("Received response from {}, key {k} is {status}", resp.1);
        results.push(resp.0);
      }
      Ok(Err(e)) => {
        tracing::error!("{e}");
        errors.push(e);
      }

      Err(e) => {
        let error = NodeError::Join(e);
        tracing::error!("{error}");
        errors.push(error);
      }
    }
  }
  let num_timeouts = errors
    .iter()
    .fold(0, |acc, err| if err.is_timeout() { acc + 1 } else { acc });
  if results.len() < needed {
    if results.len() + num_timeouts >= needed {
      Err(DKVSError::Timeout {
        op: Op::Read,
        acks: results.len(),
        needed,
      })
    } else {
      Err(DKVSError::QuorumFailed {
        op: Op::Read,
        acks: results.len(),
        needed,
        node_errors: errors,
      })
    }
  } else {
    let cons = *config.consistency.read().unwrap();
    if let crate::types::Consistency::Eventual { read_repair: true } = cons {
      tokio::spawn({
        let k = k.clone();
        let mut results = results.clone();
        let config = config.clone();
        let ring = ring.clone();
        let members = members.clone();

        async move {
          while let Some(val) = vt_pairs.join_next().await {
            match val {
              Ok(Ok(resp)) => {
                let status = if let Some(entry) = &resp.0.entry {
                  format!("present with timestamp {}", entry.timestamp)
                } else {
                  format!("absent")
                };
                tracing::info!("Received response from {}, key {k} is {status}", resp.1);
                results.push(resp.0);
              }
              Ok(Err(e)) => tracing::error!("{e}"),
              Err(e) => {
                let error = NodeError::Join(e);
                tracing::error!("{error}");
              }
            }
          }
          // maximum is None when there was nothing to read (not timeout or failed quorum)
          // so we have nothing to read repair
          if let Some(entry) = get_newest(results) {
            tracing::info!(
              "Performing read repair with value timestamped with {}",
              entry.timestamp
            );
            match request_write(k, entry, &config, &members, &ring).await {
              Ok(nodes) => tracing::info!("Nodes {nodes:?} acknowledged read repair"), // this only prints the first quorum of read repair acks, but idgaf
              Err(e) => tracing::error!("read repair had error {e}"),
            }
          }
        }
      });
    }
    let newest = get_newest(results);
    if let Some(entry) = &newest {
      tracing::info!(
        "Get request for {k} succeeded, value timestamp {}",
        entry.timestamp
      );
    } else {
      tracing::info!(
        "Get request for {k} succeeded, value does not exist at >={} replicas",
        needed
      );
    }

    Ok(newest)
  }
}

async fn request_write(
  k: String,
  entry: Entry,
  config: &Config,
  members: &Vec<Member>,
  ring: &Ring,
) -> Result<Vec<Member>> {
  let (replicas, needed) = get_replicas(&k, &config, ring, members, Op::Write, true)?;
  let conn_amount = replicas.len();
  let mut vt_pairs = replicas
    .into_iter()
    .map(|member| {
      let k = k.clone();
      let entry = entry.clone();
      let config = config.clone();
      async move {
        let mut conn = connect(member, &config).await?;
        Ok((
          conn
            .0
            .put(tonic::Request::new(PutRequest {
              key: k,
              entry: Some(entry),
            }))
            .await
            .map_err(|e| NodeError::Rpc {
              member,
              source: Box::new(e),
            })?,
          conn.1,
        ))
      }
    })
    .collect::<JoinSet<NodeResult<_>>>();

  let mut acks = Vec::with_capacity(conn_amount);
  let mut errors = Vec::with_capacity(conn_amount);
  while acks.len() < needed
    && let Some(val) = vt_pairs.join_next().await
  {
    match val {
      Ok(Ok((_, member))) => acks.push(member),
      Ok(Err(e)) => {
        tracing::error!("{e}");
        errors.push(e);
      }

      Err(e) => {
        let error = NodeError::Join(e);
        tracing::error!("{error}");
        errors.push(error);
      }
    }
  }
  let num_timeouts = errors
    .iter()
    .fold(0, |acc, err| if err.is_timeout() { acc + 1 } else { acc });

  //tokio tasks are aborted when the joinset is dropped normally - just let the other ones continue
  vt_pairs.detach_all();

  if acks.len() < needed {
    if acks.len() + num_timeouts >= needed {
      Err(DKVSError::Timeout {
        op: Op::Write,
        acks: acks.len(),
        needed,
      })
    } else {
      Err(DKVSError::QuorumFailed {
        op: Op::Write,
        acks: acks.len(),
        needed,
        node_errors: errors,
      })
    }
  } else {
    Ok(acks)
  }

  // adhi: answer: CA(P) THEOREM 😛😛😛😛😛😛 - NO AVAILABILITY UNDER NETWORK PARTITION - so don't
  // ack the write
}

async fn write_linearizable(
  k: String,
  v: Bytes,
  config: &Config,
  members: &Vec<Member>,
  ring: &Ring,
) -> Result<Vec<Member>> {
  // get phase
  let entry = request_get(k.clone(), false, config, members, ring)
    .await?
    .unwrap_or_default(); // if not existent - just use empty file and timestamp zero
  let t = entry.timestamp + 1;
  // set phase
  request_write(
    k,
    Entry {
      value: v,
      timestamp: t,
      addr: config.ip.clone(),
      port: config.port,
    },
    config,
    members,
    ring,
  )
  .await
}

async fn read_linearizable(
  k: String,
  config: &Config,
  members: &Vec<Member>,
  ring: &Ring,
) -> Result<Option<Entry>> {
  let entry = match request_get(k.clone(), true, &config, members, ring).await? {
    Some(entry) => entry,
    None => return Ok(None), // if there isnt anything when we read - its a valid ordering, also the
                             // second phase is useless bc we'd be writing nothing for some key with
                             // timestamp zero which is definitionally older than everything
  };

  request_write(k, entry.clone(), config, members, ring).await?;
  Ok(Some(entry))
}

async fn write_eventual(
  k: String,
  v: Bytes,
  config: &Config,
  members: &Vec<Member>,
  ring: &Ring,
  timestamp: u64,
) -> Result<Vec<Member>> {
  request_write(
    k,
    Entry {
      value: v,
      timestamp,
      addr: config.ip.clone(),
      port: config.port,
    },
    config,
    members,
    ring,
  )
  .await
}

async fn read_eventual(
  k: String,
  config: &Config,
  members: &Vec<Member>,
  ring: &Ring,
) -> Result<Option<Entry>> {
  request_get(k.clone(), true, &config, members, ring).await
}
