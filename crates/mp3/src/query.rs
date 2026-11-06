use crate::{
  constants::{ALIVE_INTERVAL, ALIVE_TIMEOUT, QUERY_DURATION, SEED},
  error::{DKVSError, NodeError, NodeResult, Op, Result},
  types::{
    Config,
    kv::{Entry, GetRequest, GetResponse, PutRequest, dkv_service_client::DkvServiceClient},
  },
};
use bytes::Bytes;
use dgroup_member::types::Member;
use dshared::MAX_MESSAGE_SIZE;
use std::{
  collections::BTreeMap,
  error::Error,
  net::SocketAddr,
  path::PathBuf,
  time::{SystemTime, UNIX_EPOCH},
};
use tokio::{fs, task::JoinSet};
use tonic::transport::Endpoint;
use xxhash_rust::xxh32::xxh32;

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

pub async fn get(
  k: String,
  config: &Config,
  members: &Vec<Member>,
  ring: &BTreeMap<u32, Member>,
) -> Result<Option<Bytes>> {
  match config.consistency {
    crate::types::Consistency::Strong => read_linearizable(k, config, members, ring).await,
    crate::types::Consistency::Eventual { read_repair, .. } => {
      if read_repair {
        read_eventual_rr(k, config, members, ring).await
      } else {
        read_eventual_no_rr(k, config, members, ring).await
      }
    }
  }
}

pub async fn put(
  k: String,
  v_path: PathBuf,
  config: &Config,
  members: &Vec<Member>,
  ring: &BTreeMap<u32, Member>,
) -> Result<Vec<Member>> {
  match config.consistency {
    crate::types::Consistency::Strong => write_linearizable(k, v_path, config, members, ring).await,
    crate::types::Consistency::Eventual { .. } => {
      let timestamp = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock is stupid and went backwards so nuke all of it")
        .as_nanos() as u64;
      write_eventual(k, v_path, config, members, ring, timestamp).await
    }
  }
}

// should probably move to some other common file
fn hash(input: &str) -> u32 {
  xxh32(input.as_bytes(), SEED)
}

fn get_replicas(
  k: &String,
  config: &Config,
  ring: &BTreeMap<u32, Member>,
  members: &Vec<Member>,
  op: Op,
) -> Result<(Vec<Member>, usize)> {
  let k_hash = hash(&k);
  let replicas = ring
    .range(k_hash..)
    .chain(ring.range(..k_hash))
    .map(|(_, member)| member.clone())
    .take(config.replication)
    .filter(|member| {
      for alive_member in members.iter() {
        if alive_member.ip == member.ip && alive_member.port == member.port {
          return true;
        }
      }
      false
    })
    .collect::<Vec<_>>();
  let needed = match config.consistency {
    crate::types::Consistency::Strong => (config.replication + 1).div_ceil(2),
    crate::types::Consistency::Eventual { .. } => match op {
      Op::Read => (config.r + 1).div_ceil(2),
      Op::Write => (config.w + 1).div_ceil(2),
    },
  };
  let conn_amount = replicas.len();
  if conn_amount < needed {
    return Err(DKVSError::NotEnoughReplicas {
      op: Op::Read,
      alive: conn_amount,
      needed,
    });
  }
  Ok((replicas, needed))
}

async fn request_get(
  k: String,
  value: bool,
  config: &Config,
  members: &Vec<Member>,
  ring: &BTreeMap<u32, Member>,
) -> Result<Option<Entry>> {
  let pairs = get_replicas(&k, config, ring, &members, Op::Read)?;
  let replicas = pairs.0;
  let needed = pairs.1;
  let conn_amount = replicas.len();
  let mut vt_pairs = replicas
    .into_iter()
    .map(|member| {
      let k = k.clone();
      async move {
        connect(member)
          .await?
          .0
          .get(tonic::Request::new(GetRequest { key: k, value }))
          .await
          .map_err(|e| NodeError::Rpc {
            member,
            source: Box::new(e),
          })
      }
    })
    .collect::<JoinSet<_>>();

  let mut results = Vec::with_capacity(conn_amount);
  let mut errors = Vec::with_capacity(conn_amount);
  while results.len() < needed
    && let Some(val) = vt_pairs.join_next().await
  {
    match val {
      Ok(Ok(resp)) => results.push(resp.into_inner()),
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
    // can it be, if eventual with read repair, spawn a tokio task (?) that
    // 1. continues waiting and collecting the joinset futures
    // 2. once has them all, excluding timeouts, takes the newest one
    // 3. and write_request to relevant replicas (and then we ignore the result of it bc we don't gaf)
    // as a consequence, we don't actually need read_eventual_rr (just read_eventual_no_rr -> read eventual is sufficient)
    // can i put this in a function
    match config.consistency {
      crate::types::Consistency::Strong => (),
      crate::types::Consistency::Eventual { read_repair, .. } => {
        if read_repair {
          tokio::spawn({
            let mut results = results.clone(); // feels bad
            // let errors = errors.clone();   // we're not doing anything with these errors anyway
            let config = config.clone();
            let ring = ring.clone();
            let members = members.clone();

            async move {
              // FYI: removed vec that stores errors
              while let Some(val) = vt_pairs.join_next().await {
                match val {
                  Ok(Ok(resp)) => results.push(resp.into_inner()),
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
                match request_write(k, entry.value, entry.timestamp, &config, &members, &ring).await
                {
                  Ok(nodes) => tracing::info!("something"),
                  Err(e) => tracing::error!("read repair had error {e}"),
                }
              }
            }
          });

          // don't need to await because it's a spawn
        }
      }
    }

    Ok(get_newest(results))
  }
}

async fn request_write(
  k: String,
  v: Bytes,
  t: u64,
  config: &Config,
  members: &Vec<Member>,
  ring: &BTreeMap<u32, Member>,
) -> Result<Vec<Member>> {
  let pairs = get_replicas(&k, &config, ring, members, Op::Write)?;
  let replicas = pairs.0;
  let needed = pairs.1;
  let conn_amount = replicas.len();
  let mut vt_pairs = replicas
    .into_iter()
    .map(|member| {
      let k = k.clone();
      let v = v.clone();
      let addr = config.ip.clone();
      let port = config.port;
      async move {
        let mut conn = connect(member).await?;
        Ok((
          conn
            .0
            .put(tonic::Request::new(PutRequest {
              key: k,
              entry: Some(Entry {
                value: v,
                timestamp: t,
                addr,
                port,
              }),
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

async fn connect(
  member: Member,
) -> NodeResult<(DkvServiceClient<tonic::transport::Channel>, Member)> {
  tracing::debug!("trying to connect to {}:{}", member.ip, member.port);
  let socket_addr: SocketAddr = member.into();
  let connection = match Endpoint::from_shared(format!("http://{socket_addr}"))
    .map_err(|e| NodeError::InvalidEndpoint(e))?
    .http2_keep_alive_interval(ALIVE_INTERVAL)
    .keep_alive_timeout(ALIVE_TIMEOUT)
    .keep_alive_while_idle(true)
    .timeout(QUERY_DURATION)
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
  tracing::debug!("made connection to {}:{}", member.ip, member.port);

  Ok((connection, member))
}

async fn write_linearizable(
  k: String,
  v_path: PathBuf,
  config: &Config,
  members: &Vec<Member>,
  ring: &BTreeMap<u32, Member>,
) -> Result<Vec<Member>> {
  // get phase
  let entry = request_get(k.clone(), false, config, members, ring)
    .await?
    .unwrap_or_default(); // if not existent - just use empty file and timestamp zero
  let t = entry.timestamp + 1;
  let v = fs::read(&v_path)
    .await
    .map_err(|e| DKVSError::Io {
      path: v_path,
      source: e,
    })?
    .into();

  // set phase
  // read file at v and do something
  request_write(k, v, t, config, members, ring).await
}

/// read from DB
/// Ok(Some(val)) - value exists
/// Ok(None) - no value for key
/// Err(e) - error when trying to do something
async fn read_linearizable(
  k: String,
  config: &Config,
  members: &Vec<Member>,
  ring: &BTreeMap<u32, Member>,
) -> Result<Option<Bytes>> {
  // get phase
  let entry = match request_get(k.clone(), true, &config, members, ring).await? {
    Some(entry) => entry,
    None => return Ok(None), // if there isnt anything when we read - its a valid ordering, also the
                             // second phase is useless bc we'd be writing nothing for some key with
                             // timestamp zero which is definitionally older than everything
  };

  // set phase
  request_write(
    k,
    entry.value.clone(),
    entry.timestamp,
    config,
    members,
    ring,
  )
  .await?;
  Ok(Some(entry.value))
}

// TODO: double check
// written from the heart
async fn write_eventual(
  k: String,
  v_path: PathBuf,
  config: &Config,
  members: &Vec<Member>,
  ring: &BTreeMap<u32, Member>,
  timestamp: u64, // what's the origin of this magical value i wonder
) -> Result<Vec<Member>> {
  // i think this already (or will eventually) asynchronously completes writes?
  // actually maybe not
  // adhi - it will
  request_write(
    k,
    Bytes::from(fs::read(&v_path).await.map_err(|e| DKVSError::Io {
      path: v_path,
      source: e,
    })?),
    timestamp,
    config,
    members,
    ring,
  )
  .await
}

// suspicious
async fn read_eventual_no_rr(
  k: String,
  config: &Config,
  members: &Vec<Member>,
  ring: &BTreeMap<u32, Member>,
) -> Result<Option<Bytes>> {
  request_get(k.clone(), true, &config, members, ring)
    .await
    .map(|result| result.map(|entry| entry.value))
}

// suspicious
async fn read_eventual_rr(
  k: String,
  config: &Config,
  members: &Vec<Member>,
  ring: &BTreeMap<u32, Member>,
) -> Result<Option<Bytes>> {
  // but this one needs to get from all
  let entry = match request_get(k.clone(), true, &config, members, ring).await? {
    Some(entry) => entry,
    None => return Ok(None), // probably fix
  };

  // and then it needs to get the maximum and write it to all the other ones

  // only then can it return the value
  Ok(Some(entry.value))
}
