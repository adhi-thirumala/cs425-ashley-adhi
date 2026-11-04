// TODO:
// - eventual consistency
// - read repair

use crate::{
  constants::{ALIVE_INTERVAL, ALIVE_TIMEOUT, QUERY_DURATION, SEED},
  types::{
    Config,
    kv::{Entry, GetRequest, PutRequest, dkv_service_client::DkvServiceClient},
  },
};
use anyhow::{anyhow, bail};
use bytes::Bytes;
use dgroup_member::types::Member;
use dshared::{MAX_MESSAGE_SIZE, is_timeout};
use std::{collections::BTreeMap, error::Error, net::SocketAddr, path::Path, sync::Arc};
use tokio::{fs, task::JoinSet};
use tonic::{Status, transport::Endpoint};
use xxhash_rust::xxh32::xxh32;

// should probably move to some other common file
fn hash(input: &str) -> u32 {
  xxh32(input.as_bytes(), SEED)
}

fn get_replicas(
  k: &String,
  config: &Config,
  ring: &BTreeMap<u32, Member>,
  members: Vec<Member>,
) -> anyhow::Result<Vec<Member>> {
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
  if replicas.len() < (config.replication + 1).div_ceil(2) {
    bail!(
      "failed to read value for key {k}. amt of alive replicas is {}, lower than minimum needed to ACK write",
      replicas.len()
    )
  }
  Ok(replicas)
}

async fn request_get(
  k: String,
  value: bool,
  config: &Config,
  members: Vec<Member>,
  ring: &BTreeMap<u32, Member>,
) -> anyhow::Result<Option<Entry>> {
  let mut vt_pairs = get_connections(get_replicas(&k, config, ring, members)?)
    .await
    .into_iter()
    .map(|(mut conn, node)| {
      let k = k.clone();
      async move {
        match conn
          .get(tonic::Request::new(GetRequest { key: k, value }))
          .await
        {
          Ok(val) => Ok(val),
          //check timeout error
          Err(e) => {
            bail!(
              "failed to make query to {:?} with error {}",
              node,
              e.to_string()
            );
          }
        }
      }
    })
    .collect::<JoinSet<_>>();

  let mut results = Vec::with_capacity(config.replication);
  while results.len() < (config.replication + 1).div_ceil(2)
    && let Some(val) = vt_pairs.join_next().await
  {
    match val {
      Ok(Ok(resp)) => results.push(resp.into_inner()),
      Ok(Err(e)) => tracing::error!("{}", e.to_string()),
      Err(e) => tracing::error!("join error??: {}", e.to_string()),
    }
  }

  if results.len() < config.r {
    bail!("read for {k} failed to contact over half of read replica nodes")
  }

  Ok(
    results
      .into_iter()
      .filter_map(|get_response| get_response.entry)
      .max_by(|a, b| {
        a.timestamp
          .cmp(&b.timestamp)
          .then_with(|| a.addr.cmp(&b.addr))
          .then_with(|| a.port.cmp(&b.port))
      }),
  )
}

async fn request_write(
  k: String,
  v: Bytes,
  t: u64,
  config: &Config,
  members: Vec<Member>,
  ring: &BTreeMap<u32, Member>,
) -> anyhow::Result<Vec<Member>> {
  let mut vt_pairs = get_connections(get_replicas(&k, &config, ring, members)?)
    .await
    .into_iter()
    .map(|(mut conn, member)| {
      let k = k.clone();
      let v = v.clone();
      let addr = config.ip.clone();
      let port = config.port;
      async move {
        match conn
          .put(tonic::Request::new(PutRequest {
            key: k,
            entry: Some(Entry {
              value: v.into(),
              timestamp: t,
              addr,
              port,
            }),
          }))
          .await
        {
          Ok(val) => Ok((val, member)),
          Err(e) => {
            bail!(
              "failed to make query to {}:{} with error {}",
              member.ip.to_string(),
              member.port,
              e.to_string()
            );
          }
        }
      }
    })
    .collect::<JoinSet<_>>();

  let mut responses: Vec<Member> = Vec::new();
  while responses.len() < (config.replication + 1).div_ceil(2)
    && let Some(val) = vt_pairs.join_next().await
  {
    match val {
      //the code for someone to return a value that isnt true doesnt exist
      Ok(Ok((_, member))) => responses.push(member),
      Ok(Err(e)) => tracing::error!("{}", e.to_string()),
      Err(e) => tracing::error!("join error??: {}", e.to_string()),
    }
  }
  //tokio tasks are aborted when the joinset is dropped normally - just let the other ones continue
  vt_pairs.detach_all();

  // adhi: answer: CA(P) THEOREM 😛😛😛😛😛😛 - NO AVAILABILITY UNDER NETWORK PARTITION - so don't
  // ack the write
  Ok(responses)
}

async fn get_connections(
  targets: Vec<Member>,
) -> Vec<(DkvServiceClient<tonic::transport::Channel>, Member)> {
  let mut handles = targets
    .into_iter()
    .map(|uri| async move { connect(uri).await })
    .collect::<JoinSet<_>>();

  let mut connections = Vec::new();
  while let Some(val) = handles.join_next().await {
    match val {
      Ok(Ok(conn)) => connections.push(conn),
      Ok(Err(e)) => tracing::error!("{}", e.to_string()),
      Err(e) => tracing::error!("join error??: {}", e.to_string()),
    }
  }

  connections
}

async fn connect(
  member: Member,
) -> anyhow::Result<(DkvServiceClient<tonic::transport::Channel>, Member)> {
  tracing::debug!("trying to connect to {}:{}", member.ip, member.port);
  let socket_addr: SocketAddr = member.into();
  let connection = match Endpoint::from_shared(format!("http://{socket_addr}"))?
    .http2_keep_alive_interval(ALIVE_INTERVAL)
    .keep_alive_timeout(ALIVE_TIMEOUT)
    .keep_alive_while_idle(true)
    .connect_timeout(QUERY_DURATION)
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
      bail!(
        "failed to make connection to {}:{} with error {}",
        member.ip,
        member.port,
        e.to_string()
      );
    }
  };
  tracing::debug!("made connection to {}:{}", member.ip, member.port);

  Ok((connection, member))
}

pub async fn write_linearizable(
  k: String,
  v_path: impl AsRef<Path>,
  config: &Config,
  members: Vec<Member>,
  ring: &BTreeMap<u32, Member>,
) -> anyhow::Result<Option<Vec<Member>>> {
  // get phase
  let entry = request_get(k.clone(), false, config, members.clone(), ring)
    .await?
    .unwrap_or_default(); // if not existent - just use empty file and timestamp zero
  let t = entry.timestamp + 1;
  let v = Bytes::from(fs::read(v_path).await?);

  // set phase
  // read file at v and do something
  request_write(k, v.into(), t, config, members, ring)
    .await
    .map(|val| Some(val))
}

/// read from DB
/// Ok(Some(val)) - value exists
/// Ok(None) - no value for key
/// Err(e) - error when trying to do something
pub async fn read_linearizable(
  k: String,
  config: &Config,
  members: Vec<Member>,
  ring: &BTreeMap<u32, Member>,
) -> anyhow::Result<Option<Bytes>> {
  // get phase
  let entry = match request_get(k.clone(), true, &config, members.clone(), ring).await? {
    Some(entry) => entry,
    None => return Ok(None), // if there isnt anything when we read - its a valid ordering, also the
                             // second phase is useless bc we'd be writing nothing for some key with
                             // timestamp zero which is definitionally older than everything
  };

  // set phase
  match request_write(
    k,
    entry.value.clone(),
    entry.timestamp,
    config,
    members,
    ring,
  )
  .await
  {
    Ok(responses) => {
      if responses.len() < (config.replication + 1).div_ceil(2) {
        bail!(
          "failed to request write - failed to get over half of nodes - dkvs may be in an inconsistent state - only got {} acks",
          responses.len()
        )
      }
      Ok(Some(entry.value))
    }
    Err(e) => Err(anyhow!("failed to request write: {}", e)),
  }
}

// TODO: double check
// written from the heart
pub async fn write_eventual(
  k: String,
  v_path: impl AsRef<Path>,
  config: &Config,
  members: Vec<Member>,
  ring: &BTreeMap<u32, Member>,
  timestamp: u64, // what's the origin of this magical value i wonder
) -> anyhow::Result<Option<Vec<Member>>> {
  // i think this already (or will eventually) asynchronously completes writes?
  // actually maybe not
  request_write(
    k,
    Bytes::from(fs::read(v_path).await?),
    timestamp,
    config,
    members,
    ring,
  )
  .await
  .map(|val| Some(val))
}

// suspicious
pub async fn read_eventual_no_rr(
  k: String,
  config: &Config,
  members: Vec<Member>,
  ring: &BTreeMap<u32, Member>,
) -> anyhow::Result<Option<Bytes>> {
  let entry = match request_get(k.clone(), true, &config, members.clone(), ring).await? {
    Some(entry) => entry,
    None => return Ok(None), // probably fix
  };

  Ok(Some(entry.value))
}

// suspicious
pub async fn read_eventual_rr(
  k: String,
  config: &Config,
  members: Vec<Member>,
  ring: &BTreeMap<u32, Member>,
) -> anyhow::Result<Option<Bytes>> {
  // but this one needs to get from all
  let entry = match request_get(k.clone(), true, &config, members.clone(), ring).await? {
    Some(entry) => entry,
    None => return Ok(None), // probably fix
  };

  // and then it needs to get the maximum and write it to all the other ones

  // only then can it return the value
  Ok(Some(entry.value))
}
