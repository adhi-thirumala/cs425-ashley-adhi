//  NOT INCLUDED:
// - handle get (serverside)
// - handle write (serverside)

// TODO:
// - return nodes that ACK a write
// - eventual consistency
// - read repair

use crate::constants::{ALIVE_INTERVAL, ALIVE_TIMEOUT, QUERY_DURATION, SEED};
use crate::types::Config;
use crate::types::kv::dkv_service_client::DkvServiceClient;
use crate::types::kv::{Entry, GetRequest, GetResponse, PutRequest};
use crate::types::{Config, Consistency};

use anyhow::{anyhow, bail};
use bytes::Bytes;
use dshared::MAX_MESSAGE_SIZE;
use std::error::Error;
use std::path::Path;
use std::sync::Arc;
use tokio::fs;
use tokio::task::JoinSet;
use tonic::transport::Endpoint;
use xxhash_rust::xxh32::xxh32;

// state that should be moved
const CONFIG: Config = Config {
  consistency: Consistency::Strong,
  r: 2,
  w: 2,
  replication: 5,
  total_nodes: 10,
};
// should probably move to some other common file
fn hash(input: &str) -> u32 {
  xxh32(input.as_bytes(), SEED)
}

fn get_replicas(k: &String, config: &Config, members: Vec<Member>) -> Vec<Arc<str>> {
  let k_hash = hash(&k);
  config
    .ring
    .range(k_hash..)
    .chain(config.ring.range(..k_hash))
    .map(|(_, addr)| addr.clone())
    .take(config.replication)
    .collect::<Vec<_>>()
}

// make it possible to request just timestamps and not values for a given key k? (DONE: adhi)
async fn request_get(
  k: String,
  value: bool,
  total_nodes: usize,
  members: Vec<Member>,
) -> anyhow::Result<Option<Entry>> {
  // TODO: filter connection to just query storage node and replicas
  let mut vt_pairs = get_connections(get_replicas(&k, config))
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

  let mut results = Vec::with_capacity(config.r);
  while results.len() < config.r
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
      .max_by_key(|get_response| get_response.timestamp),
  )
}

// TODO: replication
// return vec of nodes that were written to i
async fn request_write(
  k: String,
  v: Vec<u8>,
  t: u64,
  total_nodes: usize,
  members: Vec<Member>,
) -> anyhow::Result<Vec<Member>> {
  // TODO: filter connection to just write to storage node and replicas
  let mut vt_pairs = get_connections(get_replicas(&k, config))
    .await
    .into_iter()
    .map(|(mut conn, uri)| {
      let k = k.clone();
      let v = v.clone();
      async move {
        match conn
          .put(tonic::Request::new(PutRequest {
            key: k,
            value: v,
            timestamp: t,
          }))
          .await
        {
          Ok(val) => Ok((val, uri)),
          Err(e) => {
            bail!(
              "failed to make query to {} with error {}",
              uri.to_string(),
              e.to_string()
            );
          }
        }
      }
    })
    .collect::<JoinSet<_>>();

  let mut responses: Vec<Member> = Vec::new();
  while responses.len() < total_nodes.div_ceil(2) // this should be half of total nodes
    && let Some(val) = vt_pairs.join_next().await
  {
    match val {
      //the code for someone to return a value that isnt true doesnt exist
      Ok(Ok((_, value))) => responses.push(value),
      Ok(Err(e)) => tracing::error!("{}", e.to_string()),
      Err(e) => tracing::error!("join error??: {}", e.to_string()),
    }
  }

  // adhi: answer: CA(P) THEOREM 😛😛😛😛😛😛 - NO AVAILABILITY UNDER NETWORK PARTITION - so don't
  // ack the write
  Ok(responses)
}

async fn get_connections(
  targets: Vec<Arc<str>>,
) -> Vec<(DkvServiceClient<tonic::transport::Channel>, Arc<str>)> {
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
  uri: Arc<str>,
) -> anyhow::Result<(DkvServiceClient<tonic::transport::Channel>, Arc<str>)> {
  tracing::debug!("trying to connect to {}", uri);

  let connection = match Endpoint::from_shared(uri.to_string())?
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
        "failed to make connection to {} with error {}",
        uri,
        e.to_string()
      );
    }
  };
  tracing::debug!("made connection to {}", uri);

  Ok((connection, uri))
}

// haven't really thought about the return type for this - should just be an ACK
// this should maybe print machine num, not ip
pub async fn write(
  k: String,
  v_path: impl AsRef<Path>,
  config: Config,
  members: Vec<Member>,
) -> anyhow::Result<Option<Vec<Member>>> {
  // get phase
  let entry = request_get(k.clone(), false, config.r, members.clone())
    .await?
    .unwrap_or_default(); // if not existent - just use empty file and timestamp zero
  let t = entry.timestamp + 1;
  let v = Bytes::from(fs::read(v_path).await?);

  // set phase
  // read file at v and do something
  request_write(k, v, t, config.total_nodes, members)
    .await
    .map(|val| Some(val))
}

/// read from DB
/// Ok(Some(val)) - value exists
/// Ok(None) - no value for key
/// Err(e) - error when trying to do something
pub async fn read(
  k: String,
  config: Config,
  members: Vec<Member>,
) -> anyhow::Result<Option<Vec<u8>>> {
  // get phase
  let entry = match request_get(k.clone(), true, config.total_nodes, members.clone()).await? {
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
    config.total_nodes,
    members,
  )
  .await
  {
    // TODO: cloning seems bad - solved with bytes::Bytes again - theres some tech here
    Ok(responses) => {
      if responses.len() < config.total_nodes.div_ceil(2) {
        bail!(
          "failed to request write - failed to get over half of nodes - only got {} acks",
          responses.len()
        )
      }
      Ok(Some(entry.value))
    }
    Err(e) => Err(anyhow!("failed to request write: {}", e)),
  }
}
