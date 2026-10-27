//  NOT INCLUDED:
// - handle get (serverside)
// - handle write (serverside)
// - key hashing

// TODO:
// - try to clone less
// - the other consistency modes lol
// - read repair

use crate::constants::{ALIVE_INTERVAL, ALIVE_TIMEOUT};
use crate::kv::dkv_service_client::DkvServiceClient;
use crate::kv::{GetRequest, GetResponse, PutRequest};

use anyhow::bail;
use dshared::MAX_MESSAGE_SIZE;
use std::fs;
use std::{error::Error, net::IpAddr};
use tokio::task::JoinSet;
use tonic::transport::Endpoint;

// state that should be moved
struct Config {
  consistency: Consistency,
  r: u8,
  w: u8,
  replication: u8,
}
enum Consistency {
  Strong,
  Eventual { read_repair: bool },
}

const CONFIG: Config = Config {
  consistency: Consistency::Strong,
  r: 2,
  w: 2,
  replication: 5,
};

// placeholder, import from somewhere else
// Suppose that the membership list has resolved IPs for us
#[derive(Debug)]
pub struct Node {
  pub ip: IpAddr,
  pub port: u16,
  // ideally we also get machine number
}

// placeholder, import from somewhere else
fn get_membership_list() -> Vec<Node> {
  vec![]
}

// make it possible to request just timestamps and not values for a given key k?
async fn request_get(k: String) -> anyhow::Result<Option<GetResponse>> {
  // TODO: filter connection to just query storage node and replicas
  let mut vt_pairs = get_connections()
    .await
    .into_iter()
    .map(|(mut conn, node)| {
      let k = k.clone();
      async move {
        match conn.get(tonic::Request::new(GetRequest { key: k })).await {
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

  let mut response_count = 0;
  let mut newest: Option<GetResponse> = None; // deep introspection
  while response_count < CONFIG.r
    && let Some(val) = vt_pairs.join_next().await
  {
    match val {
      Ok(Ok(resp)) => {
        let resp = resp.into_inner();
        if newest
          .as_ref() // prodigious thinking
          .map_or(true, |new| resp.timestamp > new.timestamp)
        {
          newest = Some(resp);
        }
        response_count += 1;
      }
      Ok(Err(e)) => tracing::error!("{}", e.to_string()),
      Err(e) => tracing::error!("join error??: {}", e.to_string()),
    }
  }

  if response_count < CONFIG.r {
    // TODO: what to do here?
  }

  Ok(newest)
}

// TODO: replication
// return vec of nodes that were written to i guess
async fn request_write(k: String, v: Vec<u8>, t: u64) -> anyhow::Result<Vec<Node>> {
  // TODO: filter connection to just write to storage node and replicas
  let mut vt_pairs = get_connections()
    .await
    .into_iter()
    .map(|(mut conn, node)| {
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
          Ok(val) => Ok((val, node)),
          Err(e) => {
            bail!(
              "failed to make query to {} with error {}",
              node.ip,
              e.to_string()
            );
          }
        }
      }
    })
    .collect::<JoinSet<_>>();

  let mut response_count = 0;
  let mut responses = vec![];
  while response_count < CONFIG.w
    && let Some(val) = vt_pairs.join_next().await
  {
    match val {
      Ok(Ok((_resp, node))) => {
        responses.push(node);
        response_count += 1;
      }
      Ok(Err(e)) => tracing::error!("{}", e.to_string()),
      Err(e) => tracing::error!("join error??: {}", e.to_string()),
    }
  }

  if response_count < CONFIG.w {
    // TODO: what to do here?
  }

  Ok(responses)
}

async fn get_connections() -> Vec<(DkvServiceClient<tonic::transport::Channel>, Node)> {
  let mut handles = get_membership_list()
    .into_iter()
    .map(|node| async move { connect(node).await })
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
  node: Node,
) -> anyhow::Result<(DkvServiceClient<tonic::transport::Channel>, Node)> {
  let uri = format!("http://{}:{}", node.ip.to_string(), node.port);
  tracing::debug!("trying to connect to {}", uri);

  let connection = match Endpoint::from_shared(uri.clone())?
    .http2_keep_alive_interval(ALIVE_INTERVAL)
    .keep_alive_timeout(ALIVE_TIMEOUT)
    .keep_alive_while_idle(true)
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

  Ok((connection, node))
}

// returns max t from all vt pairs from majority of storage nodes
// temporary value return type
// i think this is not good
async fn get(k: String) -> anyhow::Result<(Vec<u8>, u64)> {
  // query all storage nodes
  let entry = match request_get(k.clone()).await {
    // variable names are bad here
    Ok(resp) => {
      if let Some(r) = resp {
        r
      } else {
        bail!("no entry returned for key {}", k);
      }
    }
    Err(_) => bail!("failed to ???"), // TODO
  };

  // return entry
  Ok((entry.value, entry.timestamp))
}

// haven't really thought about the return type for this
// this should maybe print machine num, not ip
pub async fn write(k: String, v_path: String) -> anyhow::Result<Vec<Node>> {
  // get phase
  let entry = match get(k.clone()).await {
    Ok(res) => res,
    Err(e) => bail!("failed to get latest entry for {}: {:?}", k, e),
  };
  let t = entry.1 + 1; // something something integer overflow
  let v = match fs::read(v_path) {
    Ok(bytes) => bytes,
    Err(e) => bail!("failed to parse value into bytes: {:?}", e),
  };

  // set phase
  // read file at v and do something
  request_write(k, v, t).await
}

// placeholder return type
pub async fn read(k: String) -> anyhow::Result<Vec<u8>> {
  // get phase
  let entry = match get(k.clone()).await {
    Ok(res) => res,
    Err(e) => bail!("failed to get latest entry for {}: {:?}", k, e),
  };

  // set phase
  match request_write(k, entry.0.clone(), entry.1).await {
    // TODO: cloning seems bad
    Ok(_) => Ok(entry.0),
    Err(e) => bail!("failed to request write: {}", e),
  }
}
