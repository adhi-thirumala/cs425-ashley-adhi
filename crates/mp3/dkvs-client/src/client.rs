use crate::{
  constants::{ALIVE_INTERVAL, ALIVE_TIMEOUT, QUERY_DURATION},
  error::{DKVSError, NodeError, NodeResult, Op, Result},
  kv::{
    self, Entry, GetRequest, GetResponse, ModeRequest, MultiPutRequest, PutRequest,
    dkv_service_client::DkvServiceClient,
  },
  ring::{Ring, hash},
};
use bytes::Bytes;
use dgroup_member::types::Member;
use dshared::MAX_MESSAGE_SIZE;
use std::{
  collections::HashMap,
  error::Error,
  net::SocketAddr,
  sync::{Arc, RwLock},
  time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::task::JoinSet;
use tonic::transport::{Channel, Endpoint};

type Rpc = DkvServiceClient<Channel>;

#[derive(Clone, Copy, Debug)]
pub enum Consistency {
  Strong,
  Eventual { read_repair: bool },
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

pub struct Options {
  pub replication: usize,
  pub r: usize,
  pub w: usize,
  pub consistency: Consistency,
  /// writer id stamped into every version tag this client writes
  pub ip: String,
  pub port: u32,
}

/// Quorum coordinator over the ring.
///
/// Cloning is cheap and every clone shares the ring, the consistency mode, and one lazily
/// connected tonic `Channel` per ring member. Clones of a `Channel` multiplex over the same
/// HTTP/2 connection, so concurrent requests from any clone share it.
#[derive(Clone)]
pub struct Client {
  ring: Arc<Ring>,
  channels: Arc<HashMap<SocketAddr, Rpc>>,
  consistency: Arc<RwLock<Consistency>>,
  replication: usize,
  r: usize,
  w: usize,
  ip: Arc<str>,
  port: u32,
}

fn endpoint(addr: SocketAddr) -> NodeResult<Endpoint> {
  Ok(
    Endpoint::from_shared(format!("http://{addr}"))
      .map_err(NodeError::InvalidEndpoint)?
      .http2_keep_alive_interval(ALIVE_INTERVAL)
      .keep_alive_timeout(ALIVE_TIMEOUT)
      .keep_alive_while_idle(true)
      .timeout(QUERY_DURATION)
      .connect_timeout(Duration::from_secs(2)),
  )
}

fn rpc(channel: Channel) -> Rpc {
  DkvServiceClient::new(channel)
    .max_decoding_message_size(MAX_MESSAGE_SIZE)
    .max_encoding_message_size(MAX_MESSAGE_SIZE)
}

fn rpc_error(member: Member) -> impl FnOnce(tonic::Status) -> NodeError {
  move |e| NodeError::Rpc {
    member,
    source: Box::new(e),
  }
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

/// Joins `tasks` until `needed` succeed; on failure, reports a timeout when the timed-out nodes
/// alone could have made up the quorum.
async fn collect_quorum<T: Send + 'static>(
  tasks: &mut JoinSet<NodeResult<T>>,
  needed: usize,
  op: Op,
) -> Result<Vec<T>> {
  let mut oks = Vec::with_capacity(needed);
  let mut errors = Vec::new();
  while oks.len() < needed
    && let Some(res) = tasks.join_next().await
  {
    match res.map_err(NodeError::Join).and_then(|r| r) {
      Ok(val) => oks.push(val),
      Err(e) => {
        tracing::error!("{e}");
        errors.push(e);
      }
    }
  }
  let acks = oks.len();
  if acks >= needed {
    return Ok(oks);
  }
  let timeouts = errors.iter().filter(|e| e.is_timeout()).count();
  Err(if acks + timeouts >= needed {
    DKVSError::Timeout { op, acks, needed }
  } else {
    DKVSError::QuorumFailed {
      op,
      acks,
      needed,
      node_errors: errors,
    }
  })
}

impl Client {
  pub fn new(ring: Ring, opts: Options) -> NodeResult<Self> {
    let channels = ring
      .values()
      .map(|&member| {
        let addr: SocketAddr = member.into();
        Ok((addr, rpc(endpoint(addr)?.connect_lazy())))
      })
      .collect::<NodeResult<_>>()?;
    Ok(Self {
      ring: Arc::new(ring),
      channels: Arc::new(channels),
      consistency: Arc::new(RwLock::new(opts.consistency)),
      replication: opts.replication,
      r: opts.r,
      w: opts.w,
      ip: opts.ip.into(),
      port: opts.port,
    })
  }

  pub fn ring(&self) -> &Ring {
    &self.ring
  }

  pub fn ip(&self) -> &str {
    &self.ip
  }

  pub fn port(&self) -> u32 {
    self.port
  }

  pub fn consistency(&self) -> Consistency {
    *self.consistency.read().unwrap()
  }

  /// Changes the mode for this client and every clone of it.
  pub fn set_consistency(&self, consistency: Consistency) {
    *self.consistency.write().unwrap() = consistency;
  }

  /// Read `k` from a quorum. `alive` is the current membership; ring members missing from it are
  /// skipped. `Ok(None)` means the key does not exist.
  pub async fn get(&self, k: String, alive: &[Member]) -> Result<Option<Entry>> {
    match self.consistency() {
      Consistency::Strong => self.read_linearizable(k, alive).await,
      Consistency::Eventual { .. } => self.request_get(k, true, alive).await,
    }
  }

  /// Write `v` under `k` to a quorum; returns the replicas that acked.
  pub async fn put(&self, k: String, v: Bytes, alive: &[Member]) -> Result<Vec<Member>> {
    let timestamp = match self.consistency() {
      // if absent, the empty value has timestamp zero
      Consistency::Strong => {
        self
          .request_get(k.clone(), false, alive)
          .await?
          .map_or(0, |entry| entry.timestamp)
          + 1
      }
      Consistency::Eventual { .. } => SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock is stupid and went backwards so nuke all of it")
        .as_nanos() as u64,
    };
    let entry = Entry {
      value: v,
      timestamp,
      addr: self.ip.to_string(),
      port: self.port,
    };
    self.request_write(k, entry, alive).await
  }

  /// The replicas responsible for `k`, filtered to `alive` when given, and the quorum size `op`
  /// needs under the current mode.
  pub fn replicas(
    &self,
    k: &str,
    alive: Option<&[Member]>,
    op: Op,
  ) -> Result<(Vec<Member>, usize)> {
    let k_hash = hash(k);
    let replicas = self
      .ring
      .range(k_hash..)
      .chain(self.ring.range(..k_hash))
      .map(|(_, &member)| member)
      .take(self.replication)
      .filter(|member| {
        alive.is_none_or(|alive| {
          alive
            .iter()
            .any(|a| a.ip == member.ip && a.port == member.port)
        })
      })
      .collect::<Vec<_>>();

    let needed = match self.consistency() {
      Consistency::Strong => (self.replication + 1).div_ceil(2),
      Consistency::Eventual { .. } => match op {
        Op::Read => self.r,
        Op::Write => self.w,
      },
    };
    if replicas.len() < needed {
      return Err(DKVSError::NotEnoughReplicas {
        op,
        alive: replicas.len(),
        needed,
      });
    }
    Ok((replicas, needed))
  }

  /// The shared channel for ring members; a fresh connection for anything else.
  pub async fn connect(&self, member: Member) -> NodeResult<Rpc> {
    let addr: SocketAddr = member.into();
    if let Some(conn) = self.channels.get(&addr) {
      return Ok(conn.clone());
    }
    tracing::debug!("trying to connect to {addr}");
    match endpoint(addr)?.connect().await {
      Ok(channel) => {
        tracing::debug!("made connection to {addr}");
        Ok(rpc(channel))
      }
      Err(e) => {
        let mut source = e.source();
        while let Some(src) = source {
          tracing::error!("caused by {}", src);
          source = src.source();
        }
        Err(NodeError::Connect { member, source: e })
      }
    }
  }

  /// Read `k` from a single node, bypassing quorum.
  pub async fn get_from(&self, member: Member, k: String, value: bool) -> NodeResult<GetResponse> {
    self
      .connect(member)
      .await?
      .get(GetRequest { key: k, value })
      .await
      .map(tonic::Response::into_inner)
      .map_err(rpc_error(member))
  }

  /// Unconditionally offer `entry` to a single node; it keeps the newer version.
  pub async fn put_to(&self, member: Member, k: String, entry: Entry) -> NodeResult<()> {
    self
      .connect(member)
      .await?
      .put(PutRequest {
        key: k,
        entry: Some(entry),
      })
      .await
      .map(drop)
      .map_err(rpc_error(member))
  }

  /// Switch a node's consistency mode (the node also clears its store).
  pub async fn set_mode(&self, member: Member, mode: kv::Mode) -> NodeResult<()> {
    self
      .connect(member)
      .await?
      .mode(ModeRequest { mode: mode.into() })
      .await
      .map(drop)
      .map_err(rpc_error(member))
  }

  /// Ask a node to coordinate a put of a random value under `k`.
  pub async fn multi_put(&self, member: Member, k: String) -> NodeResult<()> {
    self
      .connect(member)
      .await?
      .multi_put(MultiPutRequest { key: k })
      .await
      .map(drop)
      .map_err(rpc_error(member))
  }

  async fn request_get(&self, k: String, value: bool, alive: &[Member]) -> Result<Option<Entry>> {
    let (replicas, needed) = self.replicas(&k, Some(alive), Op::Read)?;
    tracing::info!("Contacting {} replicas: {replicas:#?}", replicas.len());
    let mut tasks = replicas
      .into_iter()
      .map(|member| {
        let (client, k) = (self.clone(), k.clone());
        async move {
          let resp = client.get_from(member, k.clone(), value).await?;
          let status = match &resp.entry {
            Some(entry) => format!("present with timestamp {}", entry.timestamp),
            None => "absent".to_string(),
          };
          tracing::info!("Received response from {member}, key {k} is {status}");
          Ok(resp)
        }
      })
      .collect::<JoinSet<_>>();

    let results = collect_quorum(&mut tasks, needed, Op::Read).await?;

    if let Consistency::Eventual { read_repair: true } = self.consistency() {
      tokio::spawn({
        let (client, k, alive) = (self.clone(), k.clone(), alive.to_vec());
        let mut results = results.clone();
        async move {
          while let Some(res) = tasks.join_next().await {
            match res.map_err(NodeError::Join).and_then(|r| r) {
              Ok(resp) => results.push(resp),
              Err(e) => tracing::error!("{e}"),
            }
          }
          // None when there was nothing to read (not timeout or failed quorum), so nothing to repair
          if let Some(entry) = get_newest(results) {
            tracing::info!(
              "Performing read repair with value timestamped with {}",
              entry.timestamp
            );
            match client.request_write(k, entry, &alive).await {
              Ok(nodes) => tracing::info!("Nodes {nodes:?} acknowledged read repair"), // this only prints the first quorum of read repair acks, but idgaf
              Err(e) => tracing::error!("read repair had error {e}"),
            }
          }
        }
      });
    }

    let newest = get_newest(results);
    match &newest {
      Some(entry) => tracing::info!(
        "Get request for {k} succeeded, value timestamp {}",
        entry.timestamp
      ),
      None => {
        tracing::info!("Get request for {k} succeeded, value does not exist at >={needed} replicas")
      }
    }
    Ok(newest)
  }

  async fn request_write(&self, k: String, entry: Entry, alive: &[Member]) -> Result<Vec<Member>> {
    let (replicas, needed) = self.replicas(&k, Some(alive), Op::Write)?;
    let mut tasks = replicas
      .into_iter()
      .map(|member| {
        let (client, k, entry) = (self.clone(), k.clone(), entry.clone());
        async move {
          client.put_to(member, k, entry).await?;
          Ok(member)
        }
      })
      .collect::<JoinSet<_>>();

    let acks = collect_quorum(&mut tasks, needed, Op::Write).await;
    // tokio tasks are aborted when the joinset is dropped normally - just let the other ones continue
    tasks.detach_all();
    acks
    // adhi: answer: CA(P) THEOREM 😛😛😛😛😛😛 - NO AVAILABILITY UNDER NETWORK PARTITION - so don't
    // ack the write
  }

  async fn read_linearizable(&self, k: String, alive: &[Member]) -> Result<Option<Entry>> {
    let entry = match self.request_get(k.clone(), true, alive).await? {
      Some(entry) => entry,
      None => return Ok(None), // if there isnt anything when we read - its a valid ordering, also the
                               // second phase is useless bc we'd be writing nothing for some key with
                               // timestamp zero which is definitionally older than everything
    };

    self.request_write(k, entry.clone(), alive).await?;
    Ok(Some(entry))
  }
}
