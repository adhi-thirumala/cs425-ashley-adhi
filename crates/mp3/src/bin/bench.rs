//! Benchmark client for the MP3 report measurements (LLM-written test harness, not part of DKVS).
//!
//! Reuses the DKVS coordinator code (`query::get` / `query::put`) unchanged, so every operation
//! runs the exact same ABD / quorum / read-repair path as a `get`/`put` typed into the REPL.
//!
//! Subcommands:
//! - `makedb` : build every VM's preloaded `dkvs.db` locally, through `db::Store`
//! - `run`    : one closed-loop client (one outstanding op), prints one JSON line of stats
#![allow(dead_code)]

#[path = "../constants.rs"]
mod constants;
#[path = "../db.rs"]
mod db;
#[path = "../error.rs"]
mod error;
#[path = "../query.rs"]
mod query;
#[path = "../repl.rs"]
mod repl;
#[path = "../types.rs"]
mod types;

use std::{
  collections::HashMap,
  net::SocketAddr,
  path::PathBuf,
  sync::{Arc, RwLock},
  time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use bytes::Bytes;
use clap::{Parser, Subcommand, ValueEnum};
use dgroup_member::types::Member;
use rand::{RngExt, SeedableRng, rngs::StdRng};
use tokio::task::JoinSet;
use tonic::transport::Channel;

use crate::types::{Config, Consistency, Ring, kv, new_ring};

#[derive(Clone, Copy, ValueEnum, Debug)]
enum ModeArg {
  Strong,
  Eventual,
  EventualRr,
}

impl ModeArg {
  fn consistency(self) -> Consistency {
    match self {
      ModeArg::Strong => Consistency::Strong,
      ModeArg::Eventual => Consistency::Eventual { read_repair: false },
      ModeArg::EventualRr => Consistency::Eventual { read_repair: true },
    }
  }
}

#[derive(Clone, Copy, ValueEnum, Debug)]
enum Workload {
  /// keys chosen uniformly from the whole key range
  Uniform,
  /// 99% of ops pick one of the first 10 keys, 1% pick from the rest
  Hot,
}

#[derive(Parser)]
struct Args {
  #[arg(long, default_value = "dkvs-machines.toml")]
  machines: PathBuf,
  #[command(subcommand)]
  cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
  /// build each VM's preloaded `dkvs.db` locally (through `db::Store`) holding exactly the keys
  /// the ring assigns to that VM; files land in <out>/vm<N>/
  Makedb {
    #[arg(long)]
    out: PathBuf,
    #[arg(long, default_value_t = 100_000)]
    keys: u64,
    #[arg(long, default_value_t = 1024)]
    value_size: usize,
  },
  /// time the pieces of a single replica RPC against one VM: connect, get/put over a fresh
  /// connection (what query.rs does today) and over a reused connection
  Probe {
    #[arg(long)]
    target: u16,
    #[arg(long, default_value_t = 300)]
    iters: usize,
  },
  /// time each turso step that `db::Store` performs, against a copy of a preloaded dkvs.db
  /// (two copies are needed: one for raw turso steps, one opened through `db::Store`)
  Storeprobe {
    #[arg(long)]
    raw_db: PathBuf,
    #[arg(long)]
    store_db: PathBuf,
    #[arg(long, default_value_t = 300)]
    iters: usize,
  },
  Run {
    #[arg(long, value_enum)]
    mode: ModeArg,
    #[arg(long, default_value_t = 1)]
    r: usize,
    #[arg(long, default_value_t = 1)]
    w: usize,
    #[arg(long, value_enum)]
    workload: Workload,
    #[arg(long, default_value_t = 100_000)]
    keys: u64,
    #[arg(long)]
    client_id: u32,
    #[arg(long)]
    seed: u64,
    #[arg(long, default_value_t = 180)]
    duration: u64,
    /// unix epoch milliseconds at which to start issuing operations (aligns all clients)
    #[arg(long)]
    start_at: u64,
    #[arg(long, default_value_t = 1024)]
    value_size: usize,
  },
}

type Channels = Arc<HashMap<SocketAddr, kv::dkv_service_client::DkvServiceClient<Channel>>>;

/// The gRPC channel map benchmark clients use: the same `types::new_conn_map` that `main.rs`
/// uses for `Config::channels`, so measured operations take the same connection path as the REPL.
fn ring_channels(ring: &Ring) -> anyhow::Result<Channels> {
  Ok(Arc::new(types::new_conn_map(ring)?))
}

fn config(consistency: Consistency, r: usize, w: usize, channels: Channels) -> Config {
  Config {
    consistency: Arc::new(RwLock::new(consistency)),
    replication: 5,
    // only used as the writer id in version tags
    ip: local_ip_address::local_ip().unwrap().to_string(),
    port: 0,
    r,
    w,
    channels,
  }
}

fn key(i: u64) -> String {
  format!("key{i}")
}

fn now_ms() -> u64 {
  SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .unwrap()
    .as_millis() as u64
}

async fn makedb(ring: Ring, nums: HashMap<u16, Member>, out: PathBuf, keys: u64, value_size: usize) -> anyhow::Result<()> {
  // the ring decides placement exactly as the coordinator does (get_replicas with no alive filter)
  // placement only (no RPCs), so no channels are needed
  let cfg = config(Consistency::Strong, 1, 1, Arc::new(HashMap::new()));
  let mut tasks = JoinSet::new();
  for (num, me) in nums {
    let (ring, cfg, dir) = (ring.clone(), cfg.clone(), out.join(format!("vm{num}")));
    tasks.spawn(async move {
      tokio::fs::create_dir_all(&dir).await?;
      let store = db::Store::new(dir.join("dkvs.db").to_str().unwrap()).await;
      let mut stored = 0u64;
      for i in 0..keys {
        let (replicas, _) = query::get_replicas(&key(i), &cfg, &ring, &vec![], error::Op::Write, false)?;
        if !replicas.iter().any(|m| m.ip == me.ip && m.port == me.port) {
          continue;
        }
        let mut rng = StdRng::seed_from_u64(i);
        let mut v = vec![0u8; value_size];
        rng.fill(&mut v[..]);
        // same tag on every replica; timestamp 1 is older than any later strong or eventual write
        let entry = kv::Entry { value: Bytes::from(v), timestamp: 1, addr: "preload".into(), port: 0 };
        store.put(&key(i), &entry).await?;
        stored += 1;
      }
      println!("{{\"vm\":{num},\"keys\":{stored}}}");
      anyhow::Ok(stored)
    });
  }
  let mut total = 0;
  while let Some(r) = tasks.join_next().await {
    total += r??;
  }
  anyhow::ensure!(total == keys * 5, "expected {} replica copies, wrote {total}", keys * 5);
  Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn run(
  ring: Ring,
  mode: ModeArg,
  r: usize,
  w: usize,
  workload: Workload,
  keys: u64,
  client_id: u32,
  seed: u64,
  duration: u64,
  start_at: u64,
  value_size: usize,
) -> anyhow::Result<()> {
  let cfg = config(mode.consistency(), r, w, ring_channels(&ring)?);
  let members: Vec<Member> = ring.values().copied().collect();
  let mut rng = StdRng::seed_from_u64(seed);

  let wait = start_at.saturating_sub(now_ms());
  tokio::time::sleep(Duration::from_millis(wait)).await;

  let end = Instant::now() + Duration::from_secs(duration);
  let (mut ok_get, mut ok_put, mut err_get, mut err_put, mut not_found) = (0u64, 0u64, 0u64, 0u64, 0u64);
  let (mut lat_sum_us, mut lat_sq_sum_us) = (0f64, 0f64);
  let (mut get_lat_us, mut put_lat_us) = (0f64, 0f64);
  let mut seq = 0u64;
  let t0 = Instant::now();
  while Instant::now() < end {
    let k = match workload {
      Workload::Uniform => rng.random_range(0..keys),
      Workload::Hot => {
        if rng.random_range(0..100) < 99 {
          rng.random_range(0..10)
        } else {
          rng.random_range(10..keys)
        }
      }
    };
    let is_get = rng.random_bool(0.5);
    let started = Instant::now();
    let ok = if is_get {
      match query::get(key(k), &cfg, &members, &ring).await {
        Ok(v) => {
          if v.is_none() {
            not_found += 1;
          }
          true
        }
        Err(_) => false,
      }
    } else {
      // unique value: (client, seq) prefix + seeded random tail
      let mut v = vec![0u8; value_size];
      rng.fill(&mut v[..]);
      v[..4].copy_from_slice(&client_id.to_le_bytes());
      v[4..12].copy_from_slice(&seq.to_le_bytes());
      seq += 1;
      query::put(key(k), Bytes::from(v), &cfg, &members, &ring)
        .await
        .is_ok()
    };
    let us = started.elapsed().as_secs_f64() * 1e6;
    match (is_get, ok) {
      (true, true) => {
        ok_get += 1;
        get_lat_us += us;
      }
      (false, true) => {
        ok_put += 1;
        put_lat_us += us;
      }
      (true, false) => err_get += 1,
      (false, false) => err_put += 1,
    }
    if ok {
      lat_sum_us += us;
      lat_sq_sum_us += us * us;
    }
  }
  let elapsed = t0.elapsed().as_secs_f64();
  println!(
    "{{\"client\":{client_id},\"seed\":{seed},\"elapsed\":{elapsed:.3},\"ok_get\":{ok_get},\"ok_put\":{ok_put},\"err_get\":{err_get},\"err_put\":{err_put},\"not_found\":{not_found},\"lat_sum_us\":{lat_sum_us:.1},\"lat_sq_sum_us\":{lat_sq_sum_us:.1},\"get_lat_sum_us\":{get_lat_us:.1},\"put_lat_sum_us\":{put_lat_us:.1}}}"
  );
  Ok(())
}

async fn probe(nums: HashMap<u16, Member>, target: u16, iters: usize) -> anyhow::Result<()> {
  let member = *nums
    .get(&target)
    .ok_or_else(|| anyhow::anyhow!("no VM {target}"))?;
  let entry = kv::Entry {
    value: Bytes::from(vec![7u8; 1024]),
    timestamp: 1,
    addr: "probe".into(),
    port: 0,
  };
  let get = |k: &str| kv::GetRequest { key: k.into(), value: true };
  let put = || kv::PutRequest { key: "probe-key".into(), entry: Some(entry.clone()) };
  let mut samples: Vec<(&str, Vec<f64>)> = Vec::new();
  macro_rules! time {
    ($name:expr, $body:expr) => {{
      let mut v = Vec::with_capacity(iters);
      for _ in 0..iters {
        let t = Instant::now();
        $body;
        v.push(t.elapsed().as_secs_f64() * 1e3);
      }
      samples.push(($name, v));
    }};
  }
  // an empty channel map forces `connect` down its fresh-connection path
  let fresh = config(Consistency::Strong, 1, 1, Arc::new(HashMap::new()));
  time!("connect only", query::connect(member, &fresh).await?);
  time!("get, fresh connection", query::connect(member, &fresh).await?.0.get(get("key1")).await?);
  time!("put, fresh connection", query::connect(member, &fresh).await?.0.put(put()).await?);
  let mut client = query::connect(member, &fresh).await?.0;
  time!("get, reused connection", client.get(get("key1")).await?);
  time!("get missing key, reused", client.get(get("no-such-key")).await?);
  time!("put, reused connection", client.put(put()).await?);
  for (name, mut v) in samples {
    v.sort_by(f64::total_cmp);
    println!(
      "{name:<26} p50={:.2}ms p90={:.2}ms p99={:.2}ms",
      v[v.len() / 2],
      v[v.len() * 9 / 10],
      v[v.len() * 99 / 100]
    );
  }
  Ok(())
}

// copies of db.rs's SQL (private there) so each turso step can be timed separately
const PROBE_GET: &str = "SELECT time, last_ip, last_port, value FROM kv WHERE key = ?1;";
const PROBE_PUT: &str = "INSERT INTO kv (key, value, time, last_ip, last_port) VALUES (?1, ?2, ?3, ?4, ?5)
    ON CONFLICT (key) DO UPDATE
    SET value = excluded.value, time = excluded.time, last_ip = excluded.last_ip, last_port = excluded.last_port
    WHERE (excluded.time, excluded.last_ip, excluded.last_port) > (kv.time, kv.last_ip, kv.last_port);";

async fn storeprobe(raw_db: PathBuf, store_db: PathBuf, iters: usize) -> anyhow::Result<()> {
  use turso::transaction::TransactionBehavior::Concurrent;
  let db = turso::Builder::new_local(raw_db.to_str().unwrap()).with_io("io_uring").build().await?;
  let conn = db.connect()?;
  conn.pragma_update("synchronous", "OFF").await?;
  conn.pragma_update("temp_store", "MEMORY").await?;
  let mut keys = Vec::new();
  let mut rows = conn.query("SELECT key FROM kv LIMIT 2000", ()).await?;
  while let Some(row) = rows.next().await? {
    keys.push(row.get::<String>(0)?);
  }
  drop(rows);
  anyhow::ensure!(!keys.is_empty(), "db has no keys");
  let value = vec![9u8; 1024];
  let mut ts = 10u64;
  let mut samples: Vec<(&str, Vec<f64>)> = Vec::new();
  macro_rules! time {
    ($name:expr, |$i:ident| $body:expr) => {{
      let mut v = Vec::with_capacity(iters);
      for $i in 0..iters {
        let t = Instant::now();
        $body;
        v.push(t.elapsed().as_secs_f64() * 1e3);
      }
      samples.push(($name, v));
    }};
  }
  time!("connect()", |_i| db.connect()?);
  time!("pragma synchronous", |_i| conn.pragma_update("synchronous", "OFF").await?);
  time!("pragma temp_store", |_i| conn.pragma_update("temp_store", "MEMORY").await?);
  time!("SELECT, reused conn", |i| {
    let mut r = conn.query(PROBE_GET, [keys[i % keys.len()].as_str()]).await?;
    r.next().await?
  });
  time!("SELECT, prepare_cached", |i| {
    let mut st = conn.prepare_cached(PROBE_GET).await?;
    let mut r = st.query([keys[i % keys.len()].as_str()]).await?;
    r.next().await?
  });
  let mut wconn = db.connect()?;
  wconn.pragma_update("synchronous", "OFF").await?;
  wconn.pragma_update("temp_store", "MEMORY").await?;
  time!("CONCURRENT tx+UPSERT+COMMIT, reused", |i| {
    ts += 1;
    let tx = wconn.transaction_with_behavior(Concurrent).await?;
    tx.execute(PROBE_PUT, (keys[i % keys.len()].as_str(), &value[..], ts, "probe", 0)).await?;
    tx.commit().await?
  });
  time!("UPSERT only, autocommit", |i| {
    ts += 1;
    conn.execute(PROBE_PUT, (keys[i % keys.len()].as_str(), &value[..], ts, "probe", 0)).await?
  });
  let store = db::Store::new(store_db.to_str().unwrap()).await;
  time!("Store::get (whole)", |i| store.get(&keys[i % keys.len()], true).await?);
  time!("Store::put (whole)", |i| {
    ts += 1;
    let entry = kv::Entry { value: Bytes::from(value.clone()), timestamp: ts, addr: "probe".into(), port: 0 };
    store.put(&keys[i % keys.len()], &entry).await?
  });
  for (name, mut v) in samples {
    v.sort_by(f64::total_cmp);
    println!(
      "{name:<32} p50={:.3}ms p90={:.3}ms p99={:.3}ms",
      v[v.len() / 2],
      v[v.len() * 9 / 10],
      v[v.len() * 99 / 100]
    );
  }
  Ok(())
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
  let args = Args::parse();
  let (ring, nums) = new_ring(&args.machines).await?;
  anyhow::ensure!(ring.len() == 10, "expected 10 ring members, got {}", ring.len());
  match args.cmd {
    Cmd::Makedb { out, keys, value_size } => makedb(ring, nums, out, keys, value_size).await,
    Cmd::Probe { target, iters } => probe(nums, target, iters).await,
    Cmd::Storeprobe { raw_db, store_db, iters } => storeprobe(raw_db, store_db, iters).await,
    Cmd::Run {
      mode,
      r,
      w,
      workload,
      keys,
      client_id,
      seed,
      duration,
      start_at,
      value_size,
    } => {
      run(
        ring, mode, r, w, workload, keys, client_id, seed, duration, start_at, value_size,
      )
      .await
    }
  }
}
