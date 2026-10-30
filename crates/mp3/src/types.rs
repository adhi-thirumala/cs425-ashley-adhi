pub(crate) mod kv {
  tonic::include_proto!("kv.v1");
}

use std::{collections::BTreeMap, sync::Arc};  // there exists a turso BTreeMap?

pub use kv::Entry;

// in my mind, the start up process looks like:
  // 1. run with args for whatever hard initial state
  // 2. give the membership service a few seconds to run and stabilize
  // 3. construct config and namely the ring below
  // 4. and then yeah
pub(crate) struct Config {
  pub consistency: Consistency,
  pub r: usize,
  pub w: usize,
  pub replication: usize,
  pub total_nodes: usize,
  pub ring: BTreeMap<u32, Arc<str>>, // ring[hash] -> http://{ip}:{port}
}
pub(crate) enum Consistency {
  Strong,
  Eventual { read_repair: bool },
}
