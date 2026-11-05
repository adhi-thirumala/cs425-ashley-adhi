pub(crate) mod kv {
  tonic::include_proto!("kv.v1");
}

use std::collections::BTreeMap;

use dgroup_member::types::Member;
pub use kv::Entry;

// in my mind, the start up process looks like:
// 1. run with args for whatever hard initial state
// 2. give the membership service a few seconds to run and stabilize
// 3. construct config and namely the ring below
// 4. and then yeah
// what if we just hard code the list of nodes that should be there in some config - membership list
// is just a question of what nodes are alive - it's also a question of where they hash to
#[derive(Clone)]
pub(crate) struct Config {
  pub(crate) consistency: Consistency,
  pub(crate) replication: usize,
  pub(crate) ip: String,
  pub(crate) port: u32,
  pub(crate) r: usize,
  pub(crate) w: usize,
}

#[derive(Clone)]
pub(crate) enum Consistency {
  Strong,
  Eventual { read_repair: bool },
}

pub(crate) type Ring = BTreeMap<u32, Member>;
