pub(crate) mod kv {
  tonic::include_proto!("kv.v1");
}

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
  pub consistency: Consistency,
  pub r: usize,
  pub w: usize,
  pub replication: usize,
  pub total_nodes: usize,
  pub ip: String,
  pub port: u32,
}

#[derive(Clone)]
pub(crate) enum Consistency {
  Strong,
  Eventual { read_repair: bool },
}
