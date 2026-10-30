pub(crate) mod kv {
  tonic::include_proto!("kv.v1");
}

pub(crate) use kv::Entry;

pub(crate) struct Config {
  pub(crate) consistency: Consistency,
  pub(crate) r: usize,
  pub(crate) w: usize,
  pub(crate) replication: usize,
  pub(crate) total_nodes: usize,
}

pub(crate) enum Consistency {
  Strong,
  Eventual { read_repair: bool },
}
