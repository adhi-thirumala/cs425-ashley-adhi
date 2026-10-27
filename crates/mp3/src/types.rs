pub(crate) mod kv {
  tonic::include_proto!("kv.v1");
}

pub use kv::Entry;
