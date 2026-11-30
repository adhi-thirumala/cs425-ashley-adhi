mod kv {
  tonic::include_proto!("kv.v1");
}

pub mod db;
pub mod error;
pub mod repl;
pub mod server;
