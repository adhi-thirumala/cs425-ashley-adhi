pub mod kv {
  tonic::include_proto!("kv.v1");
}

mod client;
mod constants;
pub mod error;
pub mod repl;
mod ring;

pub use client::{Client, Consistency, Options};
pub use constants::MAX_VALUE_SIZE;
pub use kv::Entry;
pub use ring::{Ring, hash, new_ring, ring_id};
