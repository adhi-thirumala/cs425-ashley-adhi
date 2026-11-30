pub mod kv {
  tonic::include_proto!("kv.v1");
}

mod client;
mod constants;
pub mod error;
mod ring;

pub use client::{Client, Consistency, Options};
pub use kv::Entry;
pub use ring::{Ring, hash, new_ring, ring_id};
