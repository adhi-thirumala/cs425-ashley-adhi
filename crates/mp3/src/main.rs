use db::Store;

mod constants;
mod db;
mod query;

use crate::query::{read, write};

pub(crate) mod kv {
  tonic::include_proto!("kv.v1");
}

#[tokio::main]
async fn main() {
  let store = Store::new("dkvs.db").await;
}
