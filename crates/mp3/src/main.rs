use db::Store;

mod constants;
mod db;
mod query;
mod types;

use crate::query::{read, write};

#[tokio::main]
async fn main() {
  let store = Store::new("dkvs.db").await;
}
