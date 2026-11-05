use db::Store;

mod constants;
mod db;
mod error;
mod query;
mod server;
mod types;

#[tokio::main]
async fn main() {
  let store = Store::new("dkvs.db").await;
}
