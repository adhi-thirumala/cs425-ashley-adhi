use db::Store;

mod db;

#[tokio::main]
async fn main() {
  let store = Store::new("dkvs.db").await;
}
