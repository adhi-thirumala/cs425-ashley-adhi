mod db;
mod query;
mod constants;

use crate::query::{read, write};

pub(crate) mod kv {
  tonic::include_proto!("kv.v1");
}

#[tokio::main]
async fn main() {
  println!("Hello, world!");

  let file = String::from("./poop.txt");
  let key = String::from("poop");

  // yes, bad
  write(key.clone(), file).await;

  read(key).await;
}
