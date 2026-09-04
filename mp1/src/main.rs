mod client;
mod server;

capnp::generated_code!(pub mod query_capnp);
// ultimately, i think it would be nice if this were a main file accepting client or server args
// if it is server, it takes a regex to search for

#[tokio::main]
async fn main() {}
