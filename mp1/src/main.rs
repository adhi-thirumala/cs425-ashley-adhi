mod client;
mod server;

capnp::generated_code!(pub mod query_capnp);
// ultimately, i think it would be nice if this were a main file accepting client or server args
// if it is server, it takes a regex to search for
//
//clap - cli usage ./dgrep <listening-port> <filename-for-config (toml)> <directory for logs>

#[tokio::main]
async fn main() {
  //start as server - move async task server start.
  // client - look at stdin > dgrep -------
}
