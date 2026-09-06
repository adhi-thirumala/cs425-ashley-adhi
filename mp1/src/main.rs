mod client;
mod server;

//clap - cli usage ./dgrep <listening-port> <filename-for-config (toml)> <directory for logs>

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
  // start as server - move async task server start.
  // client - look at stdin > dgrep -------

  server::serve().await?;

  Ok(())
}