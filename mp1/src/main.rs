mod client;
mod server;

use clap::Parser;
use std::path::PathBuf;

//clap - cli usage ./dgrep --port/-p <listening-port> --config/-c <filename-for-config (toml)> --logs/-l <directory for logs>
#[derive(Parser)]
#[command(version, about)]
struct CliOpts {
  #[arg(short, long)]
  port: u16,

  #[arg(short, long)]
  config: PathBuf,

  #[arg(short, long)]
  logs: PathBuf,
}

#[tokio::main]
async fn main() {
  let cli = CliOpts::parse();
  if !cli.logs.is_dir() {
    eprintln!(
      "{} is not a directory, please make --logs/-l point to the directory with the relevant logs",
      cli.logs.display()
    );
    return;
  }
}
