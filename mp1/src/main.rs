mod client;
mod server;

use clap::Parser;
use std::{path::PathBuf, process::exit, sync::LazyLock};

use crate::{client::client, server::serve};

//clap - cli usage ./dgrep --port/-p <listening-port> --config/-c <filename-for-config (toml)> --logs/-l <directory for logs>
#[derive(Parser)]
#[command(version, about)]
struct CliOpts {
  #[arg(short, long)]
  port: u16,

  #[arg(short, long)]
  config: PathBuf,

  #[arg(short, long)]
  log: PathBuf,

  machine_number: u32,

  client: bool,
}

pub(crate) static CLI_OPTS: LazyLock<CliOpts> = LazyLock::new(|| CliOpts::parse());

fn main() {
  if CLI_OPTS.client {
    tokio::runtime::Builder::new_current_thread()
      .enable_all()
      .build()
      .unwrap()
      .block_on(async {
        if let Err(e) = client().await {
          eprintln!("client failed with error {}", e);
          exit(1);
        }
      })
  } else {
    tokio::runtime::Builder::new_multi_thread()
      .worker_threads(std::thread::available_parallelism().unwrap().get() - 1)
      .enable_all()
      .build()
      .unwrap()
      .block_on(async {
        if let Err(e) = serve().await {
          eprintln!("client failed with error {}", e);
          exit(1);
        }
      })
  }
}
