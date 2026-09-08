mod client;
mod server;

use clap::{Parser, Subcommand};
use std::thread::available_parallelism;
use std::{path::PathBuf, process::exit};

use crate::{client::client, server::serve};

//clap - cli usage ./dgrep --port/-p <listening-port> --config/-c <filename-for-config (toml)> --logs/-l <directory for logs>

#[derive(Parser)]
#[command(version, about, long_about = None)]
struct CliOpts {
  #[command(subcommand)]
  mode: Mode,
}

#[derive(Subcommand)]
enum Mode {
  Serve {
    #[arg(short, long)]
    port: u16,

    #[arg(short, long)]
    machine_number: u32,
  },

  Client {
    #[arg(short, long)]
    config: PathBuf,

    query: String,
  },
}

macro_rules! runtime {
     ($n: expr,  $body: block) => {{
    tracing_subscriber::fmt::init();
    tokio::runtime::Builder::new_multi_thread()
      .worker_threads($n)
      .enable_all()
      .build()
      .unwrap()
      .block_on(async $body)
     }
 }}

fn main() {
  let opts = CliOpts::parse();
  match opts.mode {
    Mode::Serve {
      port,
      machine_number,
    } => runtime!(
      //funny optimization to make
      //client on a machine have one thread while server has the rest
      available_parallelism().expect("cant get num threads").get() - 1,
      {
        if let Err(e) = serve(port, machine_number).await {
          eprintln!("server failed with error {}", e);
          exit(1);
        }
      }
    ),
    Mode::Client { config, query } => runtime!(1, {
      if let Err(e) = client(config, query).await {
        eprintln!("client failed with error {}", e);
        exit(1);
      }
    }),
  }
}
