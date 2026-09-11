mod client;
mod server;

use clap::{Parser, Subcommand};
use std::thread::available_parallelism;
use std::{path::PathBuf, process::exit};

use client::client;
use server::serve;

pub(crate) static HUNDREDMB: usize = 100 * 1024 * 1024;

#[derive(Parser)]
#[command(version, about, long_about = None)]
struct CliOpts {
  ///whether to serve or be the client
  #[command(subcommand)]
  mode: Mode,

  /// number of threads used for tokio runtime
  #[arg(long, default_value_t = available_parallelism().expect("cant get num threads").get())]
  num_threads: usize,
}

#[derive(Subcommand)]
enum Mode {
  /// start the RPC server with the log file at ./machine.<machine-number>.log
  Serve {
    ///port to start server on
    #[arg(short, long)]
    port: u16,

    ///machine number used for log file
    #[arg(short, long)]
    machine_number: u32,
  },

  ///connect to RPC servers described in <config>
  Client {
    ///TOML file stating hostnames and ports
    #[arg(short, long)]
    config: PathBuf,

    ///query to be passed to grep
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
  runtime!(opts.num_threads, {
    match opts.mode {
      Mode::Serve {
        port,
        machine_number,
      } => {
        if let Err(e) = serve(port, machine_number).await {
          eprintln!("server failed with error {}", e);
          exit(1);
        }
      }
      Mode::Client { config, query } => {
        if let Err(e) = client(config, query).await {
          eprintln!("client failed with error {}", e);
          exit(1);
        }
      }
    }
  });
}
