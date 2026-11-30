mod repl;
mod server;
mod types;
use std::path::PathBuf;

use clap::Parser;
use dkvs_client::{
  Client, Consistency, Options, new_ring,
  repl::{Alive, ClientHandler},
};
use local_ip_address::local_ip;

use crate::repl::DrainstormEye;

#[derive(Parser)]
#[command(version, about, long_about = None)]
struct Args {
  #[arg(short, long, default_value_t = 6768)]
  port: u16,

  #[arg(short, long)]
  machine_num: u8,

  #[arg(long)]
  machines: PathBuf,

  #[arg(long)]
  introducer: PathBuf,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
  let args = Args::parse();
  let (ring, number_map) = new_ring(&args.machines).await?;
  let client = Client::new(
    ring,
    Options {
      replication: 3,
      r: 2,
      w: 2,
      consistency: Consistency::Strong,
      ip: local_ip()
        .expect("trolled by lack of non loopback interface")
        .to_string(),
      port: args.port as u32,
    },
  )?;
  let eye = DrainstormEye {
    kv: ClientHandler {
      client,
      number_map,
      alive: Alive::Ring,
    },
    machine_num: args.machine_num.into(),
  };
  dshared::repl::repl("eye> ", eye).await
}
