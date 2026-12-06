mod repl;
use std::{net::SocketAddr, path::PathBuf, time::Duration};

use clap::Parser;
use dkvs_client::{
  Client, Consistency, Options, new_ring,
  repl::{Alive, ClientHandler},
};
use dshared::Machine;
use local_ip_address::local_ip;
use tonic::transport::Endpoint;

use crate::repl::DrainstormEye;
use drainstorm_shared::eye_service_client::EyeServiceClient;

#[derive(Parser)]
#[command(version, about, long_about = None)]
struct Args {
  #[arg(short, long, default_value_t = 6777)]
  port: u16,

  #[arg(short, long)]
  machine_num: u8,

  #[arg(long)]
  machines: PathBuf,

  /// TOML file with the eye's `hostname`, `port`, and `machine_number`.
  #[arg(long)]
  eye: PathBuf,

  /// Run this one command (e.g. `-- list_tasks`) and exit, instead of starting the repl.
  #[arg(last = true)]
  command: Vec<String>,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
  let args = Args::parse();
  let (ring, number_map) = new_ring(&args.machines).await?;
  let eye: Machine = toml::from_str(&tokio::fs::read_to_string(&args.eye).await?)?;
  let eye_addr = SocketAddr::new(dshared::dns::lookup(&eye.hostname).await?, eye.port);
  let eye_channel = dshared::grpc::keepalive(Endpoint::from_shared(format!("http://{eye_addr}"))?)
    .connect_timeout(Duration::from_secs(2))
    .connect_lazy();
  let client = Client::new(
    ring,
    Options {
      replication: 3,
      r: 2,
      w: 2,
      consistency: Consistency::Strong,
      addr: SocketAddr::new(
        local_ip().expect("trolled by lack of non loopback interface"),
        args.port,
      ),
    },
  )?;
  let handler = DrainstormEye {
    kv: ClientHandler {
      client,
      number_map,
      alive: Alive::Ring,
    },
    machine_num: args.machine_num.into(),
    eye: EyeServiceClient::new(eye_channel),
  };
  if args.command.is_empty() {
    return dshared::repl::repl("drainstorm > ", handler).await;
  }
  let mut cli = dshared::repl::command::<DrainstormEye>();
  println!("{}", dshared::repl::run_once(&mut cli, &handler, args.command).await);
  Ok(())
}
