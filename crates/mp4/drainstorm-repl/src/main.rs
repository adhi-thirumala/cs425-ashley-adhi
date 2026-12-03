mod repl;
use std::{collections::HashMap, net::SocketAddr, path::PathBuf, time::Duration};

use clap::Parser;
use dkvs_client::{
  Client, Consistency, Options, new_ring,
  repl::{Alive, ClientHandler},
};
use local_ip_address::local_ip;
use tonic::transport::Endpoint;

use crate::repl::DrainstormEye;
use drainstorm_shared::cell_service_client::CellServiceClient;

#[derive(Parser)]
#[command(version, about, long_about = None)]
struct Args {
  #[arg(short, long, default_value_t = 6777)]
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
  let machine_channels = number_map
    .iter()
    .map(|(&vm, member)| {
      let addr = member.addr;
      let channel = dshared::grpc::keepalive(Endpoint::from_shared(format!("http://{addr}"))?)
        .connect_timeout(Duration::from_secs(2))
        .connect_lazy();
      Ok((vm as u64, CellServiceClient::new(channel)))
    })
    .collect::<anyhow::Result<HashMap<_, _>>>()?;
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
  let eye = DrainstormEye {
    kv: ClientHandler {
      client,
      number_map,
      alive: Alive::Ring,
    },
    machine_num: args.machine_num.into(),
    machine_channels,
  };
  dshared::repl::repl("drainstorm > ", eye).await
  // select against this and the drainstorm server - other than that - if we impl all of those
  // and the drainstorm cli command - we should be fine - doesnt require us to do anything else
  // since we know the grpc function stubs
}
