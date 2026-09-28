mod command;
mod constants;
mod gossip;
mod membership;
mod server;
mod types;

use dshared::Machine;
use membership::MembershipList;
use std::{net::{Ipv4Addr, SocketAddr::V4, SocketAddrV4}, path::PathBuf};
use tokio::{
  select,
  sync::mpsc::{self},
};
use tonic::transport::Server;
use tracing_subscriber::{
  EnvFilter,
  fmt::{self, time::ChronoLocal},
  layer::SubscriberExt,
  util::SubscriberInitExt,
};
use types::health::membership_service_server::MembershipServiceServer;

use clap::Parser;
use server::MembershipServer;

#[derive(Parser, Debug)]
#[command(version, about, long_about = None)]
struct Args {
  #[arg(short, long)]
  port: u16,

  #[arg(short, long)]
  machine_num: u8,

  #[arg(short, long)]
  config: PathBuf,
}

fn init_logging(machine_num: u8) {
  let file_appender = tracing_appender::rolling::never(".", format!("machine.{}.log", machine_num));
  let file_layer = fmt::layer()
    .with_writer(file_appender)
    .with_ansi(false)
    .with_timer(ChronoLocal::rfc_3339());

  tracing_subscriber::registry()
    .with(EnvFilter::new("info"))
    .with(file_layer)
    .init();
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
  let args: Args = Args::parse();
  init_logging(args.machine_num);

  let (tx, rx) = mpsc::channel(constants::BUF_SIZE);
  let mut membership_list = MembershipList::new();

  let node_service = MembershipServer::new(tx.clone(), args.port);

  let introducer: Machine = toml::from_str(&tokio::fs::read_to_string(args.config).await?)?;

  select! {
    // starting grpc server
    res = Server::builder()
      .add_service(MembershipServiceServer::new(node_service.clone()))
      .serve(V4(SocketAddrV4::new(Ipv4Addr::new(0, 0, 0, 0), node_service.info.port))) => {
    }
    // starting gossip task
    _ = gossip::gossip(tx.clone(), node_service.info, introducer) => {

    }
    // starting membership list thread
    res = membership_list.start(rx, tx.clone()) => {

    }

    // starting the repl
    res = command::repl(tx.clone(), node_service.info, node_service.suspicion_enabled, node_service.drop_rate) => {

    }
  }

  Ok(())
}
