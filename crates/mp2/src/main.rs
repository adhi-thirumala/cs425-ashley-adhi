mod command;
mod gossip;
mod membership;
mod server;
mod constants;
mod types;

use membership::MembershipList;
use std::{
  net::{Ipv4Addr, SocketAddr::V4, SocketAddrV4},
};
use tokio::{
  select,
  sync::mpsc::{self},
};
use tonic::transport::Server;
use types::{health::membership_service_server::MembershipServiceServer};

use server::MembershipServer;
use clap::Parser;

#[derive(Parser, Debug)]
#[command(version, about, long_about = None)]
struct Args {
    #[arg(short, long)]
    port: u16,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
  let args = Args::parse();
  let (tx, rx) = mpsc::channel(constants::BUF_SIZE);
  let mut membership_list = MembershipList::new();

  let node_service = MembershipServer::new(tx.clone(), args.port);

  select! {
    // starting grpc server
    res = Server::builder()
      .add_service(MembershipServiceServer::new(node_service.clone()))
      .serve(V4(SocketAddrV4::new(Ipv4Addr::new(0, 0, 0, 0), node_service.info.port))) => {
    }
    // starting gossip task
    _ = gossip::gossip(tx.clone(), node_service.info) => {

    }
    // starting membership list thread
    res = membership_list.start(rx, tx.clone()) => {

    }

    // starting the repl
    res = command::repl(tx.clone(), node_service) => {

    }
  }

  Ok(())
}
