mod command;
mod gossip;
mod membership;
mod server;
mod time;
mod types;

use membership::MembershipList;
use std::{
  net::{IpAddr, Ipv4Addr, SocketAddr::V4, SocketAddrV4},
  time::SystemTime,
};
use tokio::{
  select,
  sync::mpsc::{self},
};
use tonic::transport::Server;
use types::{Member, health::membership_service_server::MembershipServiceServer};

use server::MembershipServer;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
  let (tx, rx) = mpsc::channel(512);
  let mut membership_list = MembershipList::new();
  let me = Member {
    ip: "0.0.0.0".parse::<IpAddr>().expect("should parse"), // TODO fix
    port: 8080,
    timestamp: SystemTime::now(),
  };

  let node_service = MembershipServer::new(tx.clone());

  select! {
    // starting grpc server
    res = Server::builder()
      .add_service(MembershipServiceServer::new(node_service.clone()))
      .serve(V4(SocketAddrV4::new(Ipv4Addr::new(0, 0, 0, 0), me.port))) => {
    }
    // starting gossip task
    _ = gossip::gossip(tx.clone(), me) => {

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
