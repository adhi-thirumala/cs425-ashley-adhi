use atomic_float::AtomicF32;
use std::net::SocketAddr::V4;
use std::net::{IpAddr, Ipv4Addr, SocketAddrV4};
use std::sync::atomic::Ordering;
use std::sync::{Arc, atomic::AtomicBool};
use std::time::SystemTime;
use tokio::select;
use tokio::sync::mpsc::{self};
use tonic::transport::Server;
use tonic::{Request, Response, Status};

use crate::types::health::control_request::Opt;
use crate::types::health::membership_service_server::MembershipServiceServer;
use crate::types::health::{
  ControlRequest, ControlResponse, GossipRequest, GossipResponse,
  membership_service_server::MembershipService,
};
use crate::types::{Member, MembershipList, MembershipListCommand, MembershipServer};

mod command;
mod gossip;
mod membership;
mod time;
mod types;

// listens for gossip and control messages and acts accordingly
#[tonic::async_trait]
impl MembershipService for MembershipServer {
  async fn gossip(
    &self,
    request: Request<GossipRequest>,
  ) -> Result<Response<GossipResponse>, Status> {
    let gamble: f32 = rand::random(); //default is [0..1)

    //relaxed because we really don't care since its a config and itll resolve itself anyways and we
    //aren't testing races in this anyways
    if gamble <= self.drop_rate.load(Ordering::Relaxed) {
      return Ok(Response::new(GossipResponse { nothing: Some(()) }));
    }

    self
      .list
      .send(MembershipListCommand::Merge(request.into_inner()))
      .await
      .map_err(|e| tonic::Status::internal(e.to_string()))?;

    Ok(Response::new(GossipResponse { nothing: Some(()) }))
  }

  async fn control(
    &self,
    request: Request<ControlRequest>,
  ) -> Result<Response<ControlResponse>, Status> {
    let config = request.into_inner();
    match config.opt {
      Some(Opt::DropRate(rate)) => self.drop_rate.store(rate, Ordering::Relaxed),
      Some(Opt::SuspicionEnabled(sus)) => self.suspicion_enabled.store(sus, Ordering::Relaxed),
      None => (),
    };

    Ok(Response::new(ControlResponse { ack: true }))
  }
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
  let (tx, rx) = mpsc::channel(512);
  let mut membership_list = MembershipList::new();
  let me = Member {
    ip: "0.0.0.0".parse::<IpAddr>().expect("should parse"), // TODO fix
    port: 8080,
    timestamp: SystemTime::now(),
  };

  let node_service = MembershipServer {
    info: me,
    suspicion_enabled: Arc::new(AtomicBool::new(false)),
    drop_rate: Arc::new(AtomicF32::new(0.0)),
    list: tx.clone(),
  };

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
