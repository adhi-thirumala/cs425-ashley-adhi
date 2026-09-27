use crate::membership::MembershipListCommand;
use crate::types::Member;
use crate::types::health::{
  ControlRequest, ControlResponse, GossipRequest, GossipResponse, control_request::Opt,
  membership_service_server::MembershipService,
};
use anyhow::Result;
use atomic_float::AtomicF32;
use std::net::UdpSocket;
use std::sync::{
  Arc,
  atomic::{AtomicBool, Ordering},
};
use std::time::SystemTime;
use tokio::sync::mpsc::Sender;
use tonic::{Request, Response, Status};

#[derive(Clone)]
pub struct MembershipServer {
  pub(crate) info: Member,
  pub(crate) suspicion_enabled: Arc<AtomicBool>,
  pub(crate) drop_rate: Arc<AtomicF32>,
  pub(crate) list: Sender<MembershipListCommand>,
}

impl MembershipServer {
  pub fn new(list: Sender<MembershipListCommand>, port: u16) -> Self {
    MembershipServer {
      info: Member {
        ip: get_local_ip().expect("can determine local ip"),
        port: port,
        timestamp: SystemTime::now(),
      },
      suspicion_enabled: Arc::new(false.into()),
      drop_rate: Arc::new(0.0.into()),
      list,
    }
  }
}

fn get_local_ip() -> Option<std::net::IpAddr> {
  let socket = UdpSocket::bind("0.0.0.0:0").ok()?;
  socket.connect("8.8.8.8:80").ok()?;
  socket.local_addr().ok().map(|addr| addr.ip())
}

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
