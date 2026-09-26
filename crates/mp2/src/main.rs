use atomic_float::AtomicF32;
use futures::future::join_all;
use hickory_resolver::Resolver;
use hickory_resolver::net::runtime::TokioRuntimeProvider;
use rand::rngs::ThreadRng;
use std::error::Error;
use std::sync::atomic::Ordering;
use std::sync::{Arc, atomic::AtomicBool};
use tokio::sync::mpsc::Sender;
use tonic::transport::Endpoint;
use tonic::{Request, Response, Status}; // Requires the `futures` crate

use crate::types::health::control_request::Opt;
use crate::types::health::{
  ControlRequest, ControlResponse, GossipRequest, GossipResponse,
  membership_service_client::MembershipServiceClient, membership_service_server::MembershipService,
};
use crate::types::{MembershipList, MembershipListCommand};

mod gossip;
mod membership;
mod time;
mod types;

pub struct MembershipServer {
  suspicion_enabled: Arc<AtomicBool>,
  drop_rate: Arc<AtomicF32>,
  list: Sender<MembershipListCommand>,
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

fn main() {
  println!("Hello, world!");

  // tokio select so when one goes down they all go down
  // tokio select between
  // starting grpc server
  // starting gossip task
  // starting membership list thread
  // i think this is it?
  //    - adhi

  // Ok(())
}
