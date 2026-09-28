use crate::membership::MembershipListCommand;
use crate::types::Member;
use crate::types::health::{
  ControlRequest, ControlResponse, GossipRequest, GossipResponse, control_request::Opt,
  membership_service_server::MembershipService,
};
use anyhow::Context;
use anyhow::Result;
use append_only_vec::AppendOnlyVec;
use atomic_float::AtomicF32;
use std::net::IpAddr;
use std::sync::atomic::Ordering::Relaxed;
use std::sync::{
  Arc,
  atomic::{AtomicBool, Ordering},
};
use std::time::SystemTime;
use tokio::sync::mpsc::Sender;
use tokio::time::Instant;
use tonic::{Request, Response, Status};
use tracing::info;

#[derive(Clone)]
pub struct MembershipServer {
  pub(crate) suspicion_enabled: Arc<AtomicBool>,
  pub(crate) drop_rate: Arc<AtomicF32>,
  pub(crate) list: Sender<MembershipListCommand>,
  pub(crate) me: Member,
  pub(crate) suspects: Arc<AppendOnlyVec<(Member, Instant)>>,
}

impl MembershipServer {
  pub fn new(
    list: Sender<MembershipListCommand>,
    port: u16,
    suspicion_enabled: Arc<AtomicBool>,
    drop_rate: Arc<AtomicF32>,
  ) -> Self {
    MembershipServer {
      suspicion_enabled,
      drop_rate,
      list,
      me: Member::me(port),
      suspects: Default::default(),
    }
  }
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
      info!(
        "Incoming gossip dropped, drop_rate={}, gamble={}",
        self.drop_rate.load(Ordering::Relaxed),
        gamble
      );
      return Ok(Response::new(GossipResponse { nothing: Some(()) }));
    }

    let gossip = request.into_inner();

    // this block exists for logging "when a failure is detected or communicated from one machine to another"
    // we only communicate failure under suspicion, therefore:
    if self.suspicion_enabled.load(Relaxed) {
      for node in &gossip.nodes {
        let sus = node.sus();
        let ip = match node
          .addr
          .clone()
          .context("no address")
          .and_then(IpAddr::try_from)
        {
          Ok(ip) => ip,
          Err(e) => {
            tracing::error!("could not parse address with error: {}", e.to_string());
            continue;
          }
        };
        let port = node.port as u16;
        let time = node
          .time
          .and_then(|ts| SystemTime::try_from(ts).ok())
          .expect("timestamp should parse");

        match sus {
          crate::types::health::Status::Unspecified => tracing::error!(
            "Heard node <{}, {}, {:?}> with unspecified status",
            ip,
            port,
            time,
          ),
          crate::types::health::Status::Alive => {}
          crate::types::health::Status::Sus => {
            // i'm being suspected!!!!!
            if ip == self.me.ip && port == self.me.port && time == self.me.timestamp {
              self
                .list
                .send(MembershipListCommand::Increment)
                .await
                .map_err(|_| Status::internal("send failed"))?;
            }
            info!(
              "Heard that node <{}, {}, {:?} is suspicious",
              ip, port, time
            );
            self.suspects.push((
              Member {
                ip,
                port,
                timestamp: time,
              },
              Instant::now(),
            ));
          }
          crate::types::health::Status::Failed => {
            info!("Heard that node <{}, {}, {:?} has failed", ip, port, time)
          }
        }
      }
    }

    self
      .list
      .send(MembershipListCommand::Merge(gossip))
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
      Some(Opt::SuspicionEnabled(sus)) => {
        self
          .list
          .send(MembershipListCommand::Switch(sus))
          .await
          .expect("switch works");
        self.suspicion_enabled.store(sus, Ordering::Relaxed)
      }
      None => (),
    };

    Ok(Response::new(ControlResponse { ack: true }))
  }
}
