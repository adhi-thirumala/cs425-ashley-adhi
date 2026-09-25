use std::error::Error;

use futures::future::join_all;
use hickory_resolver::Resolver;
use hickory_resolver::net::runtime::TokioRuntimeProvider;
use rand::rngs::ThreadRng;
use tonic::transport::Endpoint;
use tonic::{Request, Response, Status}; // Requires the `futures` crate

use crate::types::MembershipList;
use crate::types::health::membership_service_client::MembershipServiceClient;
use crate::types::health::membership_service_server::MembershipService;
use crate::types::health::{ControlRequest, ControlResponse, GossipRequest, GossipResponse};

mod gossip;
mod membership;
mod time;
mod types;

// ===============================
// hello adhi
// i am back on my bullshit
// ===============================

// #[derive(Debug)]
pub struct MyNode {
  membership_list: MembershipList,
  pub(crate) drop_rate: f32,
  pub(crate) suspicion_enabled: bool,
}

// listens for gossip and control messages and acts accordingly
#[tonic::async_trait]
impl MembershipService for MyNode {
  async fn gossip(
    &self,
    request: Request<GossipRequest>,
  ) -> Result<Response<GossipResponse>, Status> {
    // possibility drop!
    let rng: f32 = rand::random();
    if rng >= self.drop_rate {
      return Ok(Response::new(GossipResponse { nothing: Some(()) }));
    }

    let info = request.into_inner();

    // self.membership_list.merge(info, _);

    Ok(Response::new(GossipResponse { nothing: Some(()) }))
  }

  async fn control(
    &self,
    request: Request<ControlRequest>,
  ) -> Result<Response<ControlResponse>, Status> {
    let config = request.into_inner();

    // self.drop_rate = config.drop_rate;
    // self.suspicion_enabled = config.suspicion_enabled;

    Ok(Response::new(ControlResponse { ack: true }))
  }
}

async fn gossip(
  membership_list: MembershipList,
  rng: &mut ThreadRng,
  resolver: Resolver<TokioRuntimeProvider>,
) {
  let mut interval = tokio::time::interval(time::GOSSIP);
  interval.tick().await; // "The first tick completes immediately"
  interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
  loop {
    interval.tick().await;

    // connect to b random targets
    let target_futures = membership_list
      .get_targets(rng)
      .into_iter()
      .map(|member| async move {
        let uri = format!("http://{}:{}", member.ip, member.port);

        let connections = match Endpoint::from_shared(uri.clone())
          .expect("fcuk")
          .connect()
          .await
        {
          Ok(conn) => MembershipServiceClient::new(conn),
          Err(e) => {
            let mut source = e.source();
            while let Some(src) = source {
              tracing::error!("caused by {}", src);
              source = src.source();
            }
            // bail!(
            //   "failed to make connection to {} with error {}",
            //   uri, // who gaf
            //   e.to_string()
            // );
            panic!("gfy")
          }
        };

        connections
      })
      .collect::<Vec<_>>();

    let targets = join_all(target_futures).await;
    let gossip_request = membership_list.alive_list();

    // gossip a message to them
    let resp_futures = targets
      .into_iter()
      .map(|mut target| {
        let gossip_request_clone = gossip_request.clone();
        async move {
          match target
            .gossip(tonic::Request::new(gossip_request_clone))
            .await
          {
            Ok(val) => val.into_inner(),
            Err(_) => panic!("gfy"),
          }
        }
      })
      .collect::<Vec<_>>();

    let _resps = join_all(resp_futures).await; // idgaf what happesn to these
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
