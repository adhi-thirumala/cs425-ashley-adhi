use anyhow::anyhow;
use std::{fmt::Display, net::IpAddr};
use tonic::{Request, Response, Status};


pub(crate) mod health {
  tonic::include_proto!("health.v1");
}

use health::membership_service_server::{MembershipService};
use health::membership_service_client::MembershipServiceClient;
use health::{Config, NodeId};
pub(crate) struct NodeID {
  ip: IpAddr,
  version: u32,
  port: u16,
}

impl Display for NodeID {
  fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
    write!(
      f,
      "IP: {}, Port: {}, Version: {}",
      self.ip, self.port, self.version,
    )
  }
}

impl TryFrom<health::NodeId> for NodeID {
  type Error = anyhow::Error;
  fn try_from(n: health::NodeId) -> Result<Self, Self::Error> {
    let ip = match n.addr.ok_or(anyhow!("not an ip address"))? {
      health::node_id::Addr::V4(num) => IpAddr::V4(num.into()),
      health::node_id::Addr::V6(items) => {
        let nums: [u8; 16] = items
          .try_into()
          .map_err(|_| anyhow!("wrong number of bytes in v6 byte array"))?;
        IpAddr::V6(nums.into())
      }
    };
    Ok(NodeID {
      ip: ip,
      version: n.version,
      port: n.port.try_into().map_err(|_| anyhow!("port num too big"))?,
    })
  }
}

#[derive(Debug)]
pub(crate) struct MyNode {

}

// listens for gossip and control messages and acts accordingly
#[tonic::async_trait]
impl MembershipService for MyNode {
  async fn gossip(
    &self, 
    request: Request<NodeId>,
  ) -> Result<Response<()>, Status> {
    // possibility drop! 

    let info = request.into_inner();


    Ok(Response::new(()))
  }

  async fn control(
    &self, 
    request: Request<Config>,
  ) -> Result<Response<()>, Status> {

    Ok(Response::new(()))
  }
}