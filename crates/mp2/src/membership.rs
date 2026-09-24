use crate::gossip::check_fail;
// background gossip process
// some bullshit
use crate::types::health::node::Addr;
use crate::types::{Health, Member, MembershipList, MembershipListCommand, health};
use anyhow::{Result, anyhow};
use std::net::IpAddr;
use std::time::SystemTime;
use tokio::sync::mpsc;

// hello!!!!! how to handle global variables?  i.e., storing, accessing, and updating the membership list

// something something scalability
// in rust we trust
/*
pub async fn detect_membership(port: u16) -> Result<()> {
  // let membership_list = vec![];

  // arg parsing

  // spawn background task to gossip (client)

  // spawn command line

  // run grpc server (spawn?)

  // tokio select so when one goes down they all go down

  let node_service = MyNode {};

  Server::builder()
    .add_service(MembershipServiceServer::new(node_service))
    .serve(V4(SocketAddrV4::new(Ipv4Addr::new(0, 0, 0, 0), port)))
    .await
    .map_err(|e| anyhow!(e.to_string()))
}

// parameters are just shoddy for now
pub fn gossip(membership_list: &Vec<NodeID>) {
  for entry in membership_list {
    // i mean send it

    // i think only send ip, port, heartbeat to stay in line with gossip

    // i think suspicion piggybacks to send ip, port, heartbeat, is/is not suspicious
  }
}
*/

impl MembershipList {
  pub async fn start(
    &mut self,
    mut receiver: mpsc::Receiver<MembershipListCommand>,
    sender: mpsc::Sender<MembershipListCommand>,
  ) -> Result<()> {
    loop {
      let Some(command) = receiver.recv().await else {
        continue;
      };
      match command {
        MembershipListCommand::Merge(new_list) => self.merge(new_list, &sender)?,
        MembershipListCommand::MarkSuspicious => todo!(),
        MembershipListCommand::Get(member, sender) => match self.get(member) {
          Some(health) => {
            sender
              .send(Some(health))
              .map_err(|_| anyhow!("failed to send get result back"))?;
          }
          None => (),
        },
        MembershipListCommand::Delete(member) => self.delete(member),
      };
    }
  }

  pub fn merge(
    &mut self,
    incoming: health::GossipRequest,
    sender: &mpsc::Sender<MembershipListCommand>,
  ) -> Result<()> {
    for node in incoming.nodes {
      let ip = match node.addr.ok_or_else(|| anyhow!("not v4 or v6"))? {
        Addr::V4(num) => IpAddr::V4(num.into()),
        Addr::V6(items) => {
          let nums: [u8; 16] = items
            .try_into()
            .map_err(|_| anyhow!("malformed v6 array"))?;
          IpAddr::V6(nums.into())
        }
      };
      let port: u16 = node.port.try_into().map_err(|_| anyhow!("too big port"))?;
      let member = Member { ip, port };
      let health = Health {
        timestamp: SystemTime::try_from(node.time.ok_or_else(|| anyhow!("didnt send timestamp"))?)
          .map_err(|_| anyhow!("failed to make real timestamp"))?,
        sus: health::Status::try_from(node.sus)?.into(),
      };
      self.merge_entry(member, health, sender.clone());
    }
    Ok(())
  }
}
