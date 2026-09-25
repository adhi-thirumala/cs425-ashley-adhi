use crate::gossip::check_fail;
use crate::types::health::node::Addr;
use crate::types::{Health, Member, MembershipList, MembershipListCommand, health};
use anyhow::{Result, anyhow, bail};
use std::net::IpAddr;
use tokio::sync::mpsc;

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
        MembershipListCommand::Get(member, sender) => match self.get(member) {
          Some(health) => {
            sender
              .send(Some(health))
              .map_err(|_| anyhow!("failed to send get result back"))?;
          }
          None => (),
        },
        MembershipListCommand::Delete(member) => self.delete(member),
        MembershipListCommand::MarkDead(member) => self.mark_dead(member),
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
      let timestamp = match node.time {
        Some(t) => t.try_into().map_err(|_| anyhow!("could not convert node timestamp"))?,
        None => bail!("node is missing timestamp"),
      };
      let member = Member { ip, port, timestamp };
      let health = Health {
        counter: node.counter,
        sus: health::Status::try_from(node.sus)?.into(),
      };
      self.merge_entry(member, health, sender.clone());
    }
    Ok(())
  }
}
