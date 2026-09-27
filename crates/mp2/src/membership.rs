use crate::gossip::check_fail;
use crate::types::{Health, Member, MembershipList, MembershipListCommand, health};
use anyhow::Context;
use anyhow::{Result, anyhow, bail};
use tokio::sync::mpsc::{self};

impl MembershipList {
  pub async fn start(
    &mut self,
    mut receiver: mpsc::Receiver<MembershipListCommand>,
    sender: mpsc::Sender<MembershipListCommand>,
  ) -> Result<()> {
    let mut rng = rand::rng();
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
        MembershipListCommand::MarkDead { member, health } => {
          self.mark_dead(member, health);
        }
        MembershipListCommand::Delete {
          member,
          health,
          success,
        } => {
          success
            .send(self.delete(member, health))
            .map_err(|_| anyhow!("send failed"))?;
        }
        MembershipListCommand::Targets(sender) => sender
          .send(self.get_targets(&mut rng))
          .map_err(|_| anyhow!("failed to send back to request caller"))?,
        MembershipListCommand::AliveList(sender) => sender
          .send(self.alive_list())
          .map_err(|_| anyhow!("failed to send back to request caller"))?,
        MembershipListCommand::Inc { member } => self.increment(member),
      };
    }
  }

  pub fn merge(
    &mut self,
    incoming: health::GossipRequest,
    sender: &mpsc::Sender<MembershipListCommand>,
  ) -> Result<()> {
    incoming.nodes.into_iter().try_for_each(|node| {
      let sus = node.sus();
      let addr = node.addr;
      let ip = addr
        .context("not v4 or v6")?
        .try_into()
        .map_err(|_| anyhow!("failed to convert into ip"))?;

      let port: u16 = node.port.try_into().map_err(|_| anyhow!("too big port"))?;
      let timestamp = match node.time {
        Some(t) => t
          .try_into()
          .map_err(|_| anyhow!("could not convert node timestamp"))?,
        None => bail!("node is missing timestamp"),
      };
      let member = Member {
        ip,
        port,
        timestamp,
      };
      match self.map.get(&member) {
        Some(idx) => {
          self.update(*idx, sus.into(), node.counter)?;
        }
        None => {
          let (tx, rx) = mpsc::channel(32);
          let health = Health {
            sus: sus.into(),
            counter: node.counter,
          };
          self.insert(member, health, tx.clone());
          let sender = sender.clone();
          tokio::spawn(async move { check_fail(member, health, sender, rx).await });
        }
      }
      Ok(())
    })?;
    Ok(())
  }
}
