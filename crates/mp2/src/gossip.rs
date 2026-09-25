use crate::time;
use crate::types::Health;
use crate::types::Member;
use crate::types::MembershipListCommand;
use anyhow::Result;
use anyhow::anyhow;
use tokio::sync::{mpsc::Sender, oneshot};
use tokio::time::sleep;

pub async fn check_fail(
  member: Member,
  mut health: Health,
  tx: Sender<MembershipListCommand>,
) -> Result<()> {
  let mut interval = tokio::time::interval(time::FAIL);
  interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
  loop {
    interval.tick().await;
    let (trans, recv) = oneshot::channel::<Option<Health>>();
    tx.send(MembershipListCommand::Get(member.clone(), trans))
      .await?;
    let new_health = recv
      .await?
      .ok_or_else(|| anyhow!("looked up thing that got deleted"))?;
    if new_health.timestamp == health.timestamp {
      sleep(time::CLEANUP).await;
      if new_health.timestamp == health.timestamp {
        tx.send(MembershipListCommand::Delete(member)).await?;
        return Ok(());
      }
    }
    health = new_health;
  }
}
