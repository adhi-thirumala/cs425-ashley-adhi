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
  interval.tick().await; // "The first tick completes immediately"
  interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
  loop {
    interval.tick().await;
    let (trans, recv) = oneshot::channel::<Option<Health>>();
    tx.send(MembershipListCommand::Get(member.clone(), trans))
      .await?;
    let mut new_health = recv
      .await?
      .ok_or_else(|| anyhow!("looked up thing that got deleted"))?;
    if new_health.counter == health.counter {
      sleep(time::CLEANUP).await;
      let (fail_trans, fail_recv) = oneshot::channel::<Option<Health>>();
      tx.send(MembershipListCommand::Get(member.clone(), fail_trans))
        .await?;
      new_health = fail_recv
        .await?
        .ok_or_else(|| anyhow!("looked up thing that got deleted"))?;
      if new_health.counter == health.counter {
        tx.send(MembershipListCommand::Delete(member)).await?;
        return Ok(());
      }
    }
    health = new_health;
  }
}
