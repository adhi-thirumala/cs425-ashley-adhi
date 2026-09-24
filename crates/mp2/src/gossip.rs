use crate::time;
use crate::types::Health;
use crate::types::Member;
use crate::types::MembershipListCommand;
use tokio::sync::{mpsc::Sender, oneshot};
use tokio::time::sleep;

pub async fn check_fail(member: Member, mut health: Health, tx: Sender<MembershipListCommand>) {
  let mut interval = tokio::time::interval(time::FAIL);
  interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
  loop {
    interval.tick().await;
    let (trans, recv) = oneshot::channel::<Option<Health>>();
    tx.send(MembershipListCommand::Get(member.clone(), trans));
    let Some(new_health) = recv.await.expect("send failure") else {
      return;
    };
    if new_health.timestamp == health.timestamp {
      sleep(time::CLEANUP);
      if new_health.timestamp == health.timestamp {
        tx.send(MembershipListCommand::Delete(member));
        return;
      }
    }
    health = new_health;
  }
}
