use crate::time::{CLEANUP, FAIL};
use crate::types::{Health, Member, MembershipListCommand};
use anyhow::{Context, Result};
use tokio::{
  select,
  sync::{
    mpsc::{Receiver, Sender},
    oneshot,
  },
  time::sleep,
};

/// this architecture seemingly fell out of heaven. initially, this was just a loop that waited
/// T_FAIL seconds, sent a request to the membership list thread, and then checked the return value
/// against the previous health value that we had. as i kept refactoring to make things
/// cancellable, i realized that we are just asking for updates with timeouts. thus, we can race the
/// update receving against
/// initially, i wanted to have the channel send nothing, but then
/// i realized that we have the race condition of our thread marking one dead, and the incoming
/// gossip request marking one as alive. to solve this, we update as dead with the old incarnation/heartbeat, and
/// it loses against a heartbeat that's newer. this makes this list operation commutative again.
/// but this still only requires one message back to the
/// membership list, and this is in the worst case as well.
pub async fn check_fail(
  member: Member,
  mut health: Health,
  tx: Sender<MembershipListCommand>,
  mut health_update: Receiver<Health>,
) -> Result<()> {
  loop {
    select! {
    new_health = health_update.recv() => {
      health = new_health.context("closed channel")?;
    }
    _ = sleep(FAIL) => {
      tx.send(MembershipListCommand::MarkDead { member: member.clone(), health: health.clone() }).await?;
        select! {
          new_health = health_update.recv() => {
            health = new_health.context("closed channel")?;
          }
          _ = sleep(CLEANUP) => {
              // the checking of the delete return value solves the race condition of
              // 1. cleanup timer goes off
              // 2. new gossip comes in that revives the node
              // 3. we send off a delete command
              // 4. it does nothing bc it is sent with a lower heartbeat than the new ndoe that has
              //    been revived
              // 5. tx.send() finishes, and the we just return Ok(()) because we think the node is
              //    dead
              // 6. there is no check_fail task running for the node since it has joined.
              // 7. bad things happen
            let (success, rx) = oneshot::channel();
            tx.send(MembershipListCommand::Delete { member: member.clone(), health: health.clone(), success }).await?;
            if rx.await? {
                return Ok(());
            }
          }
        }
      }
    }
  }
}
