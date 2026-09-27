use std::error::Error;

use crate::time::{CLEANUP, FAIL, GOSSIP};
use crate::types::health::membership_service_client::MembershipServiceClient;
use crate::types::{Health, Member, MembershipListCommand};
use anyhow::{Context, Result};
use futures::future::join_all;
use rand::rngs::ThreadRng;
use tokio::{
  select,
  sync::{
    mpsc::{Receiver, Sender},
    oneshot,
  },
  time::sleep,
};
use tonic::transport::Endpoint;

// yes virtually duplicates but having a different names is valuable imo
// but change if u have a different opinion
macro_rules! send {
  ($tx: expr, $command: ident) => {{
    let (chan, receive) = oneshot::channel();
    if let Err(e) = $tx.send(MembershipListCommand::$command(chan)).await {
      // log
      continue;
    }

    receive
  }};
}

macro_rules! delete {
  ($tx: expr, $member: ident, $health: ident) => {
    let (success, rx) = oneshot::channel();
    $tx.send(MembershipListCommand::Delete { $member, $health, success }).await?;
    if rx.await? {
      return Ok(());
    }
  }
}

/// this architecture seemingly fell out of heaven. initially, this was just a loop that waited
/// T_FAIL seconds, sent a request to the membership list thread, and then checked the return value
/// against the previous health value that we had. as i kept refactoring to make things
/// cancellable, i realized that we are just asking for updates with timeouts. thus, we can race the
/// update receving against initially, i wanted to have the channel send nothing, but then
/// i realized that we have the race condition of our thread marking one dead, and the incoming
/// it loses against a heartbeat that's newer. this makes this list operation commutative again.
/// but this still only requires one message back to the membership list, and this is in the worst case as well.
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
            delete!(tx, member, health);
          }
        }
      }
    }
  }
}

async fn gossip(tx: Sender<MembershipListCommand>, rng: &mut ThreadRng) {
  let mut interval = tokio::time::interval(GOSSIP);
  interval.tick().await; // "The first tick completes immediately"
  interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
  loop {
    interval.tick().await;

    // connect to b random targets
    let receive = send!(tx, Targets);

    match receive.await {
      Ok(t) => {
        let target_futures = t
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
        let receive = send!(tx, AliveList);
        let gossip_request = match receive.await {
          Ok(list) => list,
          Err(e) => {
            //log
            continue;
          }
        };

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
      Err(_e) => {
        //print that an error happened
      }
    };
  }
}
