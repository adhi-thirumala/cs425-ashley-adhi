use std::error::Error;

use crate::time::{CLEANUP, FAIL, GOSSIP};
use crate::types::health::GossipRequest;
use crate::types::health::membership_service_client::MembershipServiceClient;
use crate::types::{Health, Member, MembershipListCommand};
use anyhow::{Context, Result, bail};
use dshared::MAX_MESSAGE_SIZE;
use tokio::task::JoinSet;
use tokio::{
  select,
  sync::{
    mpsc::{Receiver, Sender},
    oneshot,
  },
  time::sleep,
};
use tonic::transport::Endpoint;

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

macro_rules! increment {
  ($tx: expr, $member: ident) => {
    $tx
      .send(MembershipListCommand::Inc { member: $member })
      .await
  };
}

macro_rules! delete {
  ($tx: expr, $member: ident, $health: ident) => {
    let (success, rx) = oneshot::channel();
    $tx
      .send(MembershipListCommand::Delete {
        $member,
        $health,
        success,
      })
      .await?;
    if rx.await? {
      return Ok(());
    }
  };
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

pub async fn gossip(tx: Sender<MembershipListCommand>, me: Member /* Visual Basic! */) {
  let mut interval = tokio::time::interval(GOSSIP);
  interval.tick().await; // "The first tick completes immediately"
  interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
  loop {
    interval.tick().await;

    // connect to b random targets
    let targets_receive = send!(tx, Targets);
    match increment!(tx, me) {
      Ok(_) => {}
      Err(e) => tracing::error!("increment error: {}", e.to_string()),
    };
    let gossip_receive = send!(tx, AliveList);
    let gossip_request = match gossip_receive.await {
      Ok(list) => list,
      Err(e) => {
        //log
        continue;
      }
    };

    let mut handles = match targets_receive.await {
      Ok(targets) => targets
        .into_iter()
        .map(|member| {
          tell(
            format!("http://{}:{}", member.ip, member.port),
            gossip_request.clone(),
          )
        })
        .collect::<JoinSet<_>>(),
      Err(_e) => {
        // print that an error happened
        continue;
      }
    };

    while let Some(res) = handles.join_next().await {
      match res {
        Ok(Ok(())) => {}
        Ok(Err(e)) => tracing::error!("gossip error: {}", e.to_string()),
        Err(e) => tracing::error!("join error: {}", e.to_string()),
      }
    }
  }
}

// i initially named this yap
async fn tell(uri: String, gossip_request: GossipRequest) -> anyhow::Result<()> {
  let endpoint = Endpoint::from_shared(uri)?;
  let mut connection = match endpoint.connect().await {
    Ok(conn) => MembershipServiceClient::new(conn)
      .max_decoding_message_size(MAX_MESSAGE_SIZE)
      .max_encoding_message_size(MAX_MESSAGE_SIZE),
    Err(e) => {
      let mut source = e.source();
      while let Some(src) = source {
        tracing::error!("caused by {}", src);
        source = src.source();
      }
      bail!(
        "failed to make connection to {} with error {}",
        endpoint.uri(),
        e.to_string()
      );
    }
  };

  let _ = match connection.gossip(tonic::Request::new(gossip_request)).await {
    Ok(val) => val.into_inner(),
    Err(e) => {
      bail!(
        "failed to gossip to {} with error {}",
        endpoint.uri(),
        e.to_string()
      )
    }
  };

  Ok(())
}
