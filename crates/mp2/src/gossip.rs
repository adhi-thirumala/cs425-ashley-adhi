use std::error::Error;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering::Relaxed;

use crate::constants::{FAIL, GOSSIP, TIMEOUT};
use crate::membership::{MembershipListCommand, Rpc, rpc};
use crate::types::health::GossipRequest;
use crate::types::{Health, Member};
use anyhow::{Context, Result, bail};
use dshared::Machine;
use tokio::task::JoinSet;
use tokio::{
  select,
  sync::{
    mpsc::{Receiver, Sender},
    oneshot,
  },
  time::sleep,
};
use tonic::Status;
use tracing::info;

macro_rules! send {
  ($tx: expr, $command: ident) => {{
    let (sender, receive) = oneshot::channel();
    if let Err(e) = $tx.send(MembershipListCommand::$command(sender)).await {
      tracing::error!("failed to send command with error: {}", e.to_string());
      continue;
    }
    match receive.await {
      Ok(val) => val,
      Err(e) => {
        tracing::error!(
          "failed to process {} with error: {}",
          stringify!($command),
          e.to_string()
        );
        continue;
      }
    }
  }};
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
  suspicion_enabled: Arc<AtomicBool>,
) -> Result<()> {
  loop {
    select! {
    new_health = health_update.recv() => {
      health = new_health.context("closed membership list channel")?;
    }
    _ = sleep(FAIL) => {
      let suspicion = suspicion_enabled.load(Relaxed);
      if suspicion {
        tx.send(MembershipListCommand::MarkSus { member, health }).await?;
        info!("Node <{}, {}, {:?} marked as suspicious", member.addr.ip(), member.addr.port(), member.timestamp);
      } else {
        tx.send(MembershipListCommand::MarkDead { member, health }).await?;
        info!("Node <{}, {}, {:?} marked as failed", member.addr.ip(), member.addr.port(), member.timestamp);
      }
        if TIMEOUT.is_zero() {
          let new_health = health_update.recv().await;
          health = new_health.context("closed membership list channel")?;
        } else {
        select! {
          new_health = health_update.recv() => {
            health = new_health.context("closed membership list channel")?;
          }
          _ = sleep(TIMEOUT) => {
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
              if !suspicion {
                delete!(tx, member, health);
              }
          }
        }
        }
      }
    }
  }
}

pub async fn gossip(
  tx: Sender<MembershipListCommand>,
  introducer: Machine,
  suspicion_enabled: Arc<AtomicBool>,
) -> Result<()> {
  info!("contacting introducer");
  contact_introducer(tx.clone(), introducer).await;
  let mut interval = tokio::time::interval(GOSSIP);
  interval.tick().await; // "The first tick completes immediately"
  interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
  tracing::info!("starting gossip loop");
  loop {
    interval.tick().await;
    tracing::info!("started new gossip round");
    let targets = send!(tx, Targets);
    let suspicion = suspicion_enabled.load(Relaxed);

    tx.send(MembershipListCommand::Increment)
      .await
      .map_err(|_| Status::internal("send failed"))?;

    // leave me alone
    let list = if suspicion {
      let (sender, receive) = oneshot::channel();
      if let Err(e) = tx.send(MembershipListCommand::List(sender)).await {
        tracing::error!("failed to send command with error: {}", e.to_string());
        continue;
      }
      match receive.await {
        Ok(val) => val,
        Err(e) => {
          tracing::error!(
            "failed to process {} with error: {}",
            stringify!(AliveList),
            e.to_string()
          );
          continue;
        }
      }
    } else {
      let (sender, receive) = oneshot::channel();
      if let Err(e) = tx
        .send(MembershipListCommand::AliveList {
          sender,
          increment: false,
        })
        .await
      {
        tracing::error!("failed to send command with error: {}", e.to_string());
        continue;
      }
      match receive.await {
        Ok(val) => val,
        Err(e) => {
          tracing::error!(
            "failed to process {} with error: {}",
            stringify!(AliveList),
            e.to_string()
          );
          continue;
        }
      }
    };

    // this block exists for logging "when a failure is detected or communicated from one machine to another"
    // we only hear failure under suspicion, therefore:
    if suspicion {
      for node in &list.nodes {
        let sus = node.sus();
        let addr = match node.socket_addr() {
          Ok(addr) => addr,
          Err(e) => {
            tracing::error!("could not parse address with error: {}", e.to_string());
            continue;
          }
        };

        match sus {
          crate::types::health::Status::Unspecified => tracing::error!(
            "Gossiping node <{}, {}, {:?}> with unspecified status",
            addr.ip(),
            addr.port(),
            node.time,
          ),
          crate::types::health::Status::Alive => {}
          crate::types::health::Status::Sus => info!(
            "Gossiping that node <{}, {}, {:?} is suspicious",
            addr.ip(),
            addr.port(),
            node.time
          ),
          crate::types::health::Status::Failed => info!(
            "Gossiping that node <{}, {}, {:?} has failed",
            addr.ip(),
            addr.port(),
            node.time
          ),
        }
      }
    }

    let mut handles = targets
      .into_iter()
      .map(|(member, rpc)| {
        tracing::info!("sent gossip message to {}", member.addr);
        tell(rpc, member.addr, list.clone())
      })
      .collect::<JoinSet<_>>();

    while let Some(res) = handles.join_next().await {
      match res {
        Ok(Ok(())) => {}
        Ok(Err(e)) => tracing::error!("gossip error: {}", e.to_string()),
        Err(e) => tracing::error!("join error: {}", e.to_string()),
      }
    }
  }
}

async fn contact_introducer(tx: Sender<MembershipListCommand>, introducer: Machine) {
  // when we first start, we try to contact the introducer.  hopefully, they send a membership list back
  let introducer_ip = dshared::dns::lookup(&introducer.hostname)
    .await
    .expect("we can look up the introducer ip");
  let (sender, receive) = oneshot::channel();
  if let Err(e) = tx
    .send(MembershipListCommand::AliveList {
      sender,
      increment: false,
    })
    .await
  {
    tracing::error!("failed to send command with error: {}", e.to_string());
  };
  let me_list = receive.await.expect("we can get a list of just ourselves");
  let addr = SocketAddr::new(introducer_ip, introducer.port);
  let _ = tell(rpc(addr), addr, me_list).await;
}

async fn tell(mut rpc: Rpc, addr: SocketAddr, gossip_request: GossipRequest) -> Result<()> {
  if let Err(e) = rpc.gossip(tonic::Request::new(gossip_request)).await {
    let mut source = e.source();
    while let Some(src) = source {
      tracing::error!("caused by {}", src);
      source = src.source();
    }
    bail!("failed to gossip to {addr} with error {e}");
  }
  Ok(())
}
