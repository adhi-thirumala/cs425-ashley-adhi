use append_only_vec::AppendOnlyVec;
use atomic_float::AtomicF32;
use clap::Parser;
use dgroup_member::types::Member;
use dgroup_member::{
  MembershipList, MembershipServer, MembershipServiceServer, SusList, constants::BUF_SIZE, gossip,
};
use dshared::{Machine, init_logging};
use local_ip_address::local_ip;
use dkvs::{
  db::Store,
  repl::Dkvs,
  server::DkvServer,
  types::{Config, Consistency, kv::dkv_service_server::DkvServiceServer, new_conn_map, new_ring},
};
use std::{
  net::{Ipv4Addr, SocketAddrV4},
  path::PathBuf,
  sync::{Arc, RwLock, atomic::AtomicBool},
  time::Duration,
};
use tokio::{select, sync::mpsc};
use tonic::transport::Server;

macro_rules! handle_result {
  ($res: expr) => {
    match $res {
      Ok(Ok(_)) => (),
      Ok(Err(e)) => tracing::error!("{e}"),
      Err(e) => tracing::error!("{e}"),
    }
  };
}

#[derive(Parser)]
#[command(version, about, long_about = None)]
struct Args {
  #[arg(short, long, default_value_t = 6767)]
  port: u16,

  #[arg(short, long)]
  machine_num: u8,

  #[arg(short, long, default_value_t = 2)]
  r: usize,

  #[arg(short, long, default_value_t = 2)]
  w: usize,

  #[arg(long, default_value_t = 5)]
  replication: usize,

  #[arg(long)]
  machines: PathBuf,

  #[arg(long)]
  introducer: PathBuf,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
  let args = Args::parse();
  init_logging(args.machine_num);
  let store = Store::new("dkvs.db").await;
  let (ring, number_map) = new_ring(&args.machines).await?;
  let consistency = Arc::new(RwLock::new(Consistency::Strong));
  let channels = Arc::new(new_conn_map(&ring)?);
  let config = Config {
    consistency: consistency.clone(),
    replication: args.replication,
    ip: local_ip()
      .expect("trolled by lack of non loopback interface")
      .to_string(),
    port: args.port as u32,
    r: args.r,
    w: args.w,
    channels,
  };
  let introducer: Machine = toml::from_str(&tokio::fs::read_to_string(args.introducer).await?)?;
  let (tx, rx) = mpsc::channel(BUF_SIZE);
  let suspicion_enabled = Arc::new(AtomicBool::new(false));
  let drop_rate = Arc::new(AtomicF32::new(0.0));
  let sus_list = Arc::new(SusList {
    list: AppendOnlyVec::new(),
  });

  let repl = dshared::repl::repl(
    "dkvs> ",
    Dkvs {
      config: config.clone(),
      ring: ring.clone(),
      membership_sender: tx.clone(),
      store: store.clone(),
      number_map,
      machine_num: args.machine_num.into(),
      dgroup: dgroup_member::command::Context {
        tx: tx.clone(),
        me: Member::me(args.port),
        suspicion_enabled: suspicion_enabled.clone(),
        drop_rate: drop_rate.clone(),
        sus_members: sus_list.clone(),
      },
    },
  );
  let server = Server::builder()
    .http2_keepalive_interval(Some(Duration::from_secs(10)))
    .add_service(MembershipServiceServer::new(MembershipServer::new(
      tx.clone(),
      args.port,
      suspicion_enabled.clone(),
      drop_rate.clone(),
    )))
    .add_service(DkvServiceServer::new(DkvServer {
      store: store,
      config: config,
      ring,
      membership_list: tx.clone(),
    }))
    .serve(std::net::SocketAddr::V4(SocketAddrV4::new(
      Ipv4Addr::new(0, 0, 0, 0),
      args.port,
    )));

  let gossiper = gossip(tx.clone(), introducer, suspicion_enabled.clone());

  select! {
      result = tokio::spawn(server) => { handle_result!(result) }
      result = tokio::spawn(gossiper) => { handle_result!(result) }
      result = tokio::spawn(async move {
          let mut membership_list = MembershipList::new(args.port, suspicion_enabled, sus_list);
          membership_list.start(rx, tx.clone()).await
      }) => { handle_result!(result) }
      result = tokio::spawn(repl) => { handle_result!(result) }
  }

  // race
  // - the repl
  // - the grpc service
  // config, ring, sender into membership list, start gossip task, liststore, figure out vm1, config
  Ok(())
}
