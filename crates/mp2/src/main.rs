use append_only_vec::AppendOnlyVec;
use atomic_float::AtomicF32;
use clap::Parser;
use dgroup_member::{
  MembershipList, MembershipServer, MembershipServiceServer, SusList, constants::BUF_SIZE, gossip,
  types::Member,
};
use dshared::{Machine, init_logging};
use std::{
  net::{Ipv4Addr, SocketAddr::V4, SocketAddrV4},
  path::PathBuf,
  sync::{Arc, atomic::AtomicBool},
};
use tokio::{
  select,
  sync::mpsc::{self},
};
use tonic::transport::Server;

#[derive(Parser, Debug)]
#[command(version, about, long_about = None)]
struct Args {
  #[arg(short, long)]
  port: u16,

  #[arg(short, long)]
  machine_num: u8,

  #[arg(short, long)]
  config: PathBuf,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
  let args: Args = Args::parse();
  init_logging(args.machine_num);

  let (tx, rx) = mpsc::channel(BUF_SIZE);
  let suspicion_enabled = Arc::new(AtomicBool::new(false));
  let drop_rate = Arc::new(AtomicF32::new(0.0));

  let sus_list = Arc::new(SusList {
    list: AppendOnlyVec::new(),
  });
  let node_service = MembershipServer::new(
    tx.clone(),
    args.port,
    suspicion_enabled.clone(),
    drop_rate.clone(),
  );
  let introducer: Machine = toml::from_str(&tokio::fs::read_to_string(args.config).await?)?;
  let repl_context = dgroup_member::command::Context {
    tx: tx.clone(),
    me: Member::me(args.port),
    suspicion_enabled: suspicion_enabled.clone(),
    drop_rate: drop_rate.clone(),
    sus_members: sus_list.clone(),
  };

  select! {
    // starting grpc server
    _ = tokio::spawn(Server::builder()
      .add_service(MembershipServiceServer::new(node_service.clone()))
      .serve(V4(SocketAddrV4::new(Ipv4Addr::new(0, 0, 0, 0), args.port)))) => {
          tracing::info!("process exited because server ended")
    }
    // starting gossip task
    _ = tokio::spawn(gossip(tx.clone(), introducer, suspicion_enabled.clone())) => {
          tracing::info!("process exited because gossip thread ended")
    }
    // starting membership list thread
    _ = tokio::spawn(async move{

        let mut membership_list = MembershipList::new(args.port, suspicion_enabled.clone(), sus_list.clone());
        let _ = membership_list.start(rx, tx.clone()).await;
    }) => {
          tracing::info!("process exited because membership list thread ended")

    }
    _ = dshared::repl::repl("dgroup> ", repl_context) => {
          tracing::info!("process exited because repl ended")
    }
  };

  Ok(())
}
