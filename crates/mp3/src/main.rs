mod constants;
mod db;
mod error;
mod query;
mod repl;
mod server;
mod types;

use append_only_vec::AppendOnlyVec;
use arc_swap::ArcSwap;
use atomic_float::AtomicF32;
use clap::Parser;
use db::Store;
use dgroup_member::{MembershipServer, MembershipServiceServer, SusList, constants::BUF_SIZE};
use dshared::{Machine, init_logging};
use local_ip_address::local_ip;
use server::DkvServer;
use std::{
  net::{Ipv4Addr, SocketAddrV4},
  path::PathBuf,
  sync::{Arc, atomic::AtomicBool},
};
use tokio::{select, sync::mpsc};
use tonic::transport::Server;
use turso::core::alloc::Arc;

use crate::types::{Config, kv::dkv_service_server::DkvServiceServer, new_ring};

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

  #[arg(short, long, default_value_t = 5)]
  replication: usize,

  #[arg(short, long)]
  machines: PathBuf,

  #[arg(short, long)]
  introducer: PathBuf,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
  let args = Args::parse();
  init_logging(args.machine_num);

  let store = Store::new("dkvs.db").await;
  let ring = new_ring(args.machines).await?;
  let config = ArcSwap::new(Arc::new(Config {
    consistency: types::Consistency::Strong,
    replication: args.replication,
    ip: local_ip()
      .expect("trolled by lack of non loopback interface")
      .to_string(),
    port: args.port as u32,
    r: args.r,
    w: args.w,
  }));
  let introducer: Machine = toml::from_str(&tokio::fs::read_to_string(args.introducer).await?)?;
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
  let server = Server::builder()
    .add_service(MembershipServiceServer::new(node_service))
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

  select! {
      _ = tokio::spawn(server) => {

      }
      _ = stuff => {

      }
  }

  // race
  // - the repl
  // - the grpc service
  // config, ring, sender into membership list, start gossip task, liststore, figure out vm1, config
  Ok(())
}
