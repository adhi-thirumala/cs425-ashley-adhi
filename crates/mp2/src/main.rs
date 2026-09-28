mod command;
mod constants;
mod gossip;
mod membership;
mod server;
mod types;

use append_only_vec::AppendOnlyVec;
use atomic_float::AtomicF32;
use dshared::Machine;
use membership::MembershipList;
use std::path::PathBuf;
use std::{
  net::{Ipv4Addr, SocketAddr::V4, SocketAddrV4},
  sync::{Arc, atomic::AtomicBool},
};
use tokio::{
  select,
  sync::mpsc::{self},
};
use tonic::transport::Server;
use tracing_subscriber::{
  EnvFilter,
  fmt::{self, time::ChronoLocal},
  layer::SubscriberExt,
  util::SubscriberInitExt,
};
use types::health::membership_service_server::MembershipServiceServer;

use clap::Parser;
use server::MembershipServer;

use crate::types::SusList;
use crate::{constants::BUF_SIZE, types::Member};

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

fn init_logging(machine_num: u8) {
  let file_layer = fmt::layer()
    .with_writer(tracing_appender::rolling::never(
      ".",
      format!("machine.{}.log", machine_num),
    ))
    .with_ansi(false)
    .with_timer(ChronoLocal::rfc_3339());

  tracing_subscriber::registry()
    .with(EnvFilter::new("info"))
    .with(file_layer)
    .init();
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
    sus_list.clone(),
  );
  let introducer: Machine = toml::from_str(&tokio::fs::read_to_string(args.config).await?)?;
  let repl_tx = tx.clone();
  let repl_port = args.port.clone();
  let repl_suspicion_enabled = suspicion_enabled.clone();
  let repl_drop_rate = drop_rate.clone();
  let repl_sus_list = sus_list.clone();

  std::thread::spawn(move || {
    let rt = tokio::runtime::Builder::new_current_thread() //repl blocks us while waiting
      .enable_all()
      .build()
      .unwrap();
    rt.block_on(async {
      command::repl(
        repl_tx,
        Member::me(repl_port),
        repl_suspicion_enabled,
        repl_drop_rate,
        repl_sus_list,
      )
      .await
      .expect("repl crashed")
    });
  });

  select! {
    // starting grpc server
    _ = tokio::spawn(Server::builder()
      .add_service(MembershipServiceServer::new(node_service.clone()))
      .serve(V4(SocketAddrV4::new(Ipv4Addr::new(0, 0, 0, 0), args.port)))) => {
          tracing::info!("process exited because server ended")
    }
    // starting gossip task
    _ = tokio::spawn(gossip::gossip(tx.clone(), introducer, node_service.suspicion_enabled)) => {
          tracing::info!("process exited because gossip thread ended")
    }
    // starting membership list thread
    _ = tokio::spawn(async move{

        let mut membership_list = MembershipList::new(args.port, suspicion_enabled.clone());
        let _ = membership_list.start(rx, tx.clone()).await;
    }) => {
          tracing::info!("process exited because membership list thread ended")

    }
    /*
    _ = command::repl(tx.clone(), Member::me(args.port), suspicion_enabled, drop_rate, sus_list) => {
          tracing::info!("process exited because repl thread ended")
    }
    */
  };

  Ok(())
}
