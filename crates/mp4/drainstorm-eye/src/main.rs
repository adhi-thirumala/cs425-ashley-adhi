mod server;

use std::{
  net::{Ipv4Addr, SocketAddr},
  path::PathBuf,
  sync::Arc,
};

use clap::Parser;
use drainstorm_shared::eye_service_server::EyeServiceServer;
use tokio::sync::mpsc;

use crate::server::EyeServer;

#[derive(Parser)]
#[command(version, about, long_about = None)]
struct Args {
  #[arg(short, long, default_value_t = 6768)]
  port: u16,

  #[arg(long)]
  machines: PathBuf,

  /// Port every cell's CellService listens on.
  #[arg(long, default_value_t = 6769)]
  cell_port: u16,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
  let args = Args::parse();
  // debug log to the console (RUST_LOG overrides the level); the leader's audit trail is
  // separate, one file per run under audit/
  tracing_subscriber::fmt()
    .with_env_filter(
      tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
    )
    .init();
  let machines = dshared::into_machines(&args.machines).await?;
  let (rates_tx, rates_rx) = mpsc::channel(64);
  let eye = Arc::new(EyeServer::new(&machines, args.cell_port, rates_tx).await?);
  tokio::spawn({
    let eye = eye.clone();
    async move { eye.resource_manager(rates_rx).await }
  });
  dshared::grpc::server()
    .add_service(EyeServiceServer::from_arc(eye))
    .serve(SocketAddr::from((Ipv4Addr::UNSPECIFIED, args.port)))
    .await?;
  Ok(())
}
