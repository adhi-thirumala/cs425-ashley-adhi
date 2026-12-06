mod types;
mod cell_server;
mod drop_server;
mod durable_log;
mod topology;
mod drops;
mod source;
mod forwarder;

use std::{
  net::{Ipv4Addr, SocketAddr},
  path::PathBuf,
};

use clap::Parser;
use drainstorm_shared::cell_service_server::CellServiceServer;

use crate::{cell_server::DCellServer, types::CellInfo};

#[derive(Parser)]
#[command(version, about, long_about = None)]
struct Args {
  /// This cell's VM number (its machine_number in the machines file).
  #[arg(long)]
  vm: u8,

  #[arg(long)]
  machines: PathBuf,

  /// Port this cell's CellService listens on (the same on every cell).
  #[arg(long, default_value_t = 6769)]
  cell_port: u16,

  /// VM number the eye runs on.
  #[arg(long)]
  leader: u64,

  /// Port the eye's EyeService listens on (the eye's --port).
  #[arg(long, default_value_t = 6768)]
  eye_port: u16,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
  let args = Args::parse();
  // machine.<vm>.log in the working directory, info and up
  dshared::init_logging(args.vm);
  let (port, vm) = (args.cell_port, args.vm);
  let cell = DCellServer::new(CellInfo {
    vm: args.vm,
    machines: args.machines,
    cell_port: args.cell_port,
    leader: args.leader,
    eye_port: args.eye_port,
  })
  .await?;
  tracing::info!("cell {vm} serving on port {port}");
  dshared::grpc::server()
    .add_service(CellServiceServer::new(cell))
    .serve(SocketAddr::from((Ipv4Addr::UNSPECIFIED, port)))
    .await?;
  Ok(())
}
