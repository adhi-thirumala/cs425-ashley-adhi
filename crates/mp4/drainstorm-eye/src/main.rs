mod server;

use std::{
  net::{Ipv4Addr, SocketAddr},
  path::PathBuf,
};

use clap::Parser;
use drainstorm_shared::eye_service_server::EyeServiceServer;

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
  let machines = dshared::into_machines(&args.machines).await?;
  let eye = EyeServer::new(&machines, args.cell_port).await?;
  dshared::grpc::server()
    .add_service(EyeServiceServer::new(eye))
    .serve(SocketAddr::from((Ipv4Addr::UNSPECIFIED, args.port)))
    .await?;
  Ok(())
}
