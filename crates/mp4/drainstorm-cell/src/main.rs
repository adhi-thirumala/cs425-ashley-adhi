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
  time::Duration,
};

use clap::Parser;
use mimalloc::MiMalloc;
use drainstorm_shared::cell_service_server::CellServiceServer;

use crate::{
  cell_server::DCellServer,
  types::{BatchConfig, CellInfo},
};

/// glibc malloc's arena locking showed up as ~30% of the source cell's CPU under load
#[global_allocator]
static GLOBAL: MiMalloc = MiMalloc;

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

  /// Max processed tuples per DKVS write (durable log, final output, acks); 1 = no batching.
  #[arg(long, default_value_t = 4096, value_parser = clap::value_parser!(u64).range(1..))]
  batch_size: u64,

  /// Max milliseconds a processed tuple waits for its batch to be written to DKVS.
  #[arg(long, default_value_t = 50, value_parser = clap::value_parser!(u64).range(1..))]
  batch_ms: u64,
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
    batch: BatchConfig {
      max_entries: args.batch_size as usize,
      max_delay: Duration::from_millis(args.batch_ms),
    },
  })
  .await?;
  tracing::info!("cell {vm} serving on port {port}");
  const STREAM_WINDOW_BYTES: u32 = 8 * 1024 * 1024;
  const CONN_WINDOW_BYTES: u32 = 16 * 1024 * 1024;
  const MAX_MSG_BYTES: usize = 32 * 1024 * 1024;

  dshared::grpc::server()
    .tcp_nodelay(true)
    .initial_stream_window_size(Some(STREAM_WINDOW_BYTES))
    .initial_connection_window_size(Some(CONN_WINDOW_BYTES))
    .http2_adaptive_window(Some(true))
    .add_service(
      CellServiceServer::new(cell)
        .max_decoding_message_size(MAX_MSG_BYTES)
        .max_encoding_message_size(MAX_MSG_BYTES),
    )
    .serve(SocketAddr::from((Ipv4Addr::UNSPECIFIED, port)))
    .await?;
  Ok(())
}
