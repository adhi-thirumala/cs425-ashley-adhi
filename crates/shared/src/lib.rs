pub mod dns;
pub mod grpc;
pub mod repl;

use anyhow::Result;
use serde::Deserialize;
use std::path::Path;
use tracing_subscriber::util::SubscriberInitExt;
use tracing_subscriber::{
  EnvFilter,
  fmt::{self, time::ChronoLocal},
  layer::SubscriberExt,
  registry,
};

#[macro_export]
macro_rules! runtime {
     ($n: expr,  $body: block) => {{
    tracing_subscriber::fmt::init();
    tokio::runtime::Builder::new_multi_thread()
      .worker_threads($n)
      .enable_all()
      .build()
      .unwrap()
      .block_on(async $body)
     }
 }}

#[macro_export]
macro_rules! handle_result {
  ($res: expr) => {
    match $res {
      Ok(Ok(_)) => (),
      Ok(Err(e)) => tracing::error!("{e}"),
      Err(e) => tracing::error!("{e}"),
    }
  };
}

/// 100Mb for now
pub const MAX_MESSAGE_SIZE: usize = 100 * 1024 * 1024;

#[derive(Deserialize)]
struct Config {
  machines: Vec<Machine>,
}
#[derive(Deserialize)]
pub struct Machine {
  pub hostname: String,
  pub port: u16,
  pub machine_number: u16,
}

pub async fn into_machines(path: impl AsRef<Path>) -> Result<Vec<Machine>> {
  let config: Config = toml::from_str(&tokio::fs::read_to_string(path).await?)?;
  Ok(config.machines)
}

pub fn init_logging(machine_num: u8) {
  let file_layer = fmt::layer()
    .with_writer(tracing_appender::rolling::never(
      ".",
      format!("machine.{}.log", machine_num),
    ))
    .with_ansi(false)
    .with_timer(ChronoLocal::rfc_3339());

  registry()
    .with(EnvFilter::new("info"))
    .with(file_layer)
    .init();
}
