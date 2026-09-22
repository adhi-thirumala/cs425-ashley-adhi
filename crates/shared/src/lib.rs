use anyhow::Result;
use serde::Deserialize;
use std::path::Path;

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
}

pub async fn into_machines(path: impl AsRef<Path>) -> Result<Vec<Machine>> {
    let config: Config = toml::from_str(&tokio::fs::read_to_string(path).await?)?;
    Ok(config.machines)
}
