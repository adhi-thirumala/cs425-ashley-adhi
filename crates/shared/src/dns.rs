use hickory_resolver::{TokioResolver, net::NetError};
use std::net::IpAddr;

#[derive(Debug, thiserror::Error)]
pub enum DnsError {
  #[error("failed to build DNS resolver: {0}")]
  Build(#[source] NetError),
  #[error("failed to resolve IP for hostname {host}: {source}")]
  Lookup {
    host: String,
    #[source]
    source: NetError,
  },
  #[error("no dns records found for {0}")]
  NoRecords(String),
}

#[derive(Clone)]
pub struct Dns(TokioResolver);

impl Dns {
  pub fn new() -> Result<Self, DnsError> {
    let resolver = TokioResolver::builder_tokio()
      .and_then(|b| b.build())
      .map_err(DnsError::Build)?;
    Ok(Self(resolver))
  }

  /// Resolve `host` to its first IP address.
  pub async fn lookup(&self, host: &str) -> Result<IpAddr, DnsError> {
    let ip = self
      .0
      .lookup_ip(host)
      .await
      .map_err(|source| DnsError::Lookup {
        host: host.to_owned(),
        source,
      })?
      .iter()
      .next()
      .ok_or_else(|| DnsError::NoRecords(host.to_owned()))?;
    tracing::debug!("{host} resolved to {ip}");
    Ok(ip)
  }
}

/// One-shot lookup; build a [`Dns`] and clone it when resolving many hosts.
pub async fn lookup(host: &str) -> Result<IpAddr, DnsError> {
  Dns::new()?.lookup(host).await
}
