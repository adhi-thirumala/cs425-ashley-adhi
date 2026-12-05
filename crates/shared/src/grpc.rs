//! Keepalive settings shared by every gRPC client and server, so a peer that vanished without a
//! RST is noticed within `KEEPALIVE_INTERVAL + KEEPALIVE_TIMEOUT` instead of hanging forever.

use std::time::Duration;

use tonic::transport::{Endpoint, Server};

pub const KEEPALIVE_INTERVAL: Duration = Duration::from_secs(10);
pub const KEEPALIVE_TIMEOUT: Duration = Duration::from_secs(5);
pub const TCP_KEEPALIVE: Duration = Duration::from_secs(30);

/// Applies the shared HTTP/2 and TCP keepalive to a client endpoint; pings even while idle so lazy
/// channels notice dead peers before the next RPC.
pub fn keepalive(endpoint: Endpoint) -> Endpoint {
  endpoint
    .http2_keep_alive_interval(KEEPALIVE_INTERVAL)
    .keep_alive_timeout(KEEPALIVE_TIMEOUT)
    .keep_alive_while_idle(true)
    .tcp_keepalive(Some(TCP_KEEPALIVE))
}

/// `Server::builder()` with the shared HTTP/2 and TCP keepalive.
pub fn server() -> Server {
  Server::builder()
    .http2_keepalive_interval(Some(KEEPALIVE_INTERVAL))
    .http2_keepalive_timeout(Some(KEEPALIVE_TIMEOUT))
    .tcp_keepalive(Some(TCP_KEEPALIVE))
}

/// One lazily connected channel per machine, at `port`, keyed by machine number (the "vm" in
/// drainstorm). `configure` adds per-caller settings (e.g. a per-RPC timeout) on top of the shared
/// keepalive. Machines whose hostname doesn't resolve are logged and skipped.
pub async fn lazy_channels(
  machines: &[crate::Machine],
  port: u16,
  configure: impl Fn(Endpoint) -> Endpoint,
) -> anyhow::Result<std::collections::HashMap<u64, tonic::transport::Channel>> {
  let dns = crate::dns::Dns::new()?;
  let addrs = machines
    .iter()
    .map(|m| {
      let (dns, hostname, vm) = (dns.clone(), m.hostname.clone(), u64::from(m.machine_number));
      async move { Ok::<_, crate::dns::DnsError>((vm, std::net::SocketAddr::new(dns.lookup(&hostname).await?, port))) }
    })
    .collect::<tokio::task::JoinSet<_>>()
    .join_all()
    .await;

  let mut channels = std::collections::HashMap::new();
  for res in addrs {
    let (vm, addr) = match res {
      Ok(x) => x,
      Err(e) => {
        tracing::error!("{e}");
        continue;
      }
    };
    let endpoint = configure(keepalive(Endpoint::from_shared(format!("http://{addr}"))?))
      .connect_timeout(Duration::from_secs(2));
    channels.insert(vm, endpoint.connect_lazy());
  }
  Ok(channels)
}
