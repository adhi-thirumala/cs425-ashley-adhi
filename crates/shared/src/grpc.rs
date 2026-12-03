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
