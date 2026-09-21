use std::{net::IpAddr, time::SystemTime};

pub(crate) struct NodeID {
    timestamp: u64,
    ip: IpAddr,
    port: u16,
}
