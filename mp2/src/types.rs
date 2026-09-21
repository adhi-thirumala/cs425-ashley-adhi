use std::{net::IpAddr, time::SystemTime};

pub(crate) struct NodeID {
    timestamp: SystemTime,
    ip: IpAddr,
    port: u16,
}

// TODO: implement From trait from the pbuf thing here
