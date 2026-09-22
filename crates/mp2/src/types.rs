use std::{
    fmt::Display,
    net::IpAddr,
    time::{SystemTime, UNIX_EPOCH},
};



pub(crate) struct NodeID {
    timestamp: SystemTime,
    ip: IpAddr,
    port: u16,
}

impl Display for NodeID {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "IP: {}, Port: {}, Timestamp: {}",
            self.ip,
            self.port,
            self.timestamp
                .duration_since(UNIX_EPOCH)
                .expect("if system time before 1970 just nuke everything")
                .as_secs()
        )
    }
}

impl From<heal>

// TODO: implement From trait from the pbuf thing here
