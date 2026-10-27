use std::time::Duration;

pub const GOSSIP: Duration = Duration::from_millis(250);
pub const FAIL: Duration = Duration::from_millis(1000);
pub const TIMEOUT: Duration = Duration::from_millis(0);
pub const FANOUT: usize = 1;
pub const BUF_SIZE: usize = 512;
