use std::time::Duration;

pub static GOSSIP: Duration = Duration::from_millis(250);
pub static FAIL: Duration = Duration::from_millis(1000);
pub static TIMEOUT: Duration = Duration::from_millis(1500);
pub static FANOUT: usize = 1;
pub static BUF_SIZE: usize = 512;
