use std::time::Duration;

pub static GOSSIP: Duration = Duration::from_millis(50);
pub static FAIL: Duration = Duration::from_millis(500);
pub static CLEANUP: Duration = Duration::from_millis(1000);
pub static SUSPICION: Duration = Duration::from_millis(1000);
pub static FANOUT: usize = 3;
pub static BUF_SIZE: usize = 512;