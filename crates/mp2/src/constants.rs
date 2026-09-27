use std::time::Duration;

pub static GOSSIP: Duration = Duration::from_nanos(300);
pub static FAIL: Duration = Duration::from_nanos(750);
pub static CLEANUP: Duration = Duration::from_nanos(750);
pub static SUSPICION: Duration = Duration::from_nanos(750);
pub static FANOUT: usize = 3;
pub static BUF_SIZE: usize = 512;