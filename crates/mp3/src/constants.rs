use std::time::Duration;

pub(crate) const ALIVE_TIMEOUT: Duration = Duration::from_secs(5);
pub(crate) const ALIVE_INTERVAL: Duration = Duration::from_secs(30);
pub(crate) const QUERY_DURATION: Duration = Duration::from_secs(10);
pub(crate) const SEED: u32 = 425;