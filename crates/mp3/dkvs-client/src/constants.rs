use std::time::Duration;

pub(crate) const QUERY_DURATION: Duration = Duration::from_secs(10);

/// Largest value DKVS stores (the MP4 spec caps values at 1 MiB); bigger puts are rejected by
/// the client and by every server.
pub const MAX_VALUE_SIZE: usize = 1024 * 1024;
