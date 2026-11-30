use dkvs_client::error::{DKVSError, ReplError};
use dshared::dns::DnsError;
use thiserror::Error;

#[derive(Error, Debug)]
pub enum ServerError {
  #[error(transparent)]
  Dkvs(#[from] DKVSError),

  #[error(transparent)]
  Repl(#[from] ReplError),

  #[error(transparent)]
  Db(#[from] rocksdb::Error),

  #[error(transparent)]
  Dns(#[from] DnsError),
}

pub type Result<T, E = ServerError> = std::result::Result<T, E>;
