use dkvs_client::error::{DKVSError, ReplError};
use hickory_resolver::net::NetError;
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
  Net(#[from] NetError),
}

pub type Result<T, E = ServerError> = std::result::Result<T, E>;
