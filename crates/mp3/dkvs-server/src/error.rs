use dkvs_client::error::DKVSError;
use hickory_resolver::net::NetError;
use std::path::PathBuf;
use thiserror::Error;

#[derive(Error, Debug)]
pub enum ServerError {
  #[error(transparent)]
  Dkvs(#[from] DKVSError),

  #[error("io on {path}: {source}")]
  Io {
    path: PathBuf,
    #[source]
    source: std::io::Error,
  },

  #[error(transparent)]
  Db(#[from] rocksdb::Error),

  #[error("failed to query membership list with error {error}")]
  Membership { error: String },

  #[error(transparent)]
  Net(#[from] NetError),
}

pub type Result<T, E = ServerError> = std::result::Result<T, E>;
