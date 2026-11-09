use dgroup_member::types::Member;
use hickory_resolver::net::NetError;
use std::path::PathBuf;
use thiserror::Error;

#[derive(Debug, Clone, Copy)]
pub enum Op {
  Read,
  Write,
}

#[derive(Error, Debug)]
pub(crate) enum DKVSError {
  #[error("{op:?}: only {alive}/{needed} replicas alive")]
  NotEnoughReplicas { op: Op, alive: usize, needed: usize },

  #[error("{op:?} timed out: {acks}/{needed} acks")]
  Timeout { op: Op, acks: usize, needed: usize },

  #[error("{op:?} quorum failed: {acks}/{needed} acks")]
  QuorumFailed {
    op: Op,
    acks: usize,
    needed: usize,
    node_errors: Vec<NodeError>,
  },

  #[error("io on {path}: {source}")]
  Io {
    path: PathBuf,
    #[source]
    source: std::io::Error,
  },
  #[error(transparent)]
  Db(#[from] rocksdb::Error),

  #[error("failed to query membership list with error {error}")]
  MembershipError { error: String },
  
  #[error(transparent)]
  Connect(#[from] crate::error::NodeError),

  #[error(transparent)]
  NetError(#[from] NetError),
}

#[derive(Error, Debug)]
pub(crate) enum NodeError {
  #[error("connect to {member}: {source}")]
  Connect {
    member: Member,
    #[source]
    source: tonic::transport::Error,
  },

  #[error("invalid endpoint: {0}")]
  InvalidEndpoint(#[source] tonic::transport::Error),

  #[error("rpc to {member}: {source}")]
  Rpc {
    member: Member,
    #[source]
    source: Box<tonic::Status>,
  },

  #[error("task panicked: {0}")]
  Join(#[from] tokio::task::JoinError),
}

impl NodeError {
  pub(crate) fn is_timeout(&self) -> bool {
    match self {
      NodeError::Rpc { source, .. } => matches!(
        source.code(),
        tonic::Code::DeadlineExceeded | tonic::Code::Cancelled
      ),
      NodeError::Connect { .. } => {
        let mut src: Option<&(dyn std::error::Error + 'static)> = Some(self);
        while let Some(e) = src {
          if let Some(io) = e.downcast_ref::<std::io::Error>() {
            return io.kind() == std::io::ErrorKind::TimedOut;
          }
          src = e.source();
        }
        false
      }
      NodeError::InvalidEndpoint(_) | NodeError::Join(_) => false,
    }
  }
}

pub(crate) type Result<T> = std::result::Result<T, DKVSError>;
pub(crate) type NodeResult<T> = std::result::Result<T, NodeError>;
