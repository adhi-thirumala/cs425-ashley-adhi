use dgroup_member::types::Member;
use thiserror::Error;

#[derive(Debug, Clone, Copy)]
pub enum Op {
  Read,
  Write,
}

#[derive(Error, Debug)]
pub enum DKVSError {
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

  #[error("value is {size} bytes; the limit is {max}")]
  ValueTooLarge { size: usize, max: usize },
}

#[derive(Error, Debug)]
pub enum NodeError {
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
  pub fn is_timeout(&self) -> bool {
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

#[derive(Error, Debug)]
pub enum ReplError {
  #[error(transparent)]
  Dkvs(#[from] DKVSError),

  #[error("io on {path}: {source}")]
  Io {
    path: std::path::PathBuf,
    #[source]
    source: std::io::Error,
  },

  #[error("failed to query membership list with error {error}")]
  Membership { error: String },
}

pub type Result<T, E = DKVSError> = std::result::Result<T, E>;
pub type NodeResult<T, E = NodeError> = std::result::Result<T, E>;
pub type ReplResult<T, E = ReplError> = std::result::Result<T, E>;
