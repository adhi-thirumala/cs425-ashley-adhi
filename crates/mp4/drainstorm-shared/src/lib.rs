tonic::include_proto!("drainstorm.v1");

pub mod audit;
pub mod packed;
pub mod tid;
pub mod tid_set;

use std::fmt;

/// cli-friendly form, e.g. for passing the mode to a drop as an arg:
/// `plain`, `exactly_once`, `autoscale:<lw>:<hw>`
impl fmt::Display for mode::Mode {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      mode::Mode::Plain(()) => write!(f, "plain"),
      mode::Mode::ExactlyOnce(()) => write!(f, "exactly_once"),
      mode::Mode::Autoscale(Autoscale { lw, hw }) => write!(f, "autoscale:{lw}:{hw}"),
    }
  }
}
