//! Stateless transform: outputs every input unchanged.

use drainstorm_drop::{Operator, Record};

struct Identity;

impl Operator for Identity {
  fn new(args: &[String]) -> anyhow::Result<Self> {
    anyhow::ensure!(args.is_empty(), "usage: identity (takes no op args)");
    Ok(Self)
  }

  fn process(&mut self, input: Record) -> impl IntoIterator<Item = Record> {
    Some(input)
  }
}

fn main() -> anyhow::Result<()> {
  drainstorm_drop::run::<Identity>()
}
