//! Source drop: identity operator. Its cell reads `input_src_file` and feeds it one tuple per
//! line (see drainstorm-cell's `source` module), so this process holds no state.

use drainstorm_drop::{Operator, Record};

struct Source;

impl Operator for Source {
  // the cell already assigns the line number as the id; the source adds no output index
  const KEEP_INPUT_ID: bool = true;

  fn new(args: &[String]) -> anyhow::Result<Self> {
    anyhow::ensure!(args.is_empty(), "usage: drainstorm_source (takes no op args)");
    Ok(Self)
  }

  fn process(&mut self, input: Record) -> impl IntoIterator<Item = Record> {
    Some(input)
  }
}

fn main() -> anyhow::Result<()> {
  drainstorm_drop::run::<Source>()
}
