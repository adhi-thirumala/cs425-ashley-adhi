//! Stateless filter: keeps lines containing the pattern given as the only op arg.

use drainstorm_drop::{Operator, Record};

struct Grep {
  pattern: String,
}

impl Operator for Grep {
  fn new(args: &[String]) -> anyhow::Result<Self> {
    let [pattern] = args else { anyhow::bail!("usage: grep <pattern>") };
    Ok(Self { pattern: pattern.clone() })
  }

  fn process(&mut self, input: Record) -> impl IntoIterator<Item = Record> {
    input.value_str().is_ok_and(|line| line.contains(&self.pattern)).then_some(input)
  }
}

fn main() -> anyhow::Result<()> {
  drainstorm_drop::run::<Grep>()
}
