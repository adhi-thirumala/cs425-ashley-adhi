//! Stateful AggregateByKey: groups CSV lines by column N (op arg) and emits the running count.
//! A missing column is the empty-string key.

use std::collections::HashMap;

use drainstorm_drop::{Operator, Record};

struct CountByColumn {
  column: usize,
  counts: HashMap<String, u64>,
}

impl Operator for CountByColumn {
  fn new(args: &[String]) -> anyhow::Result<Self> {
    let [column] = args else { anyhow::bail!("usage: count_by_column <N>") };
    Ok(Self { column: column.parse()?, counts: HashMap::new() })
  }

  fn process(&mut self, input: Record) -> impl IntoIterator<Item = Record> {
    let line = String::from_utf8_lossy(&input.value);
    let key = line.split(',').nth(self.column).unwrap_or("").to_owned();
    let count = self.counts.entry(key.clone()).or_default();
    *count += 1;
    Some(Record::new(key, count.to_string()))
  }
}

fn main() -> anyhow::Result<()> {
  drainstorm_drop::run::<CountByColumn>()
}
