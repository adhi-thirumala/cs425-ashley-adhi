//! Stateful AggregateByKey: groups CSV lines by column N (op arg, counting from 0) and emits the
//! key's running count as the CSV line `<key>,<count>`. A missing column is the empty-string key;
//! whitespace is kept, so `" "` is a key of its own.
//!
//! Every line of one key must reach the same task, so run this stage with
//! `--partition-column N` (same N) in its op_args: the framework then routes by that column.

use std::collections::HashMap;

use drainstorm_drop::{Operator, Record, csv};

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
    let key = csv::field(&line, self.column).into_owned();
    let count = self.counts.entry(key.clone()).or_default();
    *count += 1;
    let value = format!("{},{count}", csv::quote(&key));
    Some(Record::new(key, value))
  }
}

fn main() -> anyhow::Result<()> {
  drainstorm_drop::run::<CountByColumn>()
}
