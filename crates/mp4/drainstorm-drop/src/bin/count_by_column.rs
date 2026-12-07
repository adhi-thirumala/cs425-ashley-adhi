//! Stateful AggregateByKey: groups CSV lines by column N (op arg, counting from 0) and emits the
//! key's running count as the CSV line `<key>,<count>`. A missing column is the empty-string key;
//! whitespace is kept, so `" "` is a key of its own.
//!
//! Every line of one key must reach the same task, so run this stage with
//! `--partition-column N` (same N) in its op_args: the framework then routes by that column.

use std::borrow::Cow;

use bytes::Bytes;
use drainstorm_drop::{Operator, Record, csv};
use rustc_hash::FxHashMap;

struct CountByColumn {
  column: usize,
  counts: FxHashMap<Box<[u8]>, u64>,
}

impl Operator for CountByColumn {
  fn new(args: &[String]) -> anyhow::Result<Self> {
    let [column] = args else { anyhow::bail!("usage: count_by_column <N>") };
    Ok(Self { column: column.parse()?, counts: FxHashMap::default() })
  }

  fn process(&mut self, input: Record) -> impl IntoIterator<Item = Record> {
    let key = csv::field_bytes(&input.value, self.column);
    let key_bytes = key.as_ref();
    let count = if let Some(count) = self.counts.get_mut(key_bytes) {
      *count += 1;
      *count
    } else {
      self.counts.insert(Box::from(key_bytes), 1);
      1
    };

    let mut count_buf = itoa::Buffer::new();
    let count_str = count_buf.format(count).as_bytes();
    let mut val = Vec::with_capacity(key_bytes.len() + 3 + count_str.len());
    csv::write_quoted_bytes(key_bytes, &mut val);
    val.push(b',');
    val.extend_from_slice(count_str);

    let out_key = match key {
      Cow::Borrowed(b"") => Bytes::new(),
      Cow::Borrowed(slice) => input.value.slice_ref(slice),
      Cow::Owned(vec) => Bytes::from(vec),
    };
    Some(Record::new(out_key, val))
  }
}

fn main() -> anyhow::Result<()> {
  drainstorm_drop::run::<CountByColumn>()
}

#[cfg(test)]
mod tests {
  use super::*;

  fn run_one(op: &mut CountByColumn, line: &str) -> Record {
    let mut out: Vec<_> = op.process(Record::new("in", line.to_owned())).into_iter().collect();
    assert_eq!(out.len(), 1);
    out.pop().unwrap()
  }

  #[test]
  fn running_counts_for_plain_keys() {
    let mut op = CountByColumn::new(&["1".to_owned()]).unwrap();
    assert_eq!(run_one(&mut op, "a,apple,x"), Record::new("apple", "apple,1"));
    assert_eq!(run_one(&mut op, "b,banana,y"), Record::new("banana", "banana,1"));
    assert_eq!(run_one(&mut op, "c,apple,z"), Record::new("apple", "apple,2"));
    assert_eq!(run_one(&mut op, "d,apple,w"), Record::new("apple", "apple,3"));
  }

  #[test]
  fn quotes_keys_with_commas_and_quotes() {
    let mut op = CountByColumn::new(&["0".to_owned()]).unwrap();
    assert_eq!(
      run_one(&mut op, r#""677,227",rest"#),
      Record::new("677,227", r#""677,227",1"#)
    );
    assert_eq!(
      run_one(&mut op, r#""677,227",other"#),
      Record::new("677,227", r#""677,227",2"#)
    );
    assert_eq!(
      run_one(&mut op, r#""say ""hi""",rest"#),
      Record::new(r#"say "hi""#, r#""say ""hi""",1"#)
    );
    assert_eq!(
      run_one(&mut op, r#""say ""hi""",again"#),
      Record::new(r#"say "hi""#, r#""say ""hi""",2"#)
    );
  }

  #[test]
  fn distinguishes_empty_space_and_missing_columns() {
    let mut op = CountByColumn::new(&["2".to_owned()]).unwrap();
    assert_eq!(run_one(&mut op, "a,b,"), Record::new("", ",1"));
    assert_eq!(run_one(&mut op, "a,b"), Record::new("", ",2"));
    assert_eq!(run_one(&mut op, "a,b, "), Record::new(" ", " ,1"));
    assert_eq!(run_one(&mut op, "a,b,\" \""), Record::new(" ", " ,2"));
    assert_eq!(run_one(&mut op, ""), Record::new("", ",3"));
  }
}
