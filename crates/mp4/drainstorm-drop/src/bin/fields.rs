//! Stateless transform: outputs the selected CSV fields of each line, joined by commas, quoting
//! kept as in the input. The op arg lists field indices (from 0) and inclusive ranges, e.g. `0-2`
//! or `0,3,5-7`. A missing field comes out empty.

use drainstorm_drop::{Operator, Record, csv};

struct Fields {
  indices: Vec<usize>,
}

fn parse_spec(spec: &str) -> anyhow::Result<Vec<usize>> {
  let mut indices = Vec::new();
  for part in spec.split(',') {
    match part.split_once('-') {
      Some((lo, hi)) => {
        let (lo, hi): (usize, usize) = (lo.trim().parse()?, hi.trim().parse()?);
        anyhow::ensure!(lo <= hi, "empty range {part:?}");
        indices.extend(lo..=hi);
      }
      None => indices.push(part.trim().parse()?),
    }
  }
  Ok(indices)
}

impl Operator for Fields {
  fn new(args: &[String]) -> anyhow::Result<Self> {
    let [spec] = args else { anyhow::bail!("usage: fields <i|lo-hi>[,...]  (e.g. 0-2)") };
    Ok(Self { indices: parse_spec(spec)? })
  }

  fn process(&mut self, input: Record) -> impl IntoIterator<Item = Record> {
    let line = String::from_utf8_lossy(&input.value);
    let raw: Vec<&str> = csv::raw_fields(&line).collect();
    let mut value = String::with_capacity(line.len());
    for (n, &i) in self.indices.iter().enumerate() {
      if n > 0 {
        value.push(',');
      }
      value.push_str(raw.get(i).copied().unwrap_or(""));
    }
    Some(Record::new(input.key, value))
  }
}

fn main() -> anyhow::Result<()> {
  drainstorm_drop::run::<Fields>()
}

#[cfg(test)]
mod tests {
  use super::*;

  #[test]
  fn spec_parsing() {
    assert_eq!(parse_spec("0-2").unwrap(), [0, 1, 2]);
    assert_eq!(parse_spec("0,3,5-6").unwrap(), [0, 3, 5, 6]);
    assert!(parse_spec("2-1").is_err());
    assert!(parse_spec("x").is_err());
  }

  #[test]
  fn keeps_quoted_fields_whole() {
    let mut op = Fields::new(&["0-2".to_owned()]).unwrap();
    let row = r#""677,227","612,075",D3-1,FAIR OAKS DR"#;
    let out: Vec<_> = op.process(Record::new("k", row)).into_iter().collect();
    assert_eq!(out, [Record::new("k", r#""677,227","612,075",D3-1"#)]);
  }
}
