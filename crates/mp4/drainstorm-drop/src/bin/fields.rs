//! Stateless transform: outputs the selected CSV fields of each line, joined by commas, quoting
//! kept as in the input. The op arg lists field indices (from 0) and inclusive ranges, e.g. `0-2`
//! or `0,3,5-7`. A missing field comes out empty.

use drainstorm_drop::{Operator, Record, csv};

struct Fields {
  indices: Vec<usize>,
  max_index: usize,
  is_contiguous: bool,
  scratch_fields: Vec<(usize, usize)>,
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
    let indices = parse_spec(spec)?;
    let max_index = indices.iter().copied().max().unwrap_or(0);
    let is_contiguous = !indices.is_empty() && indices.windows(2).all(|w| w[1] == w[0] + 1);
    Ok(Self {
      indices,
      max_index,
      is_contiguous,
      scratch_fields: Vec::with_capacity(max_index + 1),
    })
  }

  fn process(&mut self, input: Record) -> impl IntoIterator<Item = Record> {
    self.scratch_fields.clear();
    let line = &input.value;
    let base = line.as_ptr() as usize;
    for field in csv::raw_fields_bytes(line).take(self.max_index + 1) {
      let start = field.as_ptr() as usize - base;
      self.scratch_fields.push((start, start + field.len()));
    }

    if self.is_contiguous && self.scratch_fields.len() > self.max_index {
      let start = self.scratch_fields[self.indices[0]].0;
      let end = self.scratch_fields[self.max_index].1;
      return Some(Record::new(input.key, input.value.slice(start..end)));
    }

    let mut cap = self.indices.len().saturating_sub(1);
    for &i in &self.indices {
      if let Some(&(start, end)) = self.scratch_fields.get(i) {
        cap += end - start;
      }
    }

    let mut out = Vec::with_capacity(cap);
    for (n, &i) in self.indices.iter().enumerate() {
      if n > 0 {
        out.push(b',');
      }
      if let Some(&(start, end)) = self.scratch_fields.get(i) {
        out.extend_from_slice(&line[start..end]);
      }
    }
    Some(Record::new(input.key, out))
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

  #[test]
  fn out_of_order_and_duplicate_indices() {
    let mut op = Fields::new(&["5,0,2,0".to_owned()]).unwrap();
    let row = r#""677,227","612,075",D3-1,FAIR OAKS DR,Street Name,SIGN_GUIDE,EXTRA"#;
    let out: Vec<_> = op.process(Record::new("k", row)).into_iter().collect();
    assert_eq!(out, [Record::new("k", r#"SIGN_GUIDE,"677,227",D3-1,"677,227""#)]);
  }

  #[test]
  fn nonzero_range_and_single_column() {
    let mut op = Fields::new(&["1-2".to_owned()]).unwrap();
    let row = r#""677,227","612,075",D3-1,FAIR OAKS DR"#;
    let out: Vec<_> = op.process(Record::new("k", row)).into_iter().collect();
    assert_eq!(out, [Record::new("k", r#""612,075",D3-1"#)]);

    let mut single = Fields::new(&["2".to_owned()]).unwrap();
    let out: Vec<_> = single.process(Record::new("k", row)).into_iter().collect();
    assert_eq!(out, [Record::new("k", "D3-1")]);
  }

  #[test]
  fn missing_fields_become_empty() {
    let mut op = Fields::new(&["0-2".to_owned()]).unwrap();
    let out: Vec<_> = op.process(Record::new("k", "only_one")).into_iter().collect();
    assert_eq!(out, [Record::new("k", "only_one,,")]);

    let mut ooo = Fields::new(&["4,0,3".to_owned()]).unwrap();
    let out: Vec<_> = ooo.process(Record::new("k", "a,b")).into_iter().collect();
    assert_eq!(out, [Record::new("k", ",a,")]);

    let mut missing_single = Fields::new(&["5".to_owned()]).unwrap();
    let out: Vec<_> = missing_single.process(Record::new("k", "a,b")).into_iter().collect();
    assert_eq!(out, [Record::new("k", "")]);
  }

  #[test]
  fn quoted_fields_with_escaped_quotes_preserved() {
    let mut op = Fields::new(&["1,0".to_owned()]).unwrap();
    let row = r#"x,"say ""hi"", ok",y"#;
    let out: Vec<_> = op.process(Record::new("k", row)).into_iter().collect();
    assert_eq!(out, [Record::new("k", r#""say ""hi"", ok",x"#)]);
  }
}
