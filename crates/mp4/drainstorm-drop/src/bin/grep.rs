//! Stateless filter: keeps lines containing the pattern given as the only op arg.

use drainstorm_drop::{Operator, Record};
use memchr::memmem::Finder;

struct Grep {
  finder: Finder<'static>,
}

impl Operator for Grep {
  fn new(args: &[String]) -> anyhow::Result<Self> {
    let [pattern] = args else { anyhow::bail!("usage: grep <pattern>") };
    Ok(Self { finder: Finder::new(pattern.as_bytes()).into_owned() })
  }

  fn process(&mut self, input: Record) -> impl IntoIterator<Item = Record> {
    self.finder.find(&input.value).is_some().then_some(input)
  }
}

fn main() -> anyhow::Result<()> {
  drainstorm_drop::run::<Grep>()
}

#[cfg(test)]
mod tests {
  use super::*;

  #[test]
  fn matches_and_filters() {
    let mut op = Grep::new(&["SIGN".to_owned()]).unwrap();
    let hit = Record::new("k1", "D3-1,FAIR OAKS DR,SIGN_GUIDE");
    let miss = Record::new("k2", "D3-1,FAIR OAKS DR,STREET");
    assert_eq!(op.process(hit.clone()).into_iter().collect::<Vec<_>>(), vec![hit]);
    assert!(op.process(miss).into_iter().collect::<Vec<_>>().is_empty());
  }

  #[test]
  fn empty_pattern_matches_everything() {
    let mut op = Grep::new(&[String::new()]).unwrap();
    let empty = Record::new("k1", "");
    let text = Record::new("k2", "hello");
    assert_eq!(op.process(empty.clone()).into_iter().collect::<Vec<_>>(), vec![empty]);
    assert_eq!(op.process(text.clone()).into_iter().collect::<Vec<_>>(), vec![text]);
  }

  #[test]
  fn handles_non_utf8_bytes() {
    let mut op = Grep::new(&["needle".to_owned()]).unwrap();
    let hit = Record::new("k1", &b"\xff\xfeneedle\x80"[..]);
    let miss = Record::new("k2", &b"\xff\xfehaystack\x80"[..]);
    assert_eq!(op.process(hit.clone()).into_iter().collect::<Vec<_>>(), vec![hit]);
    assert!(op.process(miss).into_iter().collect::<Vec<_>>().is_empty());
  }

  #[test]
  fn rejects_wrong_arity() {
    assert!(Grep::new(&[]).is_err());
    assert!(Grep::new(&["a".to_owned(), "b".to_owned()]).is_err());
  }
}
