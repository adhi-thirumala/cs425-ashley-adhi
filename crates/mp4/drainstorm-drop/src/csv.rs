//! CSV field splitting with RFC 4180 quoting: a comma inside double quotes doesn't split, and `""`
//! inside a quoted field is a literal quote. The demo datasets quote fields like `"677,227"`, so a
//! plain `split(',')` puts every later column off by one or more.

use std::borrow::Cow;

/// The raw text of each field, quotes included, so joining them with `,` gives valid CSV back.
/// An iterator over slices of `line`: nothing is allocated.
pub fn raw_fields(line: &str) -> RawFields<'_> {
  RawFields { line, start: Some(0) }
}

pub struct RawFields<'a> {
  line: &'a str,
  /// where the next field starts; None once the last field is returned
  start: Option<usize>,
}

impl<'a> Iterator for RawFields<'a> {
  type Item = &'a str;

  fn next(&mut self) -> Option<&'a str> {
    let start = self.start?;
    let mut quoted = false;
    for (i, b) in self.line.bytes().enumerate().skip(start) {
      match b {
        b'"' => quoted = !quoted,
        b',' if !quoted => {
          self.start = Some(i + 1);
          return Some(&self.line[start..i]);
        }
        _ => {}
      }
    }
    self.start = None;
    Some(&self.line[start..])
  }
}

/// A raw field's value: surrounding quotes stripped and `""` unescaped. Whitespace is kept, so
/// `" "` and `""` stay distinct values.
pub fn unquote(raw: &str) -> Cow<'_, str> {
  match raw.strip_prefix('"').and_then(|r| r.strip_suffix('"')) {
    Some(inner) if inner.contains("\"\"") => Cow::Owned(inner.replace("\"\"", "\"")),
    Some(inner) => Cow::Borrowed(inner),
    None => Cow::Borrowed(raw),
  }
}

/// Field `n`'s value; a missing field is the empty string.
pub fn field(line: &str, n: usize) -> Cow<'_, str> {
  raw_fields(line).nth(n).map_or(Cow::Borrowed(""), unquote)
}

/// `value` as one CSV field: quoted (with `"` doubled) only if it holds a comma, quote, or newline.
pub fn quote(value: &str) -> Cow<'_, str> {
  if value.contains([',', '"', '\n', '\r']) {
    Cow::Owned(format!("\"{}\"", value.replace('"', "\"\"")))
  } else {
    Cow::Borrowed(value)
  }
}

#[cfg(test)]
mod tests {
  use super::*;

  const ROW: &str = r#""677,227","612,075",D3-1,FAIR OAKS DR,Street Name,,SIGN_GUIDE"#;

  #[test]
  fn quoted_commas_do_not_split() {
    assert_eq!(field(ROW, 0), "677,227");
    assert_eq!(field(ROW, 1), "612,075");
    assert_eq!(field(ROW, 2), "D3-1");
    assert_eq!(field(ROW, 6), "SIGN_GUIDE");
  }

  #[test]
  fn empty_space_and_missing_fields() {
    assert_eq!(field(ROW, 5), "");
    assert_eq!(field("a, ,b", 1), " ");
    assert_eq!(field(ROW, 99), "");
    assert_eq!(field("", 0), "");
  }

  #[test]
  fn escaped_quotes() {
    assert_eq!(field(r#"x,"say ""hi"", ok",y"#, 1), r#"say "hi", ok"#);
    assert_eq!(field(r#"x,"say ""hi"", ok",y"#, 2), "y");
  }

  #[test]
  fn raw_fields_rejoin_to_the_original() {
    let fields: Vec<_> = raw_fields(ROW).collect();
    assert_eq!(fields[..3].join(","), r#""677,227","612,075",D3-1"#);
    assert_eq!(fields.join(","), ROW);
  }

  #[test]
  fn quote_round_trips() {
    for v in ["plain", "", " ", "a,b", r#"say "hi""#] {
      assert_eq!(field(&quote(v), 0), v);
    }
  }
}
