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

/// Byte-slice equivalent of [`raw_fields`], using SIMD `memchr` scanning with no UTF-8 validation.
/// An iterator over subslices of `line`: nothing is allocated.
pub fn raw_fields_bytes(line: &[u8]) -> RawFieldsBytes<'_> {
  RawFieldsBytes { line, start: Some(0) }
}

pub struct RawFieldsBytes<'a> {
  line: &'a [u8],
  /// where the next field starts; None once the last field is returned
  start: Option<usize>,
}

impl<'a> Iterator for RawFieldsBytes<'a> {
  type Item = &'a [u8];

  #[inline]
  fn next(&mut self) -> Option<&'a [u8]> {
    let start = self.start?;
    let line = self.line;
    let mut pos = start;
    let mut quoted = false;
    loop {
      if quoted {
        match memchr::memchr(b'"', &line[pos..]) {
          Some(offset) => {
            pos += offset + 1;
            quoted = false;
          }
          None => {
            self.start = None;
            return Some(&line[start..]);
          }
        }
      } else {
        match memchr::memchr2(b',', b'"', &line[pos..]) {
          Some(offset) => {
            let idx = pos + offset;
            if line[idx] == b',' {
              self.start = Some(idx + 1);
              return Some(&line[start..idx]);
            }
            pos = idx + 1;
            quoted = true;
          }
          None => {
            self.start = None;
            return Some(&line[start..]);
          }
        }
      }
    }
  }
}

/// Byte-slice equivalent of [`unquote`]: strips matching surrounding `"` and collapses `""` to `"`.
/// Borrows `raw` (or its unquoted subslice) whenever no `""` escape is present.
pub fn unquote_bytes(raw: &[u8]) -> Cow<'_, [u8]> {
  let Some(inner) = raw.strip_prefix(b"\"").and_then(|r| r.strip_suffix(b"\"")) else {
    return Cow::Borrowed(raw);
  };
  let mut search = 0;
  let first_escape = loop {
    let Some(offset) = memchr::memchr(b'"', &inner[search..]) else {
      return Cow::Borrowed(inner);
    };
    let idx = search + offset;
    if inner.get(idx + 1) == Some(&b'"') {
      break idx;
    }
    search = idx + 1;
  };

  let mut out = Vec::with_capacity(inner.len());
  out.extend_from_slice(&inner[..first_escape]);
  out.push(b'"');
  let mut pos = first_escape + 2;
  while let Some(offset) = memchr::memchr(b'"', &inner[pos..]) {
    let idx = pos + offset;
    out.extend_from_slice(&inner[pos..idx]);
    out.push(b'"');
    if inner.get(idx + 1) == Some(&b'"') {
      pos = idx + 2;
    } else {
      pos = idx + 1;
    }
  }
  out.extend_from_slice(&inner[pos..]);
  Cow::Owned(out)
}

/// Byte-slice equivalent of [`field`]: field `n`'s value, or empty bytes if missing.
#[inline]
pub fn field_bytes(line: &[u8], n: usize) -> Cow<'_, [u8]> {
  raw_fields_bytes(line).nth(n).map_or(Cow::Borrowed(b""), unquote_bytes)
}

#[inline]
fn needs_quoting(value: &[u8]) -> bool {
  memchr::memchr3(b',', b'"', b'\n', value).is_some() || memchr::memchr(b'\r', value).is_some()
}

fn write_quoted_inner(value: &[u8], out: &mut Vec<u8>) {
  out.reserve(value.len() + 2);
  out.push(b'"');
  let mut pos = 0;
  while let Some(offset) = memchr::memchr(b'"', &value[pos..]) {
    let idx = pos + offset;
    out.extend_from_slice(&value[pos..idx]);
    out.extend_from_slice(b"\"\"");
    pos = idx + 1;
  }
  out.extend_from_slice(&value[pos..]);
  out.push(b'"');
}

/// Byte-slice equivalent of [`quote`]: quoted (with `"` doubled) only if `value` contains
/// `,`, `"`, `\n`, or `\r`.
pub fn quote_bytes(value: &[u8]) -> Cow<'_, [u8]> {
  if !needs_quoting(value) {
    return Cow::Borrowed(value);
  }
  let mut out = Vec::with_capacity(value.len() + 2);
  write_quoted_inner(value, &mut out);
  Cow::Owned(out)
}

/// Writes [`quote_bytes`]`(value)` directly into `out` with no intermediate allocation.
#[inline]
pub fn write_quoted_bytes(value: &[u8], out: &mut Vec<u8>) {
  if !needs_quoting(value) {
    out.extend_from_slice(value);
  } else {
    write_quoted_inner(value, out);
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

  #[test]
  fn bytes_apis_match_str_apis_on_edge_cases() {
    let cases = [
      ROW,
      "",
      ",",
      "a,",
      ",b",
      "a, ,b",
      r#"x,"say ""hi"", ok",y"#,
      r#""""","""""","a""b","""","#,
      r#""single""#,
      "\"",
      r#""unclosed,quote"#,
      "line1\nline2,b",
      "\"line1\r\nline2\",b,",
      "plain",
      " ",
    ];

    for line in cases {
      let str_raw: Vec<&[u8]> = raw_fields(line).map(str::as_bytes).collect();
      let byte_raw: Vec<&[u8]> = raw_fields_bytes(line.as_bytes()).collect();
      assert_eq!(byte_raw, str_raw, "raw_fields mismatch for {line:?}");

      for f in &str_raw {
        let s = std::str::from_utf8(f).unwrap();
        let u_str = unquote(s);
        let u_bytes = unquote_bytes(f);
        assert_eq!(u_bytes.as_ref(), u_str.as_bytes(), "unquote mismatch for {s:?}");
        assert_eq!(
          matches!(u_bytes, Cow::Borrowed(_)),
          matches!(u_str, Cow::Borrowed(_)),
          "unquote borrow/owned mismatch for {s:?}"
        );
      }

      for col in 0..=str_raw.len() + 2 {
        assert_eq!(
          field_bytes(line.as_bytes(), col).as_ref(),
          field(line, col).as_bytes(),
          "field mismatch for {line:?} col {col}"
        );
      }
    }
  }

  #[test]
  fn quote_bytes_and_write_quoted_bytes_match_quote() {
    let values = [
      "plain",
      "",
      " ",
      "a,b",
      r#"say "hi""#,
      r#""""#,
      "has\nnewline",
      "has\rcarriage",
      "has\r\ncrlf",
      r#"mix, "quotes" and\nnewline"#,
    ];

    for v in values {
      let expected = quote(v);
      let got = quote_bytes(v.as_bytes());
      assert_eq!(got.as_ref(), expected.as_bytes(), "quote_bytes mismatch for {v:?}");
      assert_eq!(
        matches!(got, Cow::Borrowed(_)),
        matches!(expected, Cow::Borrowed(_)),
        "quote_bytes borrow/owned mismatch for {v:?}"
      );

      let mut buf = b"prefix:".to_vec();
      write_quoted_bytes(v.as_bytes(), &mut buf);
      assert_eq!(&buf[b"prefix:".len()..], expected.as_bytes(), "write_quoted_bytes mismatch for {v:?}");
      assert_eq!(field_bytes(got.as_ref(), 0).as_ref(), v.as_bytes());
    }
  }

  #[test]
  fn raw_bytes_handles_non_utf8() {
    let line = b"\"a,\xff,b\",\xfe\xfd,";
    let fields: Vec<&[u8]> = raw_fields_bytes(line).collect();
    assert_eq!(fields, vec![&b"\"a,\xff,b\""[..], &b"\xfe\xfd"[..], &b""[..]]);
    assert_eq!(field_bytes(line, 0).as_ref(), b"a,\xff,b");
    assert_eq!(field_bytes(line, 1).as_ref(), b"\xfe\xfd");
    assert_eq!(field_bytes(line, 2).as_ref(), b"");
    assert_eq!(field_bytes(line, 3).as_ref(), b"");
  }
}
