//! Helpers for the direct-reading source drop: early readability validation on `start_job`, and
//! fast zero-copy line iteration over `SourceBatch::raw_lines`.

use tokio::fs::File;
use tonic::Status;

/// Opens `file` to verify it is readable before spawning `drainstorm_source`, so a bad path fails
/// `start_job` synchronously instead of failing in a child process.
pub async fn check_readable(file: &str) -> Result<(), Status> {
  File::open(file)
    .await
    .map_err(|e| Status::failed_precondition(format!("can't open input file {file}: {e}")))?;
  Ok(())
}

struct RawLines<'a> {
  rest: &'a [u8],
}

impl<'a> Iterator for RawLines<'a> {
  type Item = &'a [u8];

  #[inline]
  fn next(&mut self) -> Option<Self::Item> {
    if self.rest.is_empty() {
      return None;
    }
    let line = match memchr::memchr(b'\n', self.rest) {
      Some(i) => {
        let line = &self.rest[..i];
        self.rest = &self.rest[i + 1..];
        line
      }
      None => {
        let line = self.rest;
        self.rest = &[];
        line
      }
    };
    Some(line.strip_suffix(b"\r").unwrap_or(line))
  }
}

/// Iterates `\n`-delimited lines in `raw`, stripping `\n` and any single trailing `\r`.
/// An empty buffer yields 0 lines; a trailing `\n` terminates the last line without adding an
/// extra empty line; a non-empty trailing fragment without `\n` is yielded as the final line.
#[inline]
pub fn iter_raw_lines(raw: &[u8]) -> impl Iterator<Item = &[u8]> {
  RawLines { rest: raw }
}

#[cfg(test)]
mod tests {
  use super::*;

  #[test]
  fn iter_raw_lines_handles_lf_crlf_empty_and_no_trailing_newline() {
    assert_eq!(iter_raw_lines(b"").collect::<Vec<_>>(), Vec::<&[u8]>::new());
    assert_eq!(iter_raw_lines(b"\n").collect::<Vec<_>>(), vec![&b""[..]]);
    assert_eq!(iter_raw_lines(b"\r\n").collect::<Vec<_>>(), vec![&b""[..]]);
    assert_eq!(
      iter_raw_lines(b"\n\n").collect::<Vec<_>>(),
      vec![&b""[..], &b""[..]]
    );
    assert_eq!(
      iter_raw_lines(b"alpha\nbeta\ngamma\n").collect::<Vec<_>>(),
      vec![&b"alpha"[..], &b"beta"[..], &b"gamma"[..]]
    );
    assert_eq!(
      iter_raw_lines(b"alpha\r\nbeta\r\ngamma\r\n").collect::<Vec<_>>(),
      vec![&b"alpha"[..], &b"beta"[..], &b"gamma"[..]]
    );
    assert_eq!(
      iter_raw_lines(b"alpha\nbeta").collect::<Vec<_>>(),
      vec![&b"alpha"[..], &b"beta"[..]]
    );
    assert_eq!(
      iter_raw_lines(b"alpha\r\nbeta\r").collect::<Vec<_>>(),
      vec![&b"alpha"[..], &b"beta"[..]]
    );
    assert_eq!(
      iter_raw_lines(b"a\n\nb\n").collect::<Vec<_>>(),
      vec![&b"a"[..], &b""[..], &b"b"[..]]
    );
    assert_eq!(
      iter_raw_lines(b"mid\rcr\nonly_one\r\r\n").collect::<Vec<_>>(),
      vec![&b"mid\rcr"[..], &b"only_one\r"[..]]
    );
  }
}
