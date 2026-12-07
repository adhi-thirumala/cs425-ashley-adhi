//! Tuple ids without allocation. On the wire an id is its numbers as little-endian u64s (see
//! `TupleId` in common.proto); in memory it is [`Tid`], a `Copy` value used as the key of every
//! per-tuple map and set, so inserting and removing never allocates.

use std::{cmp::Ordering, fmt};

use bytes::{BufMut, Bytes, BytesMut};

/// Source line + up to 3 stages.
pub const MAX_PARTS: usize = 4;

#[derive(Clone, Copy, PartialEq, Eq, Hash, Default)]
pub struct Tid {
  len: u8,
  parts: [u64; MAX_PARTS],
}

impl Ord for Tid {
  #[inline]
  fn cmp(&self, other: &Self) -> Ordering {
    self.parts().cmp(other.parts())
  }
}

impl PartialOrd for Tid {
  #[inline]
  fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
    Some(self.cmp(other))
  }
}

impl Tid {
  /// Fast constructor for a 1-part `[line]` id.
  #[inline]
  pub const fn line_only(line: u64) -> Self {
    Self {
      len: 1,
      parts: [line, 0, 0, 0],
    }
  }

  /// Returns `Some(line)` if this is a 1-part `[line]` id, otherwise `None`.
  #[inline]
  pub const fn is_single_line(&self) -> Option<u64> {
    if self.len == 1 {
      Some(self.parts[0])
    } else {
      None
    }
  }

  #[inline]
  pub fn from_parts(parts: &[u64]) -> Option<Self> {
    if parts.is_empty() || parts.len() > MAX_PARTS {
      return None;
    }
    let mut tid = Self {
      len: parts.len() as u8,
      parts: [0; MAX_PARTS],
    };
    tid.parts[..parts.len()].copy_from_slice(parts);
    Some(tid)
  }

  /// `None` unless `wire` is 1 to MAX_PARTS little-endian u64s.
  #[inline]
  pub fn from_wire(wire: &[u8]) -> Option<Self> {
    if wire.is_empty() || !wire.len().is_multiple_of(8) || wire.len() / 8 > MAX_PARTS {
      return None;
    }
    let mut tid = Self {
      len: (wire.len() / 8) as u8,
      parts: [0; MAX_PARTS],
    };
    for (part, chunk) in tid.parts.iter_mut().zip(wire.as_chunks::<8>().0) {
      *part = u64::from_le_bytes(*chunk);
    }
    Some(tid)
  }

  #[inline]
  pub fn parts(&self) -> &[u64] {
    &self.parts[..self.len as usize]
  }

  /// this id with `index` appended (an output's id: its input's id plus its output index)
  #[inline]
  pub fn child(&self, index: u64) -> Option<Self> {
    let len = self.len as usize;
    if len == MAX_PARTS {
      return None;
    }
    let mut tid = *self;
    tid.parts[len] = index;
    tid.len += 1;
    Some(tid)
  }

  #[inline]
  pub fn put_wire(&self, out: &mut impl BufMut) {
    for &part in self.parts() {
      out.put_u64_le(part);
    }
  }

  /// Stack-only wire encoding without allocation. Returns `(buf, byte_len)`.
  #[inline]
  pub fn to_wire_inline(&self) -> ([u8; 32], usize) {
    let mut buf = [0u8; 32];
    let n = self.len as usize;
    for i in 0..n {
      buf[i * 8..(i + 1) * 8].copy_from_slice(&self.parts[i].to_le_bytes());
    }
    (buf, n * 8)
  }

  /// the wire form, split off `buf` (so many ids share one allocation of `buf`)
  pub fn split_wire(&self, buf: &mut BytesMut) -> Bytes {
    self.put_wire(buf);
    buf.split().freeze()
  }

  pub fn to_wire(&self) -> Bytes {
    let mut buf = BytesMut::with_capacity(self.len as usize * 8);
    self.split_wire(&mut buf)
  }

  /// appends the dotted text form (`17.0.2`, as in the durable log) without allocating
  #[inline]
  pub fn write_dotted(&self, out: &mut Vec<u8>) {
    let mut ibuf = itoa::Buffer::new();
    for (i, &part) in self.parts().iter().enumerate() {
      if i > 0 {
        out.push(b'.');
      }
      out.extend_from_slice(ibuf.format(part).as_bytes());
    }
  }

  /// appends the bracketed form (`[17, 0, 2]`, identical to `Debug`) without allocating
  #[inline]
  pub fn write_bracketed(&self, out: &mut Vec<u8>) {
    let mut ibuf = itoa::Buffer::new();
    out.push(b'[');
    for (i, &part) in self.parts().iter().enumerate() {
      if i > 0 {
        out.extend_from_slice(b", ");
      }
      out.extend_from_slice(ibuf.format(part).as_bytes());
    }
    out.push(b']');
  }

  #[inline]
  pub fn from_dotted(text: &[u8]) -> Option<Self> {
    if text.is_empty() {
      return None;
    }
    let mut parts = [0u64; MAX_PARTS];
    let mut len = 0usize;
    let mut val = 0u64;
    let mut has_digit = false;
    for &b in text {
      if b == b'.' {
        if !has_digit || len >= MAX_PARTS {
          return None;
        }
        parts[len] = val;
        len += 1;
        val = 0;
        has_digit = false;
      } else if b.is_ascii_digit() {
        val = val.checked_mul(10)?.checked_add((b - b'0') as u64)?;
        has_digit = true;
      } else {
        return None;
      }
    }
    if !has_digit || len >= MAX_PARTS {
      return None;
    }
    parts[len] = val;
    len += 1;
    Some(Self {
      len: len as u8,
      parts,
    })
  }
}

/// `[17, 0, 2]`, as audit trails print ids
impl fmt::Debug for Tid {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_list().entries(self.parts()).finish()
  }
}

#[cfg(test)]
mod tests {
  use super::*;

  #[test]
  fn wire_round_trip() {
    let tid = Tid::from_parts(&[42, 1, 0]).unwrap();
    assert_eq!(tid.to_wire().len(), 24);
    assert_eq!(Tid::from_wire(&tid.to_wire()), Some(tid));
    assert_eq!(format!("{tid:?}"), "[42, 1, 0]");

    let (inline, n) = tid.to_wire_inline();
    assert_eq!(n, 24);
    assert_eq!(&inline[..n], &tid.to_wire()[..]);
    assert_eq!(Tid::from_wire(&inline[..n]), Some(tid));
  }

  #[test]
  fn rejects_bad_ids() {
    assert_eq!(Tid::from_wire(&[]), None);
    assert_eq!(Tid::from_wire(&[0; 7]), None);
    assert_eq!(Tid::from_wire(&[0; 40]), None);
    assert_eq!(Tid::from_parts(&[1, 2, 3, 4]).unwrap().child(0), None);
  }

  #[test]
  fn dotted_round_trip() {
    let tid = Tid::from_parts(&[17, 0, 2]).unwrap();
    let mut text = Vec::new();
    tid.write_dotted(&mut text);
    assert_eq!(text, b"17.0.2");
    assert_eq!(Tid::from_dotted(&text), Some(tid));
    assert_eq!(Tid::from_dotted(b"1.x"), None);
    assert_eq!(Tid::from_dotted(b""), None);
    assert_eq!(Tid::from_dotted(b"."), None);
    assert_eq!(Tid::from_dotted(b"1."), None);
    assert_eq!(Tid::from_dotted(b".1"), None);
    assert_eq!(Tid::from_dotted(b"1..2"), None);
    assert_eq!(Tid::from_dotted(b"1.2.3.4"), Tid::from_parts(&[1, 2, 3, 4]));
    assert_eq!(Tid::from_dotted(b"1.2.3.4.5"), None);
    assert_eq!(
      Tid::from_dotted(b"18446744073709551615"),
      Some(Tid::line_only(u64::MAX))
    );
    assert_eq!(Tid::from_dotted(b"18446744073709551616"), None);
  }

  #[test]
  fn bracketed_matches_debug() {
    for tid in [
      Tid::default(),
      Tid::line_only(0),
      Tid::line_only(u64::MAX),
      Tid::from_parts(&[17, 0, 2]).unwrap(),
      Tid::from_parts(&[1, 2, 3, 4]).unwrap(),
    ] {
      let mut out = Vec::new();
      tid.write_bracketed(&mut out);
      assert_eq!(std::str::from_utf8(&out).unwrap(), format!("{tid:?}"));
    }
  }

  #[test]
  fn line_only_and_is_single_line() {
    let t = Tid::line_only(12345);
    assert_eq!(t, Tid::from_parts(&[12345]).unwrap());
    assert_eq!(t.is_single_line(), Some(12345));
    assert_eq!(t.child(0).unwrap().is_single_line(), None);
    assert_eq!(Tid::default().is_single_line(), None);
  }

  #[test]
  fn lexicographic_ord() {
    // [1, 0] < [2] lexicographically (NOT ordered by length first!)
    let a = Tid::from_parts(&[1, 0]).unwrap();
    let b = Tid::from_parts(&[2]).unwrap();
    assert!(a < b);
    assert!(Tid::from_parts(&[1]).unwrap() < a);
    assert!(Tid::from_parts(&[1, 0, 0]).unwrap() < Tid::from_parts(&[1, 1]).unwrap());
    assert_eq!(a.cmp(&a), Ordering::Equal);
  }

  #[test]
  fn split_ids_share_a_buffer() {
    let mut buf = BytesMut::with_capacity(64);
    let a = Tid::from_parts(&[1]).unwrap().split_wire(&mut buf);
    let b = Tid::from_parts(&[2, 3]).unwrap().split_wire(&mut buf);
    assert_eq!(Tid::from_wire(&a), Tid::from_parts(&[1]));
    assert_eq!(Tid::from_wire(&b), Tid::from_parts(&[2, 3]));
  }
}
