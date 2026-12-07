//! Tuple ids without allocation. On the wire an id is its numbers as little-endian u64s (see
//! `TupleId` in common.proto); in memory it is [`Tid`], a `Copy` value used as the key of every
//! per-tuple map and set, so inserting and removing never allocates.

use std::{fmt, io::Write as _};

use bytes::{BufMut, Bytes, BytesMut};

/// Source line + up to 3 stages.
pub const MAX_PARTS: usize = 4;

#[derive(Clone, Copy, PartialEq, Eq, Hash, Default)]
pub struct Tid {
  len: u8,
  parts: [u64; MAX_PARTS],
}

impl Tid {
  pub fn from_parts(parts: &[u64]) -> Option<Self> {
    if parts.is_empty() || parts.len() > MAX_PARTS {
      return None;
    }
    let mut tid = Self { len: parts.len() as u8, parts: [0; MAX_PARTS] };
    tid.parts[..parts.len()].copy_from_slice(parts);
    Some(tid)
  }

  /// `None` unless `wire` is 1 to MAX_PARTS little-endian u64s.
  pub fn from_wire(wire: &[u8]) -> Option<Self> {
    if wire.is_empty() || !wire.len().is_multiple_of(8) || wire.len() / 8 > MAX_PARTS {
      return None;
    }
    let mut tid = Self { len: (wire.len() / 8) as u8, parts: [0; MAX_PARTS] };
    for (part, chunk) in tid.parts.iter_mut().zip(wire.as_chunks::<8>().0) {
      *part = u64::from_le_bytes(*chunk);
    }
    Some(tid)
  }

  pub fn parts(&self) -> &[u64] {
    &self.parts[..self.len as usize]
  }

  /// this id with `index` appended (an output's id: its input's id plus its output index)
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

  pub fn put_wire(&self, out: &mut impl BufMut) {
    for &part in self.parts() {
      out.put_u64_le(part);
    }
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
  pub fn write_dotted(&self, out: &mut Vec<u8>) {
    for (i, part) in self.parts().iter().enumerate() {
      if i > 0 {
        out.push(b'.');
      }
      let _ = write!(out, "{part}");
    }
  }

  pub fn from_dotted(text: &[u8]) -> Option<Self> {
    let mut parts = [0u64; MAX_PARTS];
    let mut len = 0;
    for segment in text.split(|&b| b == b'.') {
      if len == MAX_PARTS {
        return None;
      }
      parts[len] = std::str::from_utf8(segment).ok()?.parse().ok()?;
      len += 1;
    }
    Self::from_parts(&parts[..len])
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
