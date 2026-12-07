//! Zero-copy packed binary batch formats for gRPC `bytes` payloads.
//!
//! `PackedBatch` wire format:
//! - `[u32 count_le]`
//! - followed by `count` records, each:
//!   `[u8 id_len][u32 key_len_le][u32 val_len_le][id_wire][key][value]`
//!
//! `PackedTids` wire format:
//! - `[u32 count_le]`
//! - followed by `count` records, each:
//!   `[u8 id_len][id_wire]`

use bytes::{BufMut, Bytes, BytesMut};

use crate::tid::Tid;

const HEADER_LEN: usize = 4;
const RECORD_HEADER_LEN: usize = 1 + 4 + 4;

/// Builder for a `PackedBatch` binary buffer.
#[derive(Debug)]
pub struct PackedBatchBuilder {
  buf: BytesMut,
  count: u32,
}

impl Default for PackedBatchBuilder {
  fn default() -> Self {
    Self::new()
  }
}

impl PackedBatchBuilder {
  pub fn new() -> Self {
    Self::with_capacity(HEADER_LEN)
  }

  pub fn with_capacity(bytes: usize) -> Self {
    let mut buf = BytesMut::with_capacity(bytes.max(HEADER_LEN));
    buf.put_u32_le(0);
    Self { buf, count: 0 }
  }

  #[inline]
  pub fn push(&mut self, id_wire: &[u8], key: &[u8], value: &[u8]) {
    let id_len = u8::try_from(id_wire.len()).expect("id_wire length exceeds u8::MAX");
    let key_len = u32::try_from(key.len()).expect("key length exceeds u32::MAX");
    let val_len = u32::try_from(value.len()).expect("value length exceeds u32::MAX");
    self.count = self.count.checked_add(1).expect("PackedBatch count overflow");

    self
      .buf
      .reserve(RECORD_HEADER_LEN + id_wire.len() + key.len() + value.len());
    self.buf.put_u8(id_len);
    self.buf.put_u32_le(key_len);
    self.buf.put_u32_le(val_len);
    self.buf.extend_from_slice(id_wire);
    self.buf.extend_from_slice(key);
    self.buf.extend_from_slice(value);
  }

  #[inline]
  pub fn push_tid(&mut self, tid: &Tid, key: &[u8], value: &[u8]) {
    let (wire, len) = tid.to_wire_inline();
    self.push(&wire[..len], key, value);
  }

  /// Fast path for 1-part source tuple ids (`[line_num]`): skips stack buffer zeroing.
  #[inline]
  pub fn push_line_only(&mut self, line_num: u64, key: &[u8], value: &[u8]) {
    let key_len = u32::try_from(key.len()).expect("key length exceeds u32::MAX");
    let val_len = u32::try_from(value.len()).expect("value length exceeds u32::MAX");
    self.count = self.count.checked_add(1).expect("PackedBatch count overflow");

    self.buf.reserve(RECORD_HEADER_LEN + 8 + key.len() + value.len());
    self.buf.put_u8(8);
    self.buf.put_u32_le(key_len);
    self.buf.put_u32_le(val_len);
    self.buf.put_u64_le(line_num);
    self.buf.extend_from_slice(key);
    self.buf.extend_from_slice(value);
  }

  #[inline]
  pub fn len(&self) -> u32 {
    self.count
  }

  #[inline]
  pub fn is_empty(&self) -> bool {
    self.count == 0
  }

  #[inline]
  pub fn byte_len(&self) -> usize {
    self.buf.len()
  }

  #[inline]
  pub fn clear(&mut self) {
    self.buf.clear();
    self.buf.put_u32_le(0);
    self.count = 0;
  }

  #[inline]
  pub fn finish(mut self) -> Bytes {
    self.buf[..HEADER_LEN].copy_from_slice(&self.count.to_le_bytes());
    self.buf.freeze()
  }

  #[inline]
  pub fn take_finish(&mut self) -> Bytes {
    self.buf[..HEADER_LEN].copy_from_slice(&self.count.to_le_bytes());
    let finished = self.buf.split().freeze();
    self.buf.put_u32_le(0);
    self.count = 0;
    finished
  }
}

/// Zero-copy view of a single tuple inside a [`PackedBatchRef`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PackedTuple<'a> {
  pub id_wire: &'a [u8],
  pub key: &'a [u8],
  pub value: &'a [u8],
}

impl<'a> PackedTuple<'a> {
  #[inline]
  pub fn tid(&self) -> Option<Tid> {
    Tid::from_wire(self.id_wire)
  }
}

/// Zero-copy reader for a `PackedBatch` byte slice.
#[derive(Clone, Copy, Debug)]
pub struct PackedBatchRef<'a> {
  count: u32,
  body: &'a [u8],
}

impl<'a> PackedBatchRef<'a> {
  #[inline]
  pub fn parse(bytes: &'a [u8]) -> Option<Self> {
    if bytes.is_empty() {
      return Some(Self { count: 0, body: &[] });
    }
    if bytes.len() < HEADER_LEN {
      return None;
    }
    let count = u32::from_le_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]);
    Some(Self {
      count,
      body: &bytes[HEADER_LEN..],
    })
  }

  #[inline]
  pub fn len(&self) -> u32 {
    self.count
  }

  #[inline]
  pub fn is_empty(&self) -> bool {
    self.count == 0
  }

  #[inline]
  pub fn iter(&self) -> PackedBatchIter<'a> {
    PackedBatchIter {
      remaining: self.count,
      rest: self.body,
    }
  }

  /// Checks that all `count` records fit in `body` and consume it with zero trailing bytes.
  pub fn validate(&self) -> bool {
    let mut rest = self.body;
    for _ in 0..self.count {
      if rest.len() < RECORD_HEADER_LEN {
        return false;
      }
      let id_len = rest[0] as usize;
      let key_len = u32::from_le_bytes([rest[1], rest[2], rest[3], rest[4]]) as usize;
      let val_len = u32::from_le_bytes([rest[5], rest[6], rest[7], rest[8]]) as usize;
      let Some(end) = RECORD_HEADER_LEN
        .checked_add(id_len)
        .and_then(|n| n.checked_add(key_len))
        .and_then(|n| n.checked_add(val_len))
      else {
        return false;
      };
      if end > rest.len() {
        return false;
      }
      rest = &rest[end..];
    }
    rest.is_empty()
  }
}

/// Iterator over [`PackedTuple`] records in a [`PackedBatchRef`].
#[derive(Clone, Debug)]
pub struct PackedBatchIter<'a> {
  remaining: u32,
  rest: &'a [u8],
}

impl<'a> Iterator for PackedBatchIter<'a> {
  type Item = PackedTuple<'a>;

  #[inline]
  fn next(&mut self) -> Option<Self::Item> {
    if self.remaining == 0 {
      return None;
    }
    if self.rest.len() < RECORD_HEADER_LEN {
      self.remaining = 0;
      return None;
    }
    let id_len = self.rest[0] as usize;
    let key_len = u32::from_le_bytes([self.rest[1], self.rest[2], self.rest[3], self.rest[4]]) as usize;
    let val_len = u32::from_le_bytes([self.rest[5], self.rest[6], self.rest[7], self.rest[8]]) as usize;
    let id_start = RECORD_HEADER_LEN;
    let Some(id_end) = id_start.checked_add(id_len) else {
      self.remaining = 0;
      return None;
    };
    let Some(key_end) = id_end.checked_add(key_len) else {
      self.remaining = 0;
      return None;
    };
    let Some(val_end) = key_end.checked_add(val_len) else {
      self.remaining = 0;
      return None;
    };
    if val_end > self.rest.len() {
      self.remaining = 0;
      return None;
    }
    let tuple = PackedTuple {
      id_wire: &self.rest[id_start..id_end],
      key: &self.rest[id_end..key_end],
      value: &self.rest[key_end..val_end],
    };
    self.rest = &self.rest[val_end..];
    self.remaining -= 1;
    Some(tuple)
  }

  #[inline]
  fn size_hint(&self) -> (usize, Option<usize>) {
    (0, Some(self.remaining as usize))
  }
}

impl<'a> IntoIterator for PackedBatchRef<'a> {
  type Item = PackedTuple<'a>;
  type IntoIter = PackedBatchIter<'a>;

  #[inline]
  fn into_iter(self) -> Self::IntoIter {
    self.iter()
  }
}

impl<'a> IntoIterator for &PackedBatchRef<'a> {
  type Item = PackedTuple<'a>;
  type IntoIter = PackedBatchIter<'a>;

  #[inline]
  fn into_iter(self) -> Self::IntoIter {
    self.iter()
  }
}

/// Builder for a `PackedTids` binary buffer: `[u32 count_le]` + `[u8 id_len][id_wire]` per entry.
#[derive(Debug)]
pub struct PackedTidsBuilder {
  buf: BytesMut,
  count: u32,
}

impl Default for PackedTidsBuilder {
  fn default() -> Self {
    Self::new()
  }
}

impl PackedTidsBuilder {
  pub fn new() -> Self {
    Self::with_capacity(HEADER_LEN)
  }

  pub fn with_capacity(bytes: usize) -> Self {
    let mut buf = BytesMut::with_capacity(bytes.max(HEADER_LEN));
    buf.put_u32_le(0);
    Self { buf, count: 0 }
  }

  #[inline]
  pub fn push(&mut self, id_wire: &[u8]) {
    let id_len = u8::try_from(id_wire.len()).expect("id_wire length exceeds u8::MAX");
    self.count = self.count.checked_add(1).expect("PackedTids count overflow");
    self.buf.reserve(1 + id_wire.len());
    self.buf.put_u8(id_len);
    self.buf.extend_from_slice(id_wire);
  }

  #[inline]
  pub fn push_tid(&mut self, tid: &Tid) {
    let (wire, len) = tid.to_wire_inline();
    self.push(&wire[..len]);
  }

  #[inline]
  pub fn len(&self) -> u32 {
    self.count
  }

  #[inline]
  pub fn is_empty(&self) -> bool {
    self.count == 0
  }

  #[inline]
  pub fn byte_len(&self) -> usize {
    self.buf.len()
  }

  #[inline]
  pub fn clear(&mut self) {
    self.buf.clear();
    self.buf.put_u32_le(0);
    self.count = 0;
  }

  #[inline]
  pub fn finish(mut self) -> Bytes {
    self.buf[..HEADER_LEN].copy_from_slice(&self.count.to_le_bytes());
    self.buf.freeze()
  }

  #[inline]
  pub fn take_finish(&mut self) -> Bytes {
    self.buf[..HEADER_LEN].copy_from_slice(&self.count.to_le_bytes());
    let finished = self.buf.split().freeze();
    self.buf.put_u32_le(0);
    self.count = 0;
    finished
  }
}

/// Zero-copy reader for a `PackedTids` byte slice.
#[derive(Clone, Copy, Debug)]
pub struct PackedTidsRef<'a> {
  count: u32,
  body: &'a [u8],
}

impl<'a> PackedTidsRef<'a> {
  #[inline]
  pub fn parse(bytes: &'a [u8]) -> Option<Self> {
    if bytes.is_empty() {
      return Some(Self { count: 0, body: &[] });
    }
    if bytes.len() < HEADER_LEN {
      return None;
    }
    let count = u32::from_le_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]);
    Some(Self {
      count,
      body: &bytes[HEADER_LEN..],
    })
  }

  #[inline]
  pub fn len(&self) -> u32 {
    self.count
  }

  #[inline]
  pub fn is_empty(&self) -> bool {
    self.count == 0
  }

  #[inline]
  pub fn iter(&self) -> PackedTidsIter<'a> {
    PackedTidsIter {
      remaining: self.count,
      rest: self.body,
    }
  }

  /// Checks that all `count` id records fit in `body` and consume it with zero trailing bytes.
  pub fn validate(&self) -> bool {
    let mut rest = self.body;
    for _ in 0..self.count {
      if rest.is_empty() {
        return false;
      }
      let id_len = rest[0] as usize;
      let Some(end) = 1usize.checked_add(id_len) else {
        return false;
      };
      if end > rest.len() {
        return false;
      }
      rest = &rest[end..];
    }
    rest.is_empty()
  }
}

/// Iterator over wire tuple id slices in a [`PackedTidsRef`].
#[derive(Clone, Debug)]
pub struct PackedTidsIter<'a> {
  remaining: u32,
  rest: &'a [u8],
}

impl<'a> Iterator for PackedTidsIter<'a> {
  type Item = &'a [u8];

  #[inline]
  fn next(&mut self) -> Option<Self::Item> {
    if self.remaining == 0 {
      return None;
    }
    if self.rest.is_empty() {
      self.remaining = 0;
      return None;
    }
    let id_len = self.rest[0] as usize;
    let Some(end) = 1usize.checked_add(id_len) else {
      self.remaining = 0;
      return None;
    };
    if end > self.rest.len() {
      self.remaining = 0;
      return None;
    }
    let id_wire = &self.rest[1..end];
    self.rest = &self.rest[end..];
    self.remaining -= 1;
    Some(id_wire)
  }

  #[inline]
  fn size_hint(&self) -> (usize, Option<usize>) {
    (0, Some(self.remaining as usize))
  }
}

impl<'a> IntoIterator for PackedTidsRef<'a> {
  type Item = &'a [u8];
  type IntoIter = PackedTidsIter<'a>;

  #[inline]
  fn into_iter(self) -> Self::IntoIter {
    self.iter()
  }
}

impl<'a> IntoIterator for &PackedTidsRef<'a> {
  type Item = &'a [u8];
  type IntoIter = PackedTidsIter<'a>;

  #[inline]
  fn into_iter(self) -> Self::IntoIter {
    self.iter()
  }
}

/// Decode a packed array of little-endian `u32` counts. Returns `None` if `bytes.len()` is not a
/// multiple of 4.
#[inline]
pub fn counts_from_le(bytes: &[u8]) -> Option<impl ExactSizeIterator<Item = u32> + '_> {
  if !bytes.len().is_multiple_of(4) {
    return None;
  }
  Some(
    bytes
      .chunks_exact(4)
      .map(|c| u32::from_le_bytes([c[0], c[1], c[2], c[3]])),
  )
}

/// Append a single little-endian `u32` count to `buf`.
#[inline]
pub fn push_count_le(buf: &mut BytesMut, count: u32) {
  buf.put_u32_le(count);
}

#[cfg(test)]
mod tests {
  use super::*;

  #[test]
  fn packed_batch_round_trip_and_reuse() {
    let mut b = PackedBatchBuilder::with_capacity(256);
    assert!(b.is_empty());
    assert_eq!(b.len(), 0);
    assert_eq!(b.byte_len(), 4);

    let t1 = Tid::line_only(7);
    let t2 = Tid::from_parts(&[7, 0, 2]).unwrap();
    b.push_tid(&t1, b"k1", b"val1");
    b.push_tid(&t2, b"", b"longer value");
    assert_eq!(b.len(), 2);
    assert!(!b.is_empty());

    let raw = b.take_finish();
    assert!(b.is_empty());
    assert_eq!(b.byte_len(), 4);

    let parsed = PackedBatchRef::parse(&raw).unwrap();
    assert_eq!(parsed.len(), 2);
    assert!(!parsed.is_empty());
    assert!(parsed.validate());

    let items: Vec<_> = parsed.iter().collect();
    assert_eq!(items.len(), 2);
    assert_eq!(items[0].tid(), Some(t1));
    assert_eq!(items[0].key, b"k1");
    assert_eq!(items[0].value, b"val1");
    assert_eq!(items[1].tid(), Some(t2));
    assert_eq!(items[1].key, b"");
    assert_eq!(items[1].value, b"longer value");

    // Reuse builder after take_finish and clear
    b.push(&[1, 2, 3], b"a", b"b");
    b.clear();
    assert!(b.is_empty());
    b.push_tid(&t1, b"again", b"ok");
    let raw2 = b.finish();
    let parsed2 = PackedBatchRef::parse(&raw2).unwrap();
    assert!(parsed2.validate());
    assert_eq!(parsed2.len(), 1);
    let only = parsed2.iter().next().unwrap();
    assert_eq!(only.tid(), Some(t1));
    assert_eq!(only.key, b"again");
    assert_eq!(only.value, b"ok");
  }

  #[test]
  fn packed_batch_empty_and_malformed() {
    let empty = PackedBatchRef::parse(&[]).unwrap();
    assert!(empty.is_empty());
    assert!(empty.validate());
    assert_eq!(empty.iter().count(), 0);

    assert!(PackedBatchRef::parse(&[0, 1, 2]).is_none());

    // Trailing garbage fails validate()
    let mut b = PackedBatchBuilder::new();
    b.push_tid(&Tid::line_only(1), b"k", b"v");
    let mut bytes = b.finish().to_vec();
    bytes.push(0xff);
    let with_trailing = PackedBatchRef::parse(&bytes).unwrap();
    assert!(!with_trailing.validate());
    assert_eq!(with_trailing.iter().count(), 1);

    // Truncated record stops iterator gracefully and fails validate()
    let truncated = &bytes[..bytes.len() - 2];
    let trunc_ref = PackedBatchRef::parse(truncated).unwrap();
    assert!(!trunc_ref.validate());
    assert_eq!(trunc_ref.iter().count(), 0);

    // Crafted huge length overflows safely
    let mut bad = Vec::new();
    bad.extend_from_slice(&1u32.to_le_bytes());
    bad.push(8);
    bad.extend_from_slice(&u32::MAX.to_le_bytes());
    bad.extend_from_slice(&u32::MAX.to_le_bytes());
    let bad_ref = PackedBatchRef::parse(&bad).unwrap();
    assert!(!bad_ref.validate());
    assert_eq!(bad_ref.iter().count(), 0);
  }

  #[test]
  fn packed_tids_round_trip_and_malformed() {
    let mut b = PackedTidsBuilder::with_capacity(64);
    let t1 = Tid::line_only(1);
    let t2 = Tid::from_parts(&[99, 3]).unwrap();
    b.push_tid(&t1);
    b.push_tid(&t2);
    assert_eq!(b.len(), 2);

    let raw = b.take_finish();
    assert!(b.is_empty());
    let parsed = PackedTidsRef::parse(&raw).unwrap();
    assert!(parsed.validate());
    assert_eq!(parsed.len(), 2);
    let tids: Vec<_> = parsed.iter().map(|w| Tid::from_wire(w).unwrap()).collect();
    assert_eq!(tids, vec![t1, t2]);

    // Empty slice
    let empty = PackedTidsRef::parse(&[]).unwrap();
    assert!(empty.is_empty());
    assert!(empty.validate());

    // Short header
    assert!(PackedTidsRef::parse(&[1, 2]).is_none());

    // Truncated body
    let trunc = PackedTidsRef::parse(&raw[..raw.len() - 1]).unwrap();
    assert!(!trunc.validate());
    assert_eq!(trunc.iter().count(), 1);

    // Trailing bytes
    let mut extra = raw.to_vec();
    extra.push(0);
    let extra_ref = PackedTidsRef::parse(&extra).unwrap();
    assert!(!extra_ref.validate());
  }

  #[test]
  fn counts_le_round_trip() {
    let mut buf = BytesMut::new();
    for c in [0u32, 1, 42, u32::MAX] {
      push_count_le(&mut buf, c);
    }
    let decoded: Vec<u32> = counts_from_le(&buf).unwrap().collect();
    assert_eq!(decoded, vec![0, 1, 42, u32::MAX]);
    assert_eq!(counts_from_le(&[]).unwrap().count(), 0);
    assert!(counts_from_le(&[1, 2, 3]).is_none());
  }
}
