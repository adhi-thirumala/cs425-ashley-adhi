//! Dense segmented bitmap set for [`Tid`] with an `FxHashSet` fallback.
//!
//! Almost all tuple ids in DrainStorm are either 1-part `[line]` (source / stage 1 inputs) or
//! 2-part `[line, 0]` (stage 2 inputs for 1-to-1 operators) with `line < 2^32`. Storing those in
//! lazily-allocated 8 KiB (65,536-bit) bitmap blocks avoids hash-table probing and cuts memory by
//! orders of magnitude compared to `HashSet<Tid>`.

use rustc_hash::FxHashSet;

use crate::tid::Tid;

const BLOCK_WORDS: usize = 1024; // 1024 * 64 = 65,536 bits = 8 KiB

#[derive(Default, Debug)]
struct SegmentedBitmap {
  blocks: Vec<Option<Box<[u64; BLOCK_WORDS]>>>,
}

impl SegmentedBitmap {
  #[inline]
  fn split(idx: u32) -> (usize, usize, u64) {
    let block = (idx >> 16) as usize;
    let word = ((idx >> 6) & (BLOCK_WORDS as u32 - 1)) as usize;
    let mask = 1u64 << (idx & 63);
    (block, word, mask)
  }

  #[inline]
  fn alloc_block() -> Box<[u64; BLOCK_WORDS]> {
    vec![0u64; BLOCK_WORDS]
      .into_boxed_slice()
      .try_into()
      .expect("BLOCK_WORDS length matches array")
  }

  #[inline]
  fn insert(&mut self, idx: u32) -> bool {
    let (block_idx, word_idx, mask) = Self::split(idx);
    if block_idx >= self.blocks.len() {
      self.blocks.resize_with(block_idx + 1, || None);
    }
    let block = self.blocks[block_idx].get_or_insert_with(Self::alloc_block);
    let word = &mut block[word_idx];
    let was_set = (*word & mask) != 0;
    *word |= mask;
    !was_set
  }

  #[inline]
  fn remove(&mut self, idx: u32) -> bool {
    let (block_idx, word_idx, mask) = Self::split(idx);
    let Some(Some(block)) = self.blocks.get_mut(block_idx) else {
      return false;
    };
    let word = &mut block[word_idx];
    let was_set = (*word & mask) != 0;
    *word &= !mask;
    was_set
  }

  #[inline]
  fn contains(&self, idx: u32) -> bool {
    let (block_idx, word_idx, mask) = Self::split(idx);
    let Some(Some(block)) = self.blocks.get(block_idx) else {
      return false;
    };
    (block[word_idx] & mask) != 0
  }

  #[inline]
  fn clear(&mut self) {
    self.blocks.clear();
  }
}

enum Slot {
  OnePart(u32),
  TwoPartZero(u32),
  Fallback,
}

#[inline]
fn classify(tid: &Tid) -> Slot {
  match tid.parts() {
    [line] if *line < (1u64 << 32) => Slot::OnePart(*line as u32),
    [line, 0] if *line < (1u64 << 32) => Slot::TwoPartZero(*line as u32),
    _ => Slot::Fallback,
  }
}

/// Fast set of [`Tid`] values backed by two dense segmented bitmaps and an `FxHashSet` fallback.
#[derive(Default, Debug)]
pub struct TidSet {
  one_part: SegmentedBitmap,
  two_part_zero: SegmentedBitmap,
  fallback: FxHashSet<Tid>,
  len: usize,
}

impl TidSet {
  pub fn new() -> Self {
    Self::default()
  }

  #[inline]
  pub fn insert(&mut self, tid: Tid) -> bool {
    let inserted = match classify(&tid) {
      Slot::OnePart(idx) => self.one_part.insert(idx),
      Slot::TwoPartZero(idx) => self.two_part_zero.insert(idx),
      Slot::Fallback => self.fallback.insert(tid),
    };
    if inserted {
      self.len += 1;
    }
    inserted
  }

  #[inline]
  pub fn remove(&mut self, tid: &Tid) -> bool {
    let removed = match classify(tid) {
      Slot::OnePart(idx) => self.one_part.remove(idx),
      Slot::TwoPartZero(idx) => self.two_part_zero.remove(idx),
      Slot::Fallback => self.fallback.remove(tid),
    };
    if removed {
      self.len -= 1;
    }
    removed
  }

  #[inline]
  pub fn contains(&self, tid: &Tid) -> bool {
    match classify(tid) {
      Slot::OnePart(idx) => self.one_part.contains(idx),
      Slot::TwoPartZero(idx) => self.two_part_zero.contains(idx),
      Slot::Fallback => self.fallback.contains(tid),
    }
  }

  #[inline]
  pub fn len(&self) -> usize {
    self.len
  }

  #[inline]
  pub fn is_empty(&self) -> bool {
    self.len == 0
  }

  pub fn clear(&mut self) {
    self.one_part.clear();
    self.two_part_zero.clear();
    self.fallback.clear();
    self.len = 0;
  }
}

impl Extend<Tid> for TidSet {
  fn extend<T: IntoIterator<Item = Tid>>(&mut self, iter: T) {
    for tid in iter {
      self.insert(tid);
    }
  }
}

#[cfg(test)]
mod tests {
  use super::*;

  #[test]
  fn insert_contains_remove_across_all_tiers() {
    let mut set = TidSet::new();
    assert!(set.is_empty());
    assert_eq!(set.len(), 0);

    let tids = [
      Tid::line_only(0),
      Tid::line_only(65_535),
      Tid::line_only(65_536),
      Tid::line_only(200_000),
      Tid::from_parts(&[0, 0]).unwrap(),
      Tid::from_parts(&[65_536, 0]).unwrap(),
      Tid::from_parts(&[123_456, 0]).unwrap(),
      // Fallback cases:
      Tid::from_parts(&[1, 1]).unwrap(),
      Tid::from_parts(&[1, 0, 0]).unwrap(),
      Tid::from_parts(&[1, 2, 3, 4]).unwrap(),
      Tid::line_only(1u64 << 32),
      Tid::from_parts(&[1u64 << 32, 0]).unwrap(),
      Tid::default(),
    ];

    for (i, &t) in tids.iter().enumerate() {
      assert!(!set.contains(&t));
      assert!(set.insert(t));
      assert!(!set.insert(t)); // duplicate
      assert!(set.contains(&t));
      assert_eq!(set.len(), i + 1);
    }

    // Ensure 1-part [n] and 2-part [n, 0] don't collide
    assert!(!set.contains(&Tid::line_only(123_456)));
    assert!(!set.contains(&Tid::from_parts(&[200_000, 0]).unwrap()));

    // Remove non-existent (including far block) without allocating
    assert!(!set.remove(&Tid::line_only(9_999_999)));
    assert_eq!(set.len(), tids.len());

    // Remove all one by one
    for (i, &t) in tids.iter().enumerate() {
      assert!(set.remove(&t));
      assert!(!set.remove(&t));
      assert!(!set.contains(&t));
      assert_eq!(set.len(), tids.len() - i - 1);
    }
    assert!(set.is_empty());
  }

  #[test]
  fn extend_and_clear() {
    let mut set = TidSet::default();
    set.extend((0..1000).map(Tid::line_only));
    set.extend((0..500).map(Tid::line_only)); // duplicates
    set.extend((0..500).map(|i| Tid::from_parts(&[i, 0]).unwrap()));
    set.extend((0..100).map(|i| Tid::from_parts(&[i, 1]).unwrap()));
    assert_eq!(set.len(), 1600);
    assert!(set.contains(&Tid::line_only(999)));
    assert!(set.contains(&Tid::from_parts(&[499, 0]).unwrap()));
    assert!(set.contains(&Tid::from_parts(&[99, 1]).unwrap()));

    set.clear();
    assert!(set.is_empty());
    assert_eq!(set.len(), 0);
    assert!(!set.contains(&Tid::line_only(0)));
    assert!(!set.contains(&Tid::from_parts(&[0, 0]).unwrap()));
    assert!(!set.contains(&Tid::from_parts(&[0, 1]).unwrap()));
  }
}
