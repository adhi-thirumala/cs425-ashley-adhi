use std::{
  borrow::Cow,
  hash::{Hash, Hasher},
};

use drainstorm_shared::{DropLocation, Topology, Tuple};
use rustc_hash::{FxHashMap, FxHasher};
use uuid::Uuid;

pub enum Route<'a> {
  Next(&'a DropLocation),
  Last,
  Unknown,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RouteIndex {
  Drop(usize),
  Last,
  Unknown,
}

pub struct Topo {
  topology: Topology,
  /// drop -> index of the stage its output is routed to (the source routes to stage 0)
  next_stage_of: FxHashMap<Uuid, usize>,
}

/// Extracts the raw `n`-th CSV field (0-indexed) from `line` with RFC 4180 quoting rules,
/// scanning with `memchr2` (and `memchr` while inside quotes) so runs skip straight to delimiters.
fn raw_field_bytes(line: &[u8], n: usize) -> Option<&[u8]> {
  let mut pos = 0;
  let mut field_start = 0;
  let mut col = 0;
  let mut quoted = false;
  loop {
    if quoted {
      match memchr::memchr(b'"', &line[pos..]) {
        Some(rel) => {
          pos += rel + 1;
          quoted = false;
        }
        None => break,
      }
    } else {
      match memchr::memchr2(b',', b'"', &line[pos..]) {
        Some(rel) => {
          let idx = pos + rel;
          if line[idx] == b',' {
            if col == n {
              return Some(&line[field_start..idx]);
            }
            col += 1;
            field_start = idx + 1;
          } else {
            quoted = true;
          }
          pos = idx + 1;
        }
        None => break,
      }
    }
  }
  if col == n {
    Some(&line[field_start..])
  } else {
    None
  }
}

/// Unquotes a raw CSV field (stripping surrounding `"` and unescaping `""` -> `"`),
/// matching `drainstorm_drop::csv::unquote` without UTF-8 validation or allocation in the common case.
fn unquote_bytes(raw: &[u8]) -> Cow<'_, [u8]> {
  let Some(inner) = raw.strip_prefix(b"\"").and_then(|r| r.strip_suffix(b"\"")) else {
    return Cow::Borrowed(raw);
  };
  let mut pos = 0;
  let mut copied = 0;
  let mut out: Option<Vec<u8>> = None;
  while let Some(rel) = memchr::memchr(b'"', &inner[pos..]) {
    let idx = pos + rel;
    if inner.get(idx + 1) == Some(&b'"') {
      let buf = out.get_or_insert_with(|| Vec::with_capacity(inner.len()));
      buf.extend_from_slice(&inner[copied..idx]);
      buf.push(b'"');
      copied = idx + 2;
      pos = idx + 2;
    } else {
      pos = idx + 1;
    }
  }
  match out {
    Some(mut buf) => {
      buf.extend_from_slice(&inner[copied..]);
      Cow::Owned(buf)
    }
    None => Cow::Borrowed(inner),
  }
}

/// Field `n`'s unquoted bytes; a missing field is empty (`b""`).
fn field_bytes(line: &[u8], n: usize) -> Cow<'_, [u8]> {
  raw_field_bytes(line, n).map_or(Cow::Borrowed(b""), unquote_bytes)
}

impl Topo {
  pub fn new(topology: Topology) -> Self {
    let uuid_of =
      |loc: &DropLocation| loc.id.as_ref().and_then(|id| Uuid::from_slice(&id.uuid).ok());
    let next_stage_of = topology
      .source
      .iter()
      .filter_map(uuid_of)
      .map(|id| (id, 0))
      .chain(topology.stages.iter().enumerate().flat_map(|(i, stage)| {
        stage.drops.iter().filter_map(uuid_of).map(move |id| (id, i + 1))
      }))
      .collect();
    Self { topology, next_stage_of }
  }

  /// index of the stage drop `from`'s output goes to (the source's is 0), if it's in this topology
  pub fn next_stage_of(&self, from: &Uuid) -> Option<usize> {
    self.next_stage_of.get(from).copied()
  }

  /// drops currently assigned to `stage`, if `stage` exists in this topology
  #[allow(dead_code)]
  pub fn stage_drops(&self, stage: usize) -> Option<&[DropLocation]> {
    self.topology.stages.get(stage).map(|s| s.drops.as_slice())
  }

  /// index into `stage_drops(stage)` for `(key, value)`, or `Last` / `Unknown`
  pub fn route_index(&self, stage: usize, key: &[u8], value: &[u8]) -> RouteIndex {
    let Some(next) = self.topology.stages.get(stage) else {
      return RouteIndex::Last;
    };
    if next.drops.is_empty() {
      return RouteIndex::Unknown;
    }
    let mut hasher = FxHasher::default();
    match next.partition_column {
      Some(column) => {
        field_bytes(value, column as usize).as_ref().hash(&mut hasher);
      }
      None => key.hash(&mut hasher),
    }
    RouteIndex::Drop((hasher.finish() % next.drops.len() as u64) as usize)
  }

  /// the drop in stage `stage` that gets `(key, value)`
  pub fn route_bytes(&self, stage: usize, key: &[u8], value: &[u8]) -> Route<'_> {
    match self.route_index(stage, key, value) {
      RouteIndex::Drop(idx) => Route::Next(&self.topology.stages[stage].drops[idx]),
      RouteIndex::Last => Route::Last,
      RouteIndex::Unknown => Route::Unknown,
    }
  }

  /// the drop in stage `stage` that gets `tuple`. `Last` if there is no such stage (the output
  /// goes to the job's dest file), `Unknown` if the stage currently has no drops.
  /// routes by stage, not by sender, so a drained drop (already gone from the topology) can
  /// still send its last outputs on. the partition key is the tuple's key, or CSV column
  /// `partition_column` of its value when the stage sets one (e.g. an aggregate grouping by it)
  pub fn route(&self, stage: usize, tuple: &Tuple) -> Route<'_> {
    self.route_bytes(stage, &tuple.key, &tuple.value)
  }
}

#[cfg(test)]
mod tests {
  use bytes::Bytes;
  use drainstorm_shared::{DropId, StageTopology};

  use super::*;

  fn topo(partition_column: Option<u32>) -> Topo {
    let drops = (0..3)
      .map(|vm| DropLocation {
        id: Some(DropId { uuid: Uuid::now_v7().as_bytes().to_vec() }),
        vm,
      })
      .collect();
    Topo::new(Topology {
      stages: vec![StageTopology { drops, partition_column }],
      ..Topology::default()
    })
  }

  fn vm_of(topo: &Topo, line: usize, value: &str) -> u64 {
    let tuple = Tuple {
      id: Bytes::new(),
      key: Bytes::from(format!("{line}")),
      value: Bytes::copy_from_slice(value.as_bytes()),
    };
    match topo.route(0, &tuple) {
      Route::Next(loc) => loc.vm,
      _ => panic!("expected a drop"),
    }
  }

  #[test]
  fn partition_column_sends_a_group_to_one_drop() {
    let topo = topo(Some(2));
    // same column 2, different keys (line numbers) and other columns
    let vms: Vec<_> = (0..50)
      .map(|i| vm_of(&topo, i, &format!("\"{i},1\",\"x,{i}\",R7-9A,{i}")))
      .collect();
    assert!(vms.iter().all(|&vm| vm == vms[0]), "{vms:?}");
  }

  #[test]
  fn without_partition_column_routes_by_key() {
    let topo = topo(None);
    let vms: Vec<_> = (0..50).map(|i| vm_of(&topo, i, "\"1,1\",\"x\",R7-9A")).collect();
    assert!(vms.iter().any(|&vm| vm != vms[0]), "keys should spread over drops");
  }

  #[test]
  fn route_index_and_stage_drops_match_route() {
    let t = Topo::new(Topology {
      stages: vec![
        StageTopology {
          drops: (0..3)
            .map(|vm| DropLocation {
              id: Some(DropId { uuid: Uuid::now_v7().as_bytes().to_vec() }),
              vm,
            })
            .collect(),
          partition_column: Some(1),
        },
        StageTopology { drops: vec![], partition_column: None },
      ],
      ..Topology::default()
    });

    let drops = t.stage_drops(0).unwrap();
    assert_eq!(drops.len(), 3);
    assert_eq!(t.stage_drops(1).unwrap().len(), 0);
    assert!(t.stage_drops(2).is_none());

    let val = b"col0,groupA,col2";
    let idx = match t.route_index(0, b"k", val) {
      RouteIndex::Drop(i) => i,
      other => panic!("expected Drop, got {other:?}"),
    };
    match t.route_bytes(0, b"k", val) {
      Route::Next(loc) => assert_eq!(loc.vm, drops[idx].vm),
      _ => panic!("expected Route::Next"),
    }

    assert_eq!(t.route_index(1, b"k", val), RouteIndex::Unknown);
    assert!(matches!(t.route_bytes(1, b"k", val), Route::Unknown));

    assert_eq!(t.route_index(2, b"k", val), RouteIndex::Last);
    assert!(matches!(t.route_bytes(2, b"k", val), Route::Last));
  }

  #[test]
  fn field_bytes_handles_rfc4180_cases() {
    let row = br#""677,227","612,075",D3-1,FAIR OAKS DR,Street Name,,SIGN_GUIDE"#;
    assert_eq!(field_bytes(row, 0).as_ref(), b"677,227");
    assert_eq!(field_bytes(row, 1).as_ref(), b"612,075");
    assert_eq!(field_bytes(row, 2).as_ref(), b"D3-1");
    assert_eq!(field_bytes(row, 5).as_ref(), b"");
    assert_eq!(field_bytes(row, 6).as_ref(), b"SIGN_GUIDE");
    assert_eq!(field_bytes(row, 99).as_ref(), b"");

    let escaped = br#"x,"say ""hi"", ok",y"#;
    assert_eq!(field_bytes(escaped, 0).as_ref(), b"x");
    assert_eq!(field_bytes(escaped, 1).as_ref(), br#"say "hi", ok"#);
    assert_eq!(field_bytes(escaped, 2).as_ref(), b"y");

    assert_eq!(field_bytes(br#"a,"b""c""d",e"#, 1).as_ref(), br#"b"c"d"#);
    // odd quote count leaves quoting open through `,e`, matching csv::field
    assert_eq!(field_bytes(br#"a,"b"c""d",e"#, 1).as_ref(), br#""b"c""d",e"#);
    assert_eq!(unquote_bytes(br#""b"c""d""#).as_ref(), br#"b"c"d"#);
    assert_eq!(field_bytes(br#"a,"""""",b"#, 1).as_ref(), br#""""#);
    assert_eq!(field_bytes(b"\"", 0).as_ref(), b"\"");
    assert_eq!(field_bytes(b"", 0).as_ref(), b"");
    assert_eq!(field_bytes(b"a, ,b,", 1).as_ref(), b" ");
    assert_eq!(field_bytes(b"a, ,b,", 3).as_ref(), b"");
  }

  #[test]
  fn escaped_quotes_in_partition_column_route_consistently() {
    let t = topo(Some(1));
    // quoted with escaped "" vs equivalent unquoted representation of `say "hi"`
    let r1 = t.route_index(0, b"1", br#"k1,"say ""hi""",tail1"#);
    let r2 = t.route_index(0, b"2", br#"k2,"say ""hi""",tail2"#);
    assert_eq!(r1, r2);
    // also matches unquoted value whose raw bytes equal `say "hi"` (no comma)
    let r3 = t.route_index(0, b"3", br#"k3,say "hi",tail3"#);
    assert_eq!(r1, r3);
  }

  #[test]
  fn missing_empty_and_space_partition_columns() {
    let t = topo(Some(5));
    // missing column 5 and explicit empty column 5 both evaluate to empty slice b""
    let missing = t.route_index(0, b"1", b"a,b,c");
    let empty = t.route_index(0, b"2", b"a,b,c,d,e,,g");
    let quoted_empty = t.route_index(0, b"3", br#"a,b,c,d,e,"",g"#);
    assert_eq!(missing, empty);
    assert_eq!(empty, quoted_empty);

    // empty vs space stay distinct field values (even if modulo 3 could collide, check field_bytes directly)
    assert_eq!(field_bytes(b"a,b,c", 5).as_ref(), b"");
    assert_eq!(field_bytes(b"a,b,c,d,e,,g", 5).as_ref(), b"");
    assert_eq!(field_bytes(b"a,b,c,d,e, ,g", 5).as_ref(), b" ");
    assert_eq!(field_bytes(br#"a,b,c,d,e," ",g"#, 5).as_ref(), b" ");
    assert_ne!(
      field_bytes(b"a,b,c,d,e,,g", 5).as_ref(),
      field_bytes(b"a,b,c,d,e, ,g", 5).as_ref()
    );
  }
}
