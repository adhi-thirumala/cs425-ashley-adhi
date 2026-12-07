use std::{
  collections::{HashMap, hash_map::DefaultHasher},
  hash::{Hash, Hasher},
};

use drainstorm_drop::csv;
use drainstorm_shared::{DropLocation, Topology, Tuple};
use uuid::Uuid;

pub enum Route<'a> {
  Next(&'a DropLocation),
  Last,
  Unknown,
}

pub struct Topo {
  topology: Topology,
  /// drop -> index of the stage its output is routed to (the source routes to stage 0)
  next_stage_of: HashMap<Uuid, usize>,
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

  /// the drop in stage `stage` that gets `tuple`. `Last` if there is no such stage (the output
  /// goes to the job's dest file), `Unknown` if the stage currently has no drops.
  /// routes by stage, not by sender, so a drained drop (already gone from the topology) can
  /// still send its last outputs on. the partition key is the tuple's key, or CSV column
  /// `partition_column` of its value when the stage sets one (e.g. an aggregate grouping by it)
  pub fn route(&self, stage: usize, tuple: &Tuple) -> Route<'_> {
    let Some(next) = self.topology.stages.get(stage) else {
      return Route::Last;
    };
    if next.drops.is_empty() {
      return Route::Unknown;
    }
    let mut hasher = DefaultHasher::new();
    match next.partition_column {
      Some(column) => {
        let line = String::from_utf8_lossy(&tuple.value);
        csv::field(&line, column as usize).hash(&mut hasher);
      }
      None => tuple.key.hash(&mut hasher),
    }
    Route::Next(&next.drops[(hasher.finish() % next.drops.len() as u64) as usize])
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
}
