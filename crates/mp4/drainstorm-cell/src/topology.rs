use std::{
  collections::{HashMap, hash_map::DefaultHasher},
  hash::{Hash, Hasher},
};

use drainstorm_shared::{DropLocation, Topology};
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

  /// the drop in stage `stage` that gets `key`. `Last` if there is no such stage (the output
  /// goes to the job's dest file), `Unknown` if the stage currently has no drops.
  /// routes by stage, not by sender, so a drained drop (already gone from the topology) can
  /// still send its last outputs on
  pub fn route(&self, stage: usize, key: &str) -> Route<'_> {
    let Some(next) = self.topology.stages.get(stage) else {
      return Route::Last;
    };
    if next.drops.is_empty() {
      return Route::Unknown;
    }
    let mut hasher = DefaultHasher::new();
    key.hash(&mut hasher);
    Route::Next(&next.drops[(hasher.finish() % next.drops.len() as u64) as usize])
  }
}
