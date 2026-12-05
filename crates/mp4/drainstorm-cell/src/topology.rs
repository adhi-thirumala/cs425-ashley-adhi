// i'm just putting it here for now and adhi can suffer and scream
// a bunch of stupid stubs so i can avoid red lines!

use std::{
  collections::{HashMap, hash_map::DefaultHasher},
  hash::{Hash, Hasher},
};

use drainstorm_shared::{DropLocation, Topology};
use uuid::Uuid;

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

  /// None if `from` isn't in the topology, or it's the last stage (output goes to the job's dest file).
  pub fn get_next_drop(&self, from: &Uuid, key: &str) -> Option<&DropLocation> {
    let next = self.topology.stages.get(*self.next_stage_of.get(from)?)?;
    if next.drops.is_empty() {
      return None;
    }
    let mut hasher = DefaultHasher::new();
    key.hash(&mut hasher);
    next.drops.get((hasher.finish() % next.drops.len() as u64) as usize)
  }
}
