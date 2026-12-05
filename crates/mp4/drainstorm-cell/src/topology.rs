// i'm just putting it here for now and adhi can suffer and scream
// a bunch of stupid stubs so i can avoid red lines!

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

  /// `Last` if `from` is in the last stage (output goes to the job's dest file).
  pub fn get_next_drop(&self, from: &Uuid, key: &str) -> Route<'_> {
    let Some(&stage) = self.next_stage_of.get(from) else {
      return Route::Unknown;
    };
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
