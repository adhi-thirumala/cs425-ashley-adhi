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
  stage_of: HashMap<Uuid, usize>,
}

impl Topo {
  pub fn new(topology: Topology) -> Self {
    let mut stage_of = HashMap::new();
    for (i, stage) in topology.stages.iter().enumerate() {
      for drop in &stage.drops {
        let Some(id) = drop.id.as_ref() else { continue };
        let Ok(id) = Uuid::from_slice(&id.uuid) else { continue };
        stage_of.insert(id, i);
      }
    }
    Self { topology, stage_of }
  }

  /// None if `from` isn't in the topology, or it's the last stage (output goes to the job's dest file).
  pub fn get_next_drop(&self, from: &Uuid, key: &str) -> Option<&DropLocation> {
    let stage = *self.stage_of.get(from)?;
    let next = self.topology.stages.get(stage + 1)?;
    if next.drops.is_empty() {
      return None;
    }
    let mut hasher = DefaultHasher::new();
    key.hash(&mut hasher);
    next.drops.get((hasher.finish() % next.drops.len() as u64) as usize)
  }
}
