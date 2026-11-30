use anyhow::anyhow;
use dgroup_member::types::Member;
use dshared::into_machines;
use hickory_resolver::Resolver;
use std::{
  collections::{BTreeMap, HashMap},
  hash::{Hash, Hasher},
  path::Path,
  time::SystemTime,
};
use tokio::task::JoinSet;
use xxhash_rust::xxh3::{Xxh3, xxh3_64};

/// Consistent-hashing ring: ring id -> member.
pub type Ring = BTreeMap<u64, Member>;

/// Position of a key on the ring.
pub fn hash(k: &str) -> u64 {
  xxh3_64(k.as_bytes())
}

/// Position of a member on the ring.
pub fn ring_id(member: &Member) -> u64 {
  let mut hasher = Xxh3::default();
  member.hash(&mut hasher);
  hasher.finish()
}

/// Resolves every machine in the `machines` file and places it on the ring.
/// Also returns machine number -> member.
pub async fn new_ring(path: &Path) -> anyhow::Result<(Ring, HashMap<u16, Member>)> {
  let resolver = Resolver::builder_tokio()?.build()?;
  let mut handles = into_machines(path)
    .await?
    .into_iter()
    .map(|machine| {
      let resolver = resolver.clone();
      async move {
        let ip = resolver
          .lookup_ip(&machine.hostname)
          .await
          .map_err(|e| {
            anyhow!(
              "failed to resolve IP for hostname {} with error {}",
              machine.hostname,
              e.to_string()
            )
          })?
          .iter()
          .next()
          .ok_or_else(|| anyhow!("no dns records found for {}", machine.hostname))?;
        Ok::<_, anyhow::Error>((
          Member {
            ip,
            port: machine.port,
            timestamp: SystemTime::UNIX_EPOCH,
          },
          machine.machine_number,
        ))
      }
    })
    .collect::<JoinSet<_>>();
  let mut ring = Ring::new();
  let mut map = HashMap::new();
  while let Some(member) = handles.join_next().await {
    match member {
      Ok(Ok((member, number))) => {
        map.insert(number, member);
        ring.insert(ring_id(&member), member);
      }
      Ok(Err(e)) => tracing::error!("{}", e.to_string()),
      Err(_) => tracing::error!("join error lmao"),
    }
  }
  Ok((ring, map))
}
