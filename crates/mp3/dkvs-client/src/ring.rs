use dgroup_member::types::Member;
use dshared::{dns::Dns, into_machines};
use std::{
  net::SocketAddr,
  collections::{BTreeMap, HashMap},
  hash::{Hash, Hasher},
  path::Path,
  time::SystemTime,
};
use tokio::task::JoinSet;
use xxhash_rust::xxh3::{Xxh3, xxh3_64};

pub type Ring = BTreeMap<u64, Member>;

pub fn hash(k: &str) -> u64 {
  xxh3_64(k.as_bytes())
}

pub fn ring_id(member: &Member) -> u64 {
  let mut hasher = Xxh3::default();
  // field by field in the order the old `Member { ip, port, timestamp }` derive hashed them, so
  // ring positions (and which VMs' dkvs.db hold which keys) don't move
  member.addr.ip().hash(&mut hasher);
  member.addr.port().hash(&mut hasher);
  member.timestamp.hash(&mut hasher);
  hasher.finish()
}

pub async fn new_ring(path: &Path) -> anyhow::Result<(Ring, HashMap<u16, Member>)> {
  let dns = Dns::new()?;
  let mut handles = into_machines(path)
    .await?
    .into_iter()
    .map(|machine| {
      let dns = dns.clone();
      async move {
        let ip = dns.lookup(&machine.hostname).await?;
        Ok::<_, anyhow::Error>((
          Member {
            addr: SocketAddr::new(ip, machine.port),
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
