use crate::error::Result;
use bytes::Bytes;
use dkvs_client::{Entry, kv::GetResponse};
use rocksdb::{DB, IteratorMode, Options, WriteBatch};
use std::hash::{Hash, Hasher};
use std::sync::{Arc, Mutex};

/// Number of striped locks used to serialize conditional puts on a per-key basis
/// (contention is reduced 256x versus a single global lock, while keeping the
/// read-compare-write inside `put` atomic per key).
const STRIPES: usize = 256;

// Value encoding (one RocksDB value per key). Every key's value is a single
// flat byte buffer laid out as:
//
//   bytes[0..8)      timestamp  u64 big-endian
//   bytes[8..12)     addr_len   u32 big-endian  (byte length of addr)
//   bytes[12..12+L)  addr       UTF-8 bytes
//   bytes[12+L..16+L) port      u32 big-endian
//   bytes[16+L..)    value      raw bytes (may be empty)
//
// This stores all four fields (timestamp, addr, port, value) for one key with
// no per-field allocation on decode of the tag (timestamp/addr/port are read
// straight out of the buffer). An empty value is stored as an empty tail, so it
// round-trips as `Some` with empty bytes.
fn encode(entry: &Entry) -> Vec<u8> {
  let addr = entry.addr.as_bytes();
  let mut buf = Vec::with_capacity(8 + 4 + addr.len() + 4 + entry.value.len());
  buf.extend_from_slice(&entry.timestamp.to_be_bytes());
  buf.extend_from_slice(&(addr.len() as u32).to_be_bytes());
  buf.extend_from_slice(addr);
  buf.extend_from_slice(&entry.port.to_be_bytes());
  buf.extend_from_slice(&entry.value[..]);
  buf
}

/// Decode just the (timestamp, addr, port) tag, borrowing addr out of `bytes`
/// so the conditional comparison needs no allocation.
fn decode_tag(bytes: &[u8]) -> (u64, &str, u32) {
  let timestamp = u64::from_be_bytes(bytes[0..8].try_into().unwrap());
  let addr_len = u32::from_be_bytes(bytes[8..12].try_into().unwrap()) as usize;
  let addr = std::str::from_utf8(&bytes[12..12 + addr_len]).expect("stored addr is not UTF-8");
  let port_off = 12 + addr_len;
  let port = u32::from_be_bytes(bytes[port_off..port_off + 4].try_into().unwrap());
  (timestamp, addr, port)
}

/// Decode the full value into owned pieces.
fn decode(bytes: &[u8]) -> (u64, String, u32, Vec<u8>) {
  let timestamp = u64::from_be_bytes(bytes[0..8].try_into().unwrap());
  let addr_len = u32::from_be_bytes(bytes[8..12].try_into().unwrap()) as usize;
  let addr = String::from_utf8_lossy(&bytes[12..12 + addr_len]).into_owned();
  let port_off = 12 + addr_len;
  let port = u32::from_be_bytes(bytes[port_off..port_off + 4].try_into().unwrap());
  let value = bytes[port_off + 4..].to_vec();
  (timestamp, addr, port, value)
}

#[derive(Clone)]
pub struct Store {
  db: Arc<DB>,
  stripes: Arc<[Mutex<()>; STRIPES]>,
}

impl Store {
  pub async fn new(file_name: &str) -> Self {
    let mut opts = Options::default();
    opts.create_if_missing(true);
    // WAL is on by default (disable_wal = false); default write options leave
    // sync = false, so acknowledged writes land in the OS page cache, no fsync.
    let db = DB::open(&opts, file_name).expect("failed to open RocksDB");
    Store {
      db: Arc::new(db),
      stripes: Arc::new(std::array::from_fn(|_| Mutex::new(()))),
    }
  }

  fn stripe(&self, key: &str) -> &Mutex<()> {
    let mut h = std::collections::hash_map::DefaultHasher::new();
    key.hash(&mut h);
    &self.stripes[(h.finish() as usize) % STRIPES]
  }

  /// Conditional upsert: write only if the key is absent or the new
  /// (timestamp, addr, port) tuple is strictly greater than the stored one
  /// (addr compared lexicographically as a string) — the same semantics as the
  /// old SQL `WHERE (excluded.time, excluded.last_ip, excluded.last_port) >
  /// (kv.time, kv.last_ip, kv.last_port)`.
  pub async fn put(&self, key: &str, entry: &Entry) -> Result<()> {
    // RocksDB calls are synchronous and microsecond-scale; the stripe lock is
    // never held across an `.await` (there is none here).
    let _guard = self.stripe(key).lock().expect("stripe mutex poisoned");
    let new_tag = (entry.timestamp, entry.addr.as_str(), entry.port);
    match self.db.get(key)? {
      Some(existing) => {
        let (t, a, p) = decode_tag(&existing);
        if new_tag > (t, a, p) {
          self.db.put(key, encode(entry))?;
        }
      }
      None => {
        self.db.put(key, encode(entry))?;
      }
    }
    Ok(())
  }

  pub async fn get(&self, key: &str, value: bool) -> Result<GetResponse> {
    let entry = match self.db.get(key)? {
      Some(bytes) => {
        let (timestamp, addr, port, val) = decode(&bytes);
        Some(Entry {
          value: if value {
            Bytes::from(val)
          } else {
            Bytes::new()
          },
          timestamp,
          addr,
          port,
        })
      }
      None => None,
    };
    Ok(GetResponse { entry })
  }

  pub async fn get_all(&self) -> Result<Vec<String>> {
    let mut keys = Vec::new();
    for item in self.db.iterator(IteratorMode::Start) {
      let (k, _) = item?;
      keys.push(String::from_utf8_lossy(&k).into_owned());
    }
    Ok(keys)
  }

  pub async fn clear(&self) -> Result<()> {
    let mut batch = WriteBatch::default();
    for item in self.db.iterator(IteratorMode::Start) {
      let (k, _) = item?;
      batch.delete(k);
    }
    self.db.write(batch)?;
    Ok(())
  }
}
