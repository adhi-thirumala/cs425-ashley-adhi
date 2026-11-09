use crate::error::Result;
use crate::types::{Entry, kv::GetResponse};
use bytes::Bytes;
use rocksdb::{ErrorKind, IteratorMode, Options, TransactionDB, TransactionDBOptions, WriteBatchWithTransaction};
use std::sync::Arc;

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

/// RocksDB pessimistic transactions: `get_for_update(key, exclusive = true)` takes RocksDB's
/// own row lock on the key, held until commit, so the read-compare-write in `put` is atomic
/// per key without any locking of our own.
#[derive(Clone)]
pub struct Store {
  db: Arc<TransactionDB>,
}

impl Store {
  pub async fn new(file_name: &str) -> Self {
    let mut opts = Options::default();
    opts.create_if_missing(true);
    // WAL is on by default; default write options leave sync = false, so acknowledged writes
    // land in the OS page cache, no fsync. Default lock timeout (1 s) applies to row locks.
    let db = TransactionDB::open(&opts, &TransactionDBOptions::default(), file_name)
      .expect("failed to open RocksDB TransactionDB");
    Store { db: Arc::new(db) }
  }

  /// Conditional upsert: write only if the key is absent or the new
  /// (timestamp, addr, port) tuple is strictly greater than the stored one
  /// (addr compared lexicographically as a string) — the same semantics as the
  /// old SQL `WHERE (excluded.time, excluded.last_ip, excluded.last_port) >
  /// (kv.time, kv.last_ip, kv.last_port)`.
  pub async fn put(&self, key: &str, entry: &Entry) -> Result<()> {
    // No awaits inside: the transaction (and its row lock) lives entirely in this sync block.
    loop {
      let txn = self.db.transaction();
      let res = (|| {
        let write = match txn.get_for_update(key, true)? {
          Some(existing) => {
            let (t, a, p) = decode_tag(&existing);
            (entry.timestamp, entry.addr.as_str(), entry.port) > (t, a, p)
          }
          None => true,
        };
        if write {
          txn.put(key, encode(entry))?;
        }
        txn.commit()
      })();
      match res {
        Ok(()) => return Ok(()),
        // row-lock wait timed out or lock busy: another put on this key holds it; retry
        Err(e) if matches!(e.kind(), ErrorKind::TimedOut | ErrorKind::Busy) => continue,
        Err(e) => return Err(e.into()),
      }
    }
  }

  pub async fn get(&self, key: &str, value: bool) -> Result<GetResponse> {
    let entry = match self.db.get(key)? {
      Some(bytes) => {
        let (timestamp, addr, port, val) = decode(&bytes);
        Some(Entry {
          value: if value { Bytes::from(val) } else { Bytes::new() },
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
    let mut batch = WriteBatchWithTransaction::<true>::default();
    for item in self.db.iterator(IteratorMode::Start) {
      let (k, _) = item?;
      batch.delete(k);
    }
    self.db.write(batch)?;
    Ok(())
  }
}