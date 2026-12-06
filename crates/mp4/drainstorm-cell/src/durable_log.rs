//! per-drop durable log of processed input ids, kept in DKVS
//!
//! a value is at most 1MiB, so the log is split into chunks:
//!   - `drainstorm/log/{id}/meta`: how many chunks exist (u64, little endian)
//!   - `drainstorm/log/{id}/{n}`: chunk n, a run of length-delimited `TupleId`s
//!
//! each run of a drop writes its own chunks, starting after the ones already there, so it
//! never overwrites what an earlier run (maybe on another cell) logged. only one run of a
//! drop is alive at a time, so there is only ever one writer per log.

// magically written!

use std::collections::HashSet;

use dgroup_member::types::Member;
use dkvs_client::Client;
use drainstorm_shared::TupleId;
use prost::Message;
use tonic::Status;
use uuid::Uuid;

/// leaves headroom under 1MiB for the entry's other fields
const CHUNK_LIMIT: usize = 1024 * 1024 - 1024;

fn meta_key(id: &Uuid) -> String {
  format!("drainstorm/log/{id}/meta")
}

fn chunk_key(id: &Uuid, n: u64) -> String {
  format!("drainstorm/log/{id}/{n}")
}

async fn read_meta(id: &Uuid, dkvs: &Client, alive: &[Member]) -> Result<u64, Status> {
  let Some(entry) = dkvs
    .get(meta_key(id), alive)
    .await
    .map_err(|e| Status::unavailable(format!("could not get log meta: {e}")))?
  else {
    return Ok(0);
  };
  Ok(u64::from_le_bytes(
    entry.value[..]
      .try_into()
      .map_err(|_| Status::data_loss("log meta is not a u64"))?,
  ))
}

// I argue that we can durably log the tuples a drop has processed, sent, and had ACK'd,
// and nothing else (i.e., we do not need to durably log the tuples that have been processed
// and not ACK'd).
//
// Processed tuples are handed back to the cell and ACK'd afterwards. Since the cell does
// not go down, functionally, these tuples are durably logged.
//
// Even if the associated drop for the pending tuples goes down, the cell stays up along
// with the pending tuples, which it will continue to try to send.
//
// In the end, tuples will still be processed exactly-once.
//
// Consequently, `replay_log` only has to recover the tuples a drop has seen and
// successfully ACK'd, to prevent reprocessing tuples that have been processed and are
// not pending.
pub async fn replay_log(
  id: &Uuid,
  dkvs: &Client,
  alive: &[Member],
) -> Result<HashSet<Vec<u64>>, Status> {
  let mut done = HashSet::new();

  for n in 0..read_meta(id, dkvs, alive).await? {
    let Some(entry) = dkvs
      .get(chunk_key(id, n), alive)
      .await
      .map_err(|e| Status::unavailable(format!("could not get log chunk {n}: {e}")))?
    else {
      continue;
    };
    let mut buf = &entry.value[..];
    while !buf.is_empty() {
      let tid = TupleId::decode_length_delimited(&mut buf)
        .map_err(|e| Status::data_loss(format!("bad log chunk {n}: {e}")))?;
      done.insert(tid.path);
    }
  }

  Ok(done)
}

pub struct LogWriter {
  id: Uuid,
  dkvs: Client,
  alive: Vec<Member>,
  chunk: Option<u64>,
  buf: Vec<u8>,
}

impl LogWriter {
  pub fn new(id: Uuid, dkvs: Client, alive: &[Member]) -> Self {
    Self {
      id,
      dkvs,
      alive: alive.to_vec(),
      chunk: None,
      buf: vec![],
    }
  }

  /// MAYBE: batch
  pub async fn append(&mut self, input: &[u64]) -> Result<(), Status> {
    let mut entry = vec![];
    TupleId {
      path: input.to_vec(),
    }
    .encode_length_delimited(&mut entry)
    .expect("vec has room");

    let full = self.buf.len() + entry.len() > CHUNK_LIMIT;
    let n = match self.chunk {
      None => {
        self
          .start_chunk(read_meta(&self.id, &self.dkvs, &self.alive).await?)
          .await?
      }
      Some(n) if full => self.start_chunk(n + 1).await?,
      Some(n) => n,
    };

    self.buf.extend_from_slice(&entry);
    self
      .dkvs
      .put(chunk_key(&self.id, n), self.buf.clone().into(), &self.alive)
      .await
      .map_err(|e| Status::unavailable(format!("could not put log chunk {n}: {e}")))?;
    Ok(())
  }

  async fn start_chunk(&mut self, n: u64) -> Result<u64, Status> {
    self
      .dkvs
      .put(
        meta_key(&self.id),
        (n + 1).to_le_bytes().to_vec().into(),
        &self.alive,
      )
      .await
      .map_err(|e| Status::unavailable(format!("could not put log meta: {e}")))?;
    self.chunk = Some(n);
    self.buf.clear();
    Ok(n)
  }
}
