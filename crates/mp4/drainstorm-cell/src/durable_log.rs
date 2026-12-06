//! per-drop durable log of processed input ids, kept in DKVS
//!
//! a value is at most 1MiB, so the log is split into chunks:
//!   - `{id}#LOG#META`: how many chunks exist (u64, little endian)
//!   - `{id}#LOG#{n}`: chunk n, one processed input id per line, path segments joined by `.`
//!     (e.g. `17.0.2`). text, and the same keys the repl's dump_log reads, so concatenating
//!     the chunks gives a readable log
//!
//! each run of a drop writes its own chunks, starting after the ones already there, so it
//! never overwrites what an earlier run (maybe on another cell) logged. only one run of a
//! drop is alive at a time, so there is only ever one writer per log.
//!
//! the same chunking (ChunkWriter) also stores the final stage's output, under
//! `{dkvs_dest_file}#{task}#{n}`, the keys the repl's final_stage_output reads.

// magically written!

use std::collections::HashSet;

use dgroup_member::types::Member;
use dkvs_client::Client;
use tonic::Status;
use uuid::Uuid;

/// leaves headroom under 1MiB for the entry's other fields
const CHUNK_LIMIT: usize = 1024 * 1024 - 1024;

/// key prefix of drop `id`'s log. chunk keys must match the repl's `log_chunk_key` (dump_log)
fn log_prefix(id: &Uuid) -> String {
  format!("{id}#LOG")
}

/// key prefix of final-stage task `task`'s output. chunk keys must match the repl's
/// `output_chunk_key` (final_stage_output)
pub fn output_prefix(dest_file: &str, task: u64) -> String {
  format!("{dest_file}#{task}")
}

fn meta_key(prefix: &str) -> String {
  format!("{prefix}#META")
}

fn chunk_key(prefix: &str, n: u64) -> String {
  format!("{prefix}#{n}")
}

fn encode(path: &[u64]) -> String {
  let segments: Vec<String> = path.iter().map(u64::to_string).collect();
  format!("{}\n", segments.join("."))
}

fn decode(line: &str) -> Option<Vec<u64>> {
  line.split('.').map(|s| s.parse().ok()).collect()
}

async fn read_meta(prefix: &str, dkvs: &Client, alive: &[Member]) -> Result<u64, Status> {
  let Some(entry) = dkvs
    .get(meta_key(prefix), alive)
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

pub async fn replay_log(
  id: &Uuid,
  dkvs: &Client,
  alive: &[Member],
) -> Result<HashSet<Vec<u64>>, Status> {
  let mut done = HashSet::new();

  let prefix = log_prefix(id);
  for n in 0..read_meta(&prefix, dkvs, alive).await? {
    let Some(entry) = dkvs
      .get(chunk_key(&prefix, n), alive)
      .await
      .map_err(|e| Status::unavailable(format!("could not get log chunk {n}: {e}")))?
    else {
      continue;
    };
    let text = std::str::from_utf8(&entry.value)
      .map_err(|e| Status::data_loss(format!("log chunk {n} isn't text: {e}")))?;
    for line in text.lines().filter(|l| !l.is_empty()) {
      let path =
        decode(line).ok_or_else(|| Status::data_loss(format!("bad line in log chunk {n}: {line:?}")))?;
      done.insert(path);
    }
  }

  Ok(done)
}

/// appends to a chunked value in DKVS (`{prefix}#META` + `{prefix}#{n}`), one run's chunks
/// after any earlier run's. owned by one drop run's handle_from_drop
pub struct ChunkWriter {
  prefix: String,
  dkvs: Client,
  alive: Vec<Member>,
  /// chunk being filled; None until the first append (or open)
  chunk: Option<u64>,
  /// everything in the current chunk (the whole chunk is rewritten on each append)
  buf: Vec<u8>,
}

impl ChunkWriter {
  pub fn new(prefix: String, dkvs: Client, alive: &[Member]) -> Self {
    Self {
      prefix,
      dkvs,
      alive: alive.to_vec(),
      chunk: None,
      buf: vec![],
    }
  }

  /// writer for drop `id`'s durable log
  pub fn log(id: &Uuid, dkvs: Client, alive: &[Member]) -> Self {
    Self::new(log_prefix(id), dkvs, alive)
  }

  /// durably logs processed input `input`
  pub async fn append_input(&mut self, input: &[u64]) -> Result<(), Status> {
    self.append(encode(input).as_bytes()).await
  }

  /// starts this run's first chunk now, written empty. the repl reads chunks (and final-stage
  /// tasks) until the first missing one, so a task that hasn't output anything yet still has a
  /// chunk 0 and doesn't hide the tasks after it
  pub async fn open(&mut self) -> Result<(), Status> {
    if self.chunk.is_none() {
      let n = read_meta(&self.prefix, &self.dkvs, &self.alive).await?;
      self.start_chunk(n).await?;
      self.put(n).await?;
    }
    Ok(())
  }

  /// appends `entry`, returning once DKVS has it
  // TODO: batching (one put per append, rewriting the whole chunk, is slow); keep the flush
  //   interval well under upstream's 5s resend timeout
  pub async fn append(&mut self, entry: &[u8]) -> Result<(), Status> {
    let full = self.buf.len() + entry.len() > CHUNK_LIMIT;
    let n = match self.chunk {
      None => {
        let n = read_meta(&self.prefix, &self.dkvs, &self.alive).await?;
        self.start_chunk(n).await?
      }
      Some(n) if full => self.start_chunk(n + 1).await?,
      Some(n) => n,
    };
    self.buf.extend_from_slice(entry);
    self.put(n).await
  }

  async fn put(&self, n: u64) -> Result<(), Status> {
    let key = chunk_key(&self.prefix, n);
    self
      .dkvs
      .put(key.clone(), self.buf.clone().into(), &self.alive)
      .await
      .map_err(|e| Status::unavailable(format!("could not put {key}: {e}")))?;
    Ok(())
  }

  /// bumps meta to include chunk `n`, then makes `n` the (empty) current chunk
  async fn start_chunk(&mut self, n: u64) -> Result<u64, Status> {
    let key = meta_key(&self.prefix);
    self
      .dkvs
      .put(key.clone(), (n + 1).to_le_bytes().to_vec().into(), &self.alive)
      .await
      .map_err(|e| Status::unavailable(format!("could not put {key}: {e}")))?;
    self.chunk = Some(n);
    self.buf.clear();
    Ok(n)
  }
}
