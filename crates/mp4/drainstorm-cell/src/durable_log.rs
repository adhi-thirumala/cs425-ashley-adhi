//! per-drop durable log in DKVS, plus the batched writer the final stage's output also uses
//!
//! a value is at most 1MiB, so everything is stored as numbered batches, one DKVS key each,
//! written once and never rewritten:
//!   - `{id}#LOG#{n}`: what drop `id` has processed. per input, one `P\t<input>` line, then one
//!     `O\t<output>\t<key>\t<value>` line per output it sent on to the next stage (final-stage
//!     drops store their outputs as the job's result instead)
//!   - `{id}#ACK#{n}`: `A\t<output>` per output the next stage has acked
//!   - `{dkvs_dest_file}#{task}#{n}`: final-stage task `task`'s output lines
//!
//! ids are path segments joined by `.` (e.g. `17.0.2`); keys and values escape `\`, tab, and
//! newline. a batch never splits a line, so concatenating batches (the repl's dump_log and
//! final_stage_output) gives a readable file.
//!
//! batches count up from 0 with no gaps: readers stop at the first missing one. each run of a
//! drop appends after the batches already there, so it never overwrites what an earlier run (maybe
//! on another cell) wrote; only one run of a drop is alive at a time, and a cell waits for a dead
//! run's last flush before the drop restarts, so each log has one writer at a time.
//!
//! on restart, replay rebuilds the processed set (inputs to reject as duplicates) and resends the
//! logged outputs the next stage never acked: the log, not the old cell's memory, is what tracks
//! which tuples the next stage has processed.

use std::collections::HashSet;

use bytes::Bytes;
use dgroup_member::types::Member;
use dkvs_client::{Client, MAX_VALUE_SIZE};
use drainstorm_shared::{Tuple, TupleId};
use tokio::task::JoinSet;
use tonic::Status;
use uuid::Uuid;

/// batches fetched concurrently per DKVS round trip
const READ_WINDOW: u64 = 8;

pub fn log_prefix(id: &Uuid) -> String {
  format!("{id}#LOG")
}

pub fn ack_prefix(id: &Uuid) -> String {
  format!("{id}#ACK")
}

/// key prefix of final-stage task `task`'s output (the repl's final_stage_output reads it)
pub fn output_prefix(dest_file: &str, task: u64) -> String {
  format!("{dest_file}#{task}")
}

fn batch_key(prefix: &str, n: u64) -> String {
  format!("{prefix}#{n}")
}

fn encode_path(path: &[u64], out: &mut Vec<u8>) {
  for (i, segment) in path.iter().enumerate() {
    if i > 0 {
      out.push(b'.');
    }
    out.extend_from_slice(segment.to_string().as_bytes());
  }
}

fn decode_path(text: &[u8]) -> Option<Vec<u64>> {
  std::str::from_utf8(text)
    .ok()?
    .split('.')
    .map(|s| s.parse().ok())
    .collect()
}

fn escape(bytes: &[u8], out: &mut Vec<u8>) {
  for &b in bytes {
    match b {
      b'\\' => out.extend_from_slice(b"\\\\"),
      b'\t' => out.extend_from_slice(b"\\t"),
      b'\n' => out.extend_from_slice(b"\\n"),
      b => out.push(b),
    }
  }
}

fn unescape(text: &[u8]) -> Option<Vec<u8>> {
  let mut out = Vec::with_capacity(text.len());
  let mut bytes = text.iter();
  while let Some(&b) = bytes.next() {
    out.push(match b {
      b'\\' => match bytes.next()? {
        b'\\' => b'\\',
        b't' => b'\t',
        b'n' => b'\n',
        _ => return None,
      },
      b => b,
    });
  }
  Some(out)
}

/// appends the log lines for one processed input and the outputs it sent on
pub fn encode_processed(input: &[u64], outputs: &[Tuple], out: &mut Vec<u8>) {
  out.extend_from_slice(b"P\t");
  encode_path(input, out);
  out.push(b'\n');
  for t in outputs {
    out.extend_from_slice(b"O\t");
    encode_path(t.id.as_ref().map_or(&[][..], |id| &id.path), out);
    out.push(b'\t');
    escape(t.key.as_bytes(), out);
    out.push(b'\t');
    escape(&t.value, out);
    out.push(b'\n');
  }
}

/// appends the log line for an output the next stage acked
pub fn encode_acked(output: &[u64], out: &mut Vec<u8>) {
  out.extend_from_slice(b"A\t");
  encode_path(output, out);
  out.push(b'\n');
}

/// a drop's state rebuilt from its log
#[derive(Default, Debug)]
pub struct Replayed {
  /// inputs it has processed (and acked upstream)
  pub done: HashSet<Vec<u64>>,
  /// outputs it sent on that the next stage hasn't acked, to resend
  pub unacked: Vec<Tuple>,
  /// `{id}#LOG` batches already written; this run's first batch goes after them
  pub log_batches: u64,
}

impl Replayed {
  fn parse(log: &[Bytes], acks: &[Bytes]) -> Result<Self, Status> {
    let bad = |line: &[u8]| Status::data_loss(format!("bad log line {:?}", String::from_utf8_lossy(line)));
    let mut acked = HashSet::new();
    for line in acks.iter().flat_map(|b| b.split(|&c| c == b'\n')).filter(|l| !l.is_empty()) {
      let path = line.strip_prefix(b"A\t").and_then(decode_path).ok_or_else(|| bad(line))?;
      acked.insert(path);
    }
    let mut replayed = Self {
      log_batches: log.len() as u64,
      ..Self::default()
    };
    for line in log.iter().flat_map(|b| b.split(|&c| c == b'\n')).filter(|l| !l.is_empty()) {
      let mut parts = line.split(|&c| c == b'\t');
      match (parts.next(), parts.next(), parts.next(), parts.next(), parts.next()) {
        (Some(b"P"), Some(input), None, None, None) => {
          replayed.done.insert(decode_path(input).ok_or_else(|| bad(line))?);
        }
        (Some(b"O"), Some(output), Some(key), Some(value), None) => {
          let path = decode_path(output).ok_or_else(|| bad(line))?;
          if acked.contains(&path) {
            continue;
          }
          let key = unescape(key).and_then(|k| String::from_utf8(k).ok());
          let value = unescape(value);
          let (Some(key), Some(value)) = (key, value) else {
            return Err(bad(line));
          };
          replayed.unacked.push(Tuple {
            id: Some(TupleId { path }),
            key,
            value,
          });
        }
        _ => return Err(bad(line)),
      }
    }
    Ok(replayed)
  }
}

/// reads batches `{prefix}#0, #1, ...` up to the first missing one
pub async fn read_batches(prefix: &str, dkvs: &Client, alive: &[Member]) -> Result<Vec<Bytes>, Status> {
  let mut batches = Vec::new();
  for start in (0..).step_by(READ_WINDOW as usize) {
    let mut window = (start..start + READ_WINDOW)
      .map(|n| {
        let (dkvs, alive, key) = (dkvs.clone(), alive.to_vec(), batch_key(prefix, n));
        async move {
          dkvs
            .get(key.clone(), &alive)
            .await
            .map(|entry| (n, entry))
            .map_err(|e| Status::unavailable(format!("could not get {key}: {e}")))
        }
      })
      .collect::<JoinSet<_>>()
      .join_all()
      .await
      .into_iter()
      .collect::<Result<Vec<_>, _>>()?;
    // join_all yields in completion order
    window.sort_unstable_by_key(|&(n, _)| n);
    let before = batches.len();
    batches.extend(window.into_iter().map_while(|(_, entry)| entry.map(|e| e.value)));
    if batches.len() - before < READ_WINDOW as usize {
      break;
    }
  }
  Ok(batches)
}

pub async fn replay_log(id: &Uuid, dkvs: &Client, alive: &[Member]) -> Result<Replayed, Status> {
  let log = read_batches(&log_prefix(id), dkvs, alive).await?;
  let acks = read_batches(&ack_prefix(id), dkvs, alive).await?;
  Replayed::parse(&log, &acks)
}

/// writes numbered batches under `prefix`, each its own DKVS key, after any already there
pub struct BatchWriter {
  prefix: String,
  dkvs: Client,
  alive: Vec<Member>,
  /// next batch number; None until found (on the first write or open)
  next: Option<u64>,
}

impl BatchWriter {
  /// `next`: the number of batches already under `prefix`, if known (e.g. from a replay);
  /// otherwise they are counted on first use
  pub fn new(prefix: String, dkvs: Client, alive: &[Member], next: Option<u64>) -> Self {
    Self {
      prefix,
      dkvs,
      alive: alive.to_vec(),
      next,
    }
  }

  async fn next(&mut self) -> Result<u64, Status> {
    match self.next {
      Some(n) => Ok(n),
      None => {
        let n = read_batches(&self.prefix, &self.dkvs, &self.alive).await?.len() as u64;
        self.next = Some(n);
        Ok(n)
      }
    }
  }

  /// writes an empty batch now. the repl reads final-stage tasks until the first with no batch,
  /// so a task that hasn't output anything yet must not hide the tasks after it
  pub async fn open(&mut self) -> Result<(), Status> {
    let n = self.next().await?;
    self.put(n, Bytes::new()).await
  }

  /// writes `lines` (whole `\n`-terminated lines), as several batches if over the value limit,
  /// returning once DKVS has all of them
  pub async fn write(&mut self, lines: &[u8]) -> Result<(), Status> {
    let mut rest = lines;
    while !rest.is_empty() {
      let cut = if rest.len() <= MAX_VALUE_SIZE {
        rest.len()
      } else {
        rest[..MAX_VALUE_SIZE]
          .iter()
          .rposition(|&b| b == b'\n')
          .map(|i| i + 1)
          .ok_or_else(|| Status::invalid_argument("a single log line is over the 1MiB value limit"))?
      };
      let n = self.next().await?;
      self.put(n, Bytes::copy_from_slice(&rest[..cut])).await?;
      rest = &rest[cut..];
    }
    Ok(())
  }

  async fn put(&mut self, n: u64, value: Bytes) -> Result<(), Status> {
    let key = batch_key(&self.prefix, n);
    self
      .dkvs
      .put(key.clone(), value, &self.alive)
      .await
      .map_err(|e| Status::unavailable(format!("could not put {key}: {e}")))?;
    self.next = Some(n + 1);
    Ok(())
  }
}

#[cfg(test)]
mod tests {
  use super::*;

  fn tuple(path: &[u64], key: &str, value: &[u8]) -> Tuple {
    Tuple {
      id: Some(TupleId { path: path.to_vec() }),
      key: key.to_owned(),
      value: value.to_vec(),
    }
  }

  #[test]
  fn replay_rebuilds_done_and_unacked() {
    let outputs = [
      tuple(&[3, 0], "k\t1", b"a,\"b\"\nc\\d"),
      tuple(&[3, 1], "k2", b""),
    ];
    let mut log = Vec::new();
    encode_processed(&[3], &outputs, &mut log);
    encode_processed(&[4], &[], &mut log);
    let mut acks = Vec::new();
    encode_acked(&[3, 1], &mut acks);

    // split across batches at a line boundary, as BatchWriter does
    let cut = log.iter().position(|&b| b == b'\n').unwrap() + 1;
    let log = [Bytes::copy_from_slice(&log[..cut]), Bytes::copy_from_slice(&log[cut..])];
    let replayed = Replayed::parse(&log, &[acks.into()]).unwrap();

    assert_eq!(replayed.done, HashSet::from([vec![3], vec![4]]));
    assert_eq!(replayed.unacked, [outputs[0].clone()]);
    assert_eq!(replayed.log_batches, 2);
  }

  #[test]
  fn rejects_garbage() {
    assert!(Replayed::parse(&[Bytes::from_static(b"X\t1\n")], &[]).is_err());
    assert!(Replayed::parse(&[Bytes::from_static(b"P\t1.x\n")], &[]).is_err());
  }
}
