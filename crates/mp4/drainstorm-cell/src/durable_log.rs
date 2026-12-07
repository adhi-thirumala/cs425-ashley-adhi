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
use drainstorm_shared::{
  Tuple,
  tid::{MAX_PARTS, Tid},
};
use tokio::task::JoinSet;
use tonic::Status;
use uuid::Uuid;

/// batches fetched concurrently per DKVS round trip
const READ_WINDOW: u64 = 8;

/// max comma-separated tid/range items per compact `P\t` or `A\t` line
const ITEMS_PER_LINE: usize = 64;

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

fn decode_tid(text: &[u8]) -> Option<Tid> {
  Tid::from_dotted(text)
}

fn write_tid_dotted(tid: &Tid, out: &mut Vec<u8>) {
  let mut buf = itoa::Buffer::new();
  for (i, &part) in tid.parts().iter().enumerate() {
    if i > 0 {
      out.push(b'.');
    }
    out.extend_from_slice(buf.format(part).as_bytes());
  }
}

fn escape(mut rest: &[u8], out: &mut Vec<u8>) {
  while let Some(i) = memchr::memchr3(b'\\', b'\t', b'\n', rest) {
    out.extend_from_slice(&rest[..i]);
    let esc: &[u8] = match rest[i] {
      b'\\' => b"\\\\",
      b'\t' => b"\\t",
      b'\n' => b"\\n",
      _ => unreachable!(),
    };
    out.extend_from_slice(esc);
    rest = &rest[i + 1..];
  }
  out.extend_from_slice(rest);
}

fn unescape(mut rest: &[u8]) -> Option<Vec<u8>> {
  let mut out = Vec::with_capacity(rest.len());
  while let Some(i) = memchr::memchr(b'\\', rest) {
    out.extend_from_slice(&rest[..i]);
    let next = *rest.get(i + 1)?;
    out.push(match next {
      b'\\' => b'\\',
      b't' => b'\t',
      b'n' => b'\n',
      _ => return None,
    });
    rest = &rest[i + 2..];
  }
  out.extend_from_slice(rest);
  Some(out)
}

/// appends a single `O\t<tid>\t<escaped_key>\t<escaped_value>\n` line
pub fn encode_output_raw(out_tid: &Tid, key: &[u8], value: &[u8], out: &mut Vec<u8>) {
  out.extend_from_slice(b"O\t");
  write_tid_dotted(out_tid, out);
  out.push(b'\t');
  escape(key, out);
  out.push(b'\t');
  escape(value, out);
  out.push(b'\n');
}

/// appends the log lines for one processed input and the outputs it sent on
pub fn encode_processed(input: &Tid, outputs: &[Tuple], out: &mut Vec<u8>) {
  out.extend_from_slice(b"P\t");
  write_tid_dotted(input, out);
  out.push(b'\n');
  for t in outputs {
    if let Some(id) = Tid::from_wire(&t.id) {
      encode_output_raw(&id, &t.key, &t.value, out);
    } else {
      out.extend_from_slice(b"O\t\t");
      escape(&t.key, out);
      out.push(b'\t');
      escape(&t.value, out);
      out.push(b'\n');
    }
  }
}

/// appends a compact `P\t<first>-<last>\n` (or `P\t<first>\n` if equal) line for a contiguous
/// range of 1-part source line ids
#[allow(dead_code)]
pub fn encode_processed_range(first_line: u64, last_line_inclusive: u64, out: &mut Vec<u8>) {
  if first_line > last_line_inclusive {
    return;
  }
  let mut buf = itoa::Buffer::new();
  out.extend_from_slice(b"P\t");
  out.extend_from_slice(buf.format(first_line).as_bytes());
  if last_line_inclusive > first_line {
    out.push(b'-');
    out.extend_from_slice(buf.format(last_line_inclusive).as_bytes());
  }
  out.push(b'\n');
}

/// collapses consecutive runs (same `parts[..len-1]`, `prev_last + 1 == cur_last`) into `lo-hi`
/// ranges and packs up to `ITEMS_PER_LINE` comma-separated items per `{prefix}...\n` line
fn encode_tid_runs(prefix: &[u8], tids: &[Tid], out: &mut Vec<u8>) {
  let Some(&first) = tids.first() else {
    return;
  };
  let mut buf = itoa::Buffer::new();
  let mut items_on_line = 0usize;

  let mut emit = |start: Tid, end_last: u64, out: &mut Vec<u8>| {
    if items_on_line == 0 {
      out.extend_from_slice(prefix);
    } else {
      out.push(b',');
    }
    write_tid_dotted(&start, out);
    let start_last = *start.parts().last().unwrap();
    if end_last > start_last {
      out.push(b'-');
      out.extend_from_slice(buf.format(end_last).as_bytes());
    }
    items_on_line += 1;
    if items_on_line == ITEMS_PER_LINE {
      out.push(b'\n');
      items_on_line = 0;
    }
  };

  let mut run_start = first;
  let mut run_end_last = *first.parts().last().unwrap();
  for &tid in &tids[1..] {
    let start_parts = run_start.parts();
    let cur_parts = tid.parts();
    let cur_last = *cur_parts.last().unwrap();
    let extends = cur_parts.len() == start_parts.len()
      && cur_parts[..cur_parts.len() - 1] == start_parts[..start_parts.len() - 1]
      && run_end_last.checked_add(1) == Some(cur_last);
    if extends {
      run_end_last = cur_last;
    } else {
      emit(run_start, run_end_last, out);
      run_start = tid;
      run_end_last = cur_last;
    }
  }
  emit(run_start, run_end_last, out);
  if items_on_line > 0 {
    out.push(b'\n');
  }
}

/// appends compact `P\t...\n` lines for a slice of processed input tids
#[allow(dead_code)]
pub fn encode_processed_tids(tids: &[Tid], out: &mut Vec<u8>) {
  encode_tid_runs(b"P\t", tids, out);
}

/// appends the log line for an output the next stage acked
pub fn encode_acked(output: &Tid, out: &mut Vec<u8>) {
  out.extend_from_slice(b"A\t");
  write_tid_dotted(output, out);
  out.push(b'\n');
}

/// sorts `tids` by path segments, deduplicates adjacent identical tids, collapses consecutive runs
/// into ranges, and packs up to `ITEMS_PER_LINE` items per `A\t...\n` line
#[allow(dead_code)]
pub fn encode_acked_batch(tids: &mut [Tid], out: &mut Vec<u8>) {
  if tids.is_empty() {
    return;
  }
  tids.sort_unstable_by(|a, b| a.parts().cmp(b.parts()));
  let mut unique = 1usize;
  for i in 1..tids.len() {
    if tids[i] != tids[unique - 1] {
      tids[unique] = tids[i];
      unique += 1;
    }
  }
  encode_tid_runs(b"A\t", &tids[..unique], out);
}

fn parse_tid_items(items: &[u8], out: &mut HashSet<Tid>) -> Option<()> {
  if items.is_empty() {
    return None;
  }
  for item in items.split(|&b| b == b',') {
    if item.is_empty() {
      return None;
    }
    if let Some(dash) = memchr::memchr(b'-', item) {
      let lo_tid = decode_tid(&item[..dash])?;
      let hi_bytes = &item[dash + 1..];
      if hi_bytes.is_empty() || !hi_bytes.iter().all(|b| b.is_ascii_digit()) {
        return None;
      }
      let hi: u64 = std::str::from_utf8(hi_bytes).ok()?.parse().ok()?;
      let lo_parts = lo_tid.parts();
      let len = lo_parts.len();
      let mut parts = [0u64; MAX_PARTS];
      parts[..len].copy_from_slice(lo_parts);
      let lo = parts[len - 1];
      if hi < lo {
        return None;
      }
      for v in lo..=hi {
        parts[len - 1] = v;
        out.insert(Tid::from_parts(&parts[..len])?);
      }
    } else {
      out.insert(decode_tid(item)?);
    }
  }
  Some(())
}

/// a drop's state rebuilt from its log
#[derive(Default, Debug)]
pub struct Replayed {
  /// inputs it has processed (and acked upstream)
  pub done: HashSet<Tid>,
  /// outputs it sent on that the next stage hasn't acked, to resend
  pub unacked: Vec<Tuple>,
  /// `{id}#LOG` batches already written; this run's first batch goes after them
  pub log_batches: u64,
}

impl Replayed {
  pub fn parse(log: &[Bytes], acks: &[Bytes]) -> Result<Self, Status> {
    let bad = |line: &[u8]| Status::data_loss(format!("bad log line {:?}", String::from_utf8_lossy(line)));
    let mut acked = HashSet::new();
    for line in acks.iter().flat_map(|b| b.split(|&c| c == b'\n')).filter(|l| !l.is_empty()) {
      let items = line.strip_prefix(b"A\t").ok_or_else(|| bad(line))?;
      parse_tid_items(items, &mut acked).ok_or_else(|| bad(line))?;
    }
    let mut replayed = Self {
      log_batches: log.len() as u64,
      ..Self::default()
    };
    for line in log.iter().flat_map(|b| b.split(|&c| c == b'\n')).filter(|l| !l.is_empty()) {
      let mut parts = line.split(|&c| c == b'\t');
      match (parts.next(), parts.next(), parts.next(), parts.next(), parts.next()) {
        (Some(b"P"), Some(items), None, None, None) => {
          parse_tid_items(items, &mut replayed.done).ok_or_else(|| bad(line))?;
        }
        (Some(b"O"), Some(output), Some(key), Some(value), None) => {
          let tid = decode_tid(output).ok_or_else(|| bad(line))?;
          if acked.contains(&tid) {
            continue;
          }
          let (Some(key), Some(value)) = (unescape(key), unescape(value)) else {
            return Err(bad(line));
          };
          replayed.unacked.push(Tuple {
            id: tid.to_wire(),
            key: key.into(),
            value: value.into(),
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
  /// returning once DKVS has all of them, slicing `lines` without copying
  pub async fn write_bytes(&mut self, mut rest: Bytes) -> Result<(), Status> {
    while !rest.is_empty() {
      let cut = if rest.len() <= MAX_VALUE_SIZE {
        rest.len()
      } else {
        memchr::memrchr(b'\n', &rest[..MAX_VALUE_SIZE])
          .map(|i| i + 1)
          .ok_or_else(|| Status::invalid_argument("a single log line is over the 1MiB value limit"))?
      };
      let n = self.next().await?;
      let chunk = if cut == rest.len() {
        std::mem::take(&mut rest)
      } else {
        let chunk = rest.slice(..cut);
        rest = rest.slice(cut..);
        chunk
      };
      self.put(n, chunk).await?;
    }
    Ok(())
  }

  /// every batch key is new and has this writer as its only writer, so it is written in one
  /// quorum round trip (put_new), without Strong's read of the current version
  async fn put(&mut self, n: u64, value: Bytes) -> Result<(), Status> {
    let key = batch_key(&self.prefix, n);
    self
      .dkvs
      .put_new(key.clone(), value, &self.alive)
      .await
      .map_err(|e| Status::unavailable(format!("could not put {key}: {e}")))?;
    self.next = Some(n + 1);
    Ok(())
  }
}

#[cfg(test)]
mod tests {
  use super::*;

  fn tid(parts: &[u64]) -> Tid {
    Tid::from_parts(parts).unwrap()
  }

  fn tuple(path: &[u64], key: &str, value: &[u8]) -> Tuple {
    Tuple {
      id: tid(path).to_wire(),
      key: Bytes::copy_from_slice(key.as_bytes()),
      value: Bytes::copy_from_slice(value),
    }
  }

  #[test]
  fn replay_rebuilds_done_and_unacked() {
    let outputs = [
      tuple(&[3, 0], "k\t1", b"a,\"b\"\nc\\d"),
      tuple(&[3, 1], "k2", b""),
    ];
    let mut log = Vec::new();
    encode_processed(&tid(&[3]), &outputs, &mut log);
    encode_processed(&tid(&[4]), &[], &mut log);
    let mut acks = Vec::new();
    encode_acked(&tid(&[3, 1]), &mut acks);

    // split across batches at a line boundary, as BatchWriter does
    let cut = log.iter().position(|&b| b == b'\n').unwrap() + 1;
    let log = [Bytes::copy_from_slice(&log[..cut]), Bytes::copy_from_slice(&log[cut..])];
    let replayed = Replayed::parse(&log, &[acks.into()]).unwrap();

    assert_eq!(replayed.done, HashSet::from([tid(&[3]), tid(&[4])]));
    assert_eq!(replayed.unacked, [outputs[0].clone()]);
    assert_eq!(replayed.log_batches, 2);
  }

  #[test]
  fn encode_processed_range_round_trip() {
    let mut log = Vec::new();
    encode_processed_range(1000, 1005, &mut log);
    encode_processed_range(42, 42, &mut log);
    assert_eq!(log, b"P\t1000-1005\nP\t42\n");

    let replayed = Replayed::parse(&[Bytes::from(log)], &[]).unwrap();
    let expected: HashSet<Tid> = (1000..=1005).chain([42]).map(|i| tid(&[i])).collect();
    assert_eq!(replayed.done, expected);
  }

  #[test]
  fn encode_processed_tids_runs_gaps_and_multipart() {
    let mut tids = vec![
      tid(&[10]),
      tid(&[11]),
      tid(&[12]),
      tid(&[25]),
      tid(&[30]),
      tid(&[31]),
      tid(&[17, 0]),
      tid(&[17, 1]),
      tid(&[17, 2]),
      tid(&[17, 5]),
      tid(&[18, 0]),
      tid(&[18, 0, 1]),
      tid(&[18, 0, 2]),
    ];
    let mut log = Vec::new();
    encode_processed_tids(&tids, &mut log);
    assert_eq!(log, b"P\t10-12,25,30-31,17.0-2,17.5,18.0,18.0.1-2\n");

    let replayed = Replayed::parse(&[Bytes::from(log)], &[]).unwrap();
    let expected: HashSet<Tid> = tids.drain(..).collect();
    assert_eq!(replayed.done, expected);

    // verify wrapping at ITEMS_PER_LINE (64) items per line
    let scattered: Vec<Tid> = (0..70).map(|i| tid(&[i * 2])).collect();
    let mut multi_line = Vec::new();
    encode_processed_tids(&scattered, &mut multi_line);
    let lines: Vec<&[u8]> = multi_line.split(|&b| b == b'\n').filter(|l| !l.is_empty()).collect();
    assert_eq!(lines.len(), 2);
    assert_eq!(lines[0].split(|&b| b == b',').count(), ITEMS_PER_LINE);
    assert_eq!(lines[1].split(|&b| b == b',').count(), 6);
    let replayed = Replayed::parse(&[Bytes::from(multi_line)], &[]).unwrap();
    assert_eq!(replayed.done, scattered.into_iter().collect());
  }

  #[test]
  fn encode_acked_batch_sorts_dedups_and_collapses_ranges() {
    // interleaved outputs from two streams plus duplicates
    let mut acked = vec![
      tid(&[3]),
      tid(&[1]),
      tid(&[0]),
      tid(&[2]),
      tid(&[2]),
      tid(&[5]),
      tid(&[4]),
      tid(&[1]),
    ];
    let mut ack_log = Vec::new();
    encode_acked_batch(&mut acked, &mut ack_log);
    assert_eq!(ack_log, b"A\t0-5\n");

    // multi-part interleaved + duplicates across prefixes
    let mut multi = vec![
      tid(&[7, 2]),
      tid(&[7, 0]),
      tid(&[8, 1]),
      tid(&[7, 1]),
      tid(&[8, 0]),
      tid(&[7, 2]),
    ];
    let mut multi_ack_log = Vec::new();
    encode_acked_batch(&mut multi, &mut multi_ack_log);
    assert_eq!(multi_ack_log, b"A\t7.0-2,8.0-1\n");

    // verify Replayed::parse filters all acked outputs
    let mut log = Vec::new();
    for t in [
      tuple(&[7, 0], "k", b"v0"),
      tuple(&[7, 1], "k", b"v1"),
      tuple(&[7, 2], "k", b"v2"),
      tuple(&[8, 0], "k", b"v3"),
      tuple(&[8, 1], "k", b"v4"),
      tuple(&[8, 2], "k", b"still-unacked"),
    ] {
      encode_output_raw(&Tid::from_wire(&t.id).unwrap(), &t.key, &t.value, &mut log);
    }
    let replayed = Replayed::parse(&[Bytes::from(log)], &[Bytes::from(multi_ack_log)]).unwrap();
    assert_eq!(replayed.unacked, [tuple(&[8, 2], "k", b"still-unacked")]);
  }

  #[test]
  fn encode_output_raw_escapes_special_chars() {
    let mut log = Vec::new();
    let key = b"a\\b\tc\nd";
    let value = b"\t\\line1\nline2\\\t\n";
    encode_output_raw(&tid(&[17, 0, 2]), key, value, &mut log);
    assert_eq!(
      log,
      b"O\t17.0.2\ta\\\\b\\tc\\nd\t\\t\\\\line1\\nline2\\\\\\t\\n\n"
    );

    let replayed = Replayed::parse(&[Bytes::from(log)], &[]).unwrap();
    assert_eq!(
      replayed.unacked,
      [Tuple {
        id: tid(&[17, 0, 2]).to_wire(),
        key: Bytes::from_static(key),
        value: Bytes::from_static(value),
      }]
    );
  }

  #[test]
  fn legacy_single_entry_lines_parse_identically() {
    let log = Bytes::from_static(
      b"P\t17.0.2\nO\t17.0.2.0\tk0\tv0\nO\t17.0.2.1\tk1\tv1\nP\t18\n",
    );
    let acks = Bytes::from_static(b"A\t17.0.2.0\n");
    let replayed = Replayed::parse(&[log], &[acks]).unwrap();
    assert_eq!(replayed.done, HashSet::from([tid(&[17, 0, 2]), tid(&[18])]));
    assert_eq!(replayed.unacked, [tuple(&[17, 0, 2, 1], "k1", b"v1")]);
  }

  #[test]
  fn rejects_garbage_and_malformed_ranges() {
    assert!(Replayed::parse(&[Bytes::from_static(b"X\t1\n")], &[]).is_err());
    assert!(Replayed::parse(&[Bytes::from_static(b"P\t1.x\n")], &[]).is_err());
    assert!(Replayed::parse(&[Bytes::from_static(b"P\t10-5\n")], &[]).is_err());
    assert!(Replayed::parse(&[Bytes::from_static(b"P\t10-\n")], &[]).is_err());
    assert!(Replayed::parse(&[Bytes::from_static(b"P\t1.x-2\n")], &[]).is_err());
    assert!(Replayed::parse(&[Bytes::from_static(b"P\t\n")], &[]).is_err());
    assert!(Replayed::parse(&[Bytes::from_static(b"P\t10,,11\n")], &[]).is_err());
    assert!(Replayed::parse(&[Bytes::from_static(b"P\t10-12-14\n")], &[]).is_err());
    assert!(Replayed::parse(&[Bytes::from_static(b"P\t10-+12\n")], &[]).is_err());
    assert!(Replayed::parse(&[], &[Bytes::from_static(b"A\t\n")]).is_err());
    assert!(Replayed::parse(&[], &[Bytes::from_static(b"A\t10-5\n")]).is_err());
    assert!(Replayed::parse(&[], &[Bytes::from_static(b"A\t10-\n")]).is_err());
    assert!(Replayed::parse(&[], &[Bytes::from_static(b"A\t1.x-2\n")]).is_err());
  }
}
