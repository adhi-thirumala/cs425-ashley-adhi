//! audit trails (spec: "Audit Trail"): one local file per task creation (cells) and per RainStorm
//! run (the eye), never overwritten, one line per event, each starting with an ISO timestamp from
//! the local clock

use std::{
  fmt::Display,
  fs::OpenOptions,
  io::{self, Write},
  path::{Path, PathBuf},
  sync::mpsc::{self, SyncSender},
  thread::JoinHandle,
};

use chrono::{DateTime, Datelike, FixedOffset, Local, Timelike};

use crate::tid::Tid;

const AUDIT_DIR: &str = "audit";
const CHANNEL_CAP: usize = 256;

enum AuditMsg {
  Write(Vec<u8>),
  WriteWith(Box<dyn FnOnce(&mut Vec<u8>) + Send>),
  Flush(SyncSender<()>),
}

pub struct Audit {
  path: PathBuf,
  tx: Option<SyncSender<AuditMsg>>,
  handle: Option<JoinHandle<()>>,
}

impl Audit {
  /// `audit/<name>_<start time>.log` in the working directory. `create_new`, so an existing
  /// file is never reused; on a name clash (same name, same millisecond) a counter is added
  pub fn create(name: &str) -> io::Result<Self> {
    std::fs::create_dir_all(AUDIT_DIR)?;
    let dir = std::env::current_dir()?.join(AUDIT_DIR);
    let stamp = Local::now().format("%Y%m%dT%H%M%S%.3f");
    for n in 0u32.. {
      let name = match n {
        0 => format!("{name}_{stamp}.log"),
        n => format!("{name}_{stamp}_{n}.log"),
      };
      let path = dir.join(name);
      match OpenOptions::new().append(true).create_new(true).open(&path) {
        Ok(mut file) => {
          let (tx, rx) = mpsc::sync_channel::<AuditMsg>(CHANNEL_CAP);
          let thread_path = path.clone();
          let handle = std::thread::Builder::new()
            .name("audit-writer".into())
            .spawn(move || {
              let mut scratch = Vec::with_capacity(256 * 1024);
              while let Ok(msg) = rx.recv() {
                match msg {
                  AuditMsg::Write(buf) => {
                    if !buf.is_empty()
                      && let Err(e) = file.write_all(&buf)
                    {
                      tracing::warn!("failed to write audit trail {}: {e}", thread_path.display());
                    }
                  }
                  AuditMsg::WriteWith(f) => {
                    scratch.clear();
                    f(&mut scratch);
                    if !scratch.is_empty()
                      && let Err(e) = file.write_all(&scratch)
                    {
                      tracing::warn!("failed to write audit trail {}: {e}", thread_path.display());
                    }
                  }
                  AuditMsg::Flush(ack) => {
                    let _ = file.flush();
                    let _ = ack.send(());
                  }
                }
              }
              let _ = file.flush();
            })?;
          return Ok(Self {
            path,
            tx: Some(tx),
            handle: Some(handle),
          });
        }
        Err(e) if e.kind() == io::ErrorKind::AlreadyExists => continue,
        Err(e) => return Err(e),
      }
    }
    unreachable!()
  }

  pub fn path(&self) -> &Path {
    &self.path
  }

  /// Synchronously waits until all previously queued writes have been written to the file.
  pub fn flush(&self) {
    if let Some(tx) = &self.tx {
      let (ack_tx, ack_rx) = mpsc::sync_channel(1);
      if tx.send(AuditMsg::Flush(ack_tx)).is_ok() {
        let _ = ack_rx.recv();
      }
    }
  }

  /// Queues a pre-formatted batch of raw bytes for asynchronous writing. No-op if empty.
  #[inline]
  pub fn write_raw_batch(&self, buf: Vec<u8>) {
    if buf.is_empty() {
      return;
    }
    if let Some(tx) = &self.tx {
      let _ = tx.send(AuditMsg::Write(buf));
    }
  }

  /// Offloads both formatting and disk writing onto the background audit thread, reusing its
  /// persistent scratch buffer across batches (zero per-batch Vec allocation on Tokio workers).
  #[inline]
  pub fn write_with(&self, f: impl FnOnce(&mut Vec<u8>) + Send + 'static) {
    if let Some(tx) = &self.tx {
      let _ = tx.send(AuditMsg::WriteWith(Box::new(f)));
    }
  }

  /// appends `<ISO timestamp> <msg>`. a failed write is only traced: auditing must never stop
  /// the task
  pub fn log(&self, msg: impl Display) {
    self.log_all(std::iter::once(msg));
  }

  /// appends one `<ISO timestamp> <msg>` line per message, all with the same timestamp, in a
  /// single write (e.g. every output of a batch: one syscall instead of one per tuple)
  pub fn log_all<M: Display>(&self, msgs: impl IntoIterator<Item = M>) {
    let mut stamp = Vec::with_capacity(32);
    format_timestamp(&mut stamp);
    let mut buf = Vec::new();
    for msg in msgs {
      buf.extend_from_slice(&stamp);
      buf.push(b' ');
      let _ = writeln!(buf, "{msg}");
    }
    if !buf.is_empty() {
      self.write_raw_batch(buf);
    }
  }
}

impl Drop for Audit {
  fn drop(&mut self) {
    self.tx.take();
    if let Some(handle) = self.handle.take() {
      let _ = handle.join();
    }
  }
}

#[inline]
fn push_2(out: &mut Vec<u8>, v: u32) {
  out.push(b'0' + (v / 10) as u8);
  out.push(b'0' + (v % 10) as u8);
}

#[inline]
fn push_3(out: &mut Vec<u8>, v: u32) {
  out.push(b'0' + (v / 100) as u8);
  out.push(b'0' + ((v / 10) % 10) as u8);
  out.push(b'0' + (v % 10) as u8);
}

fn format_timestamp_fixed(dt: &DateTime<FixedOffset>, out: &mut Vec<u8>) {
  let year = dt.year();
  out.reserve(29);
  if (0..=9999).contains(&year) {
    let y = year as u32;
    out.push(b'0' + (y / 1000) as u8);
    out.push(b'0' + ((y / 100) % 10) as u8);
    out.push(b'0' + ((y / 10) % 10) as u8);
    out.push(b'0' + (y % 10) as u8);
  } else {
    let mut ibuf = itoa::Buffer::new();
    out.extend_from_slice(ibuf.format(year).as_bytes());
  }
  out.push(b'-');
  push_2(out, dt.month());
  out.push(b'-');
  push_2(out, dt.day());
  out.push(b'T');
  push_2(out, dt.hour());
  out.push(b':');
  push_2(out, dt.minute());
  out.push(b':');
  let ns = dt.nanosecond();
  let sec = dt.second() + u32::from(ns >= 1_000_000_000);
  let ms = (ns % 1_000_000_000) / 1_000_000;
  push_2(out, sec);
  out.push(b'.');
  push_3(out, ms);
  let off = dt.offset().local_minus_utc();
  let abs = if off < 0 {
    out.push(b'-');
    (-off) as u32
  } else {
    out.push(b'+');
    off as u32
  };
  push_2(out, abs / 3600);
  out.push(b':');
  push_2(out, (abs % 3600) / 60);
}

/// Appends current local time formatted as `YYYY-MM-DDTHH:MM:SS.mmm±HH:MM` (identical to
/// `Local::now().to_rfc3339_opts(SecondsFormat::Millis, false)`) without allocating a `String`.
#[inline]
pub fn format_timestamp(out: &mut Vec<u8>) {
  format_timestamp_fixed(&Local::now().fixed_offset(), out);
}

/// Appends one output audit line directly into `out`:
/// `{stamp} output [out_tid] key="{escaped_key}" value={value} (from input [in_tid])\n`
#[inline]
pub fn write_output_line(
  out: &mut Vec<u8>,
  stamp: &[u8],
  out_tid: &Tid,
  key: &[u8],
  value: &[u8],
  in_tid: &Tid,
) {
  out.extend_from_slice(stamp);
  out.extend_from_slice(b" output ");
  out_tid.write_bracketed(out);
  out.extend_from_slice(b" key=\"");
  if memchr::memchr2(b'"', b'\\', key).is_none() {
    out.extend_from_slice(key);
  } else {
    for &b in key {
      match b {
        b'"' => out.extend_from_slice(b"\\\""),
        b'\\' => out.extend_from_slice(b"\\\\"),
        _ => out.push(b),
      }
    }
  }
  out.extend_from_slice(b"\" value=");
  out.extend_from_slice(value);
  out.extend_from_slice(b" (from input ");
  in_tid.write_bracketed(out);
  out.extend_from_slice(b")\n");
}

#[cfg(test)]
mod tests {
  use chrono::{SecondsFormat, TimeZone};

  use super::*;

  #[test]
  fn audit_is_send_and_sync() {
    fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<Audit>();
  }

  #[test]
  fn format_timestamp_matches_chrono_rfc3339() {
    let cases = [
      FixedOffset::west_opt(5 * 3600)
        .unwrap()
        .with_ymd_and_hms(2026, 4, 7, 9, 5, 3)
        .unwrap()
        .with_nanosecond(42_987_654)
        .unwrap(),
      FixedOffset::east_opt(5 * 3600 + 30 * 60)
        .unwrap()
        .with_ymd_and_hms(2025, 12, 31, 23, 59, 59)
        .unwrap()
        .with_nanosecond(999_000_000)
        .unwrap(),
      FixedOffset::east_opt(0)
        .unwrap()
        .with_ymd_and_hms(2024, 1, 1, 0, 0, 0)
        .unwrap()
        .with_nanosecond(0)
        .unwrap(),
    ];
    for dt in cases {
      let mut out = Vec::new();
      format_timestamp_fixed(&dt, &mut out);
      let expected = dt.to_rfc3339_opts(SecondsFormat::Millis, false);
      assert_eq!(std::str::from_utf8(&out).unwrap(), expected);
    }

    let mut live = Vec::new();
    format_timestamp(&mut live);
    assert_eq!(live.len(), 29);
  }

  #[test]
  fn write_output_line_plain_and_escaped() {
    let stamp = b"2026-04-07T09:05:03.042-05:00";
    let out_tid = Tid::from_parts(&[17, 0, 2]).unwrap();
    let in_tid = Tid::from_parts(&[17, 0]).unwrap();

    let mut buf = Vec::new();
    write_output_line(&mut buf, stamp, &out_tid, b"hello", b"world,1", &in_tid);
    assert_eq!(
      std::str::from_utf8(&buf).unwrap(),
      "2026-04-07T09:05:03.042-05:00 output [17, 0, 2] key=\"hello\" value=world,1 (from input [17, 0])\n"
    );

    buf.clear();
    write_output_line(&mut buf, stamp, &out_tid, b"a\"b\\c", b"v", &in_tid);
    assert_eq!(
      std::str::from_utf8(&buf).unwrap(),
      "2026-04-07T09:05:03.042-05:00 output [17, 0, 2] key=\"a\\\"b\\\\c\" value=v (from input [17, 0])\n"
    );
  }

  #[test]
  fn async_audit_flush_and_drop_persists_all_lines() {
    let audit = Audit::create("test_audit_unit").unwrap();
    let path = audit.path().to_path_buf();

    audit.log("first line");
    audit.log_all(["second", "third"]);
    let mut raw = Vec::new();
    let mut stamp = Vec::new();
    format_timestamp(&mut stamp);
    write_output_line(
      &mut raw,
      &stamp,
      &Tid::from_parts(&[1, 0]).unwrap(),
      b"k",
      b"v",
      &Tid::line_only(1),
    );
    audit.write_raw_batch(raw);
    audit.write_raw_batch(Vec::new()); // no-op
    audit.flush();

    let mid = std::fs::read_to_string(&path).unwrap();
    assert_eq!(mid.lines().count(), 4);

    audit.log("final before drop");
    drop(audit);

    let after = std::fs::read_to_string(&path).unwrap();
    let lines: Vec<_> = after.lines().collect();
    assert_eq!(lines.len(), 5);
    assert!(lines[0].ends_with(" first line"));
    assert!(lines[1].ends_with(" second"));
    assert!(lines[2].ends_with(" third"));
    assert!(lines[3].contains("output [1, 0] key=\"k\" value=v (from input [1])"));
    assert!(lines[4].ends_with(" final before drop"));

    let _ = std::fs::remove_file(&path);
  }
}
