//! audit trails (spec: "Audit Trail"): one local file per task creation (cells) and per RainStorm
//! run (the eye), never overwritten, one line per event, each starting with an ISO timestamp from
//! the local clock

use std::{
  fmt::Display,
  fs::{File, OpenOptions},
  io::{self, Write},
  path::{Path, PathBuf},
  sync::Mutex,
};

use chrono::{Local, SecondsFormat};

const AUDIT_DIR: &str = "audit";

pub struct Audit {
  path: PathBuf,
  /// unbuffered: every line hits the file right away, so it can be grepped mid-run
  file: Mutex<File>,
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
        Ok(file) => {
          return Ok(Self {
            path,
            file: Mutex::new(file),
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

  /// appends `<ISO timestamp> <msg>`. a failed write is only traced: auditing must never stop
  /// the task
  pub fn log(&self, msg: impl Display) {
    self.log_all(std::iter::once(msg));
  }

  /// appends one `<ISO timestamp> <msg>` line per message, all with the same timestamp, in a
  /// single write (e.g. every output of a batch: one syscall instead of one per tuple)
  pub fn log_all<M: Display>(&self, msgs: impl IntoIterator<Item = M>) {
    use std::fmt::Write as _;
    let stamp = Local::now().to_rfc3339_opts(SecondsFormat::Millis, false);
    let mut text = String::new();
    for msg in msgs {
      let _ = writeln!(text, "{stamp} {msg}");
    }
    if text.is_empty() {
      return;
    }
    if let Err(e) = self.file.lock().unwrap().write_all(text.as_bytes()) {
      tracing::warn!("failed to write audit trail {}: {e}", self.path.display());
    }
  }
}
