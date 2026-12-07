use std::{path::PathBuf, str::Utf8Error};

use bytes::Bytes;

/// A user-visible tuple; ids are assigned by the framework. Key and value are reference-counted
/// slices of the received batch, so passing an input through (a filter) copies nothing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Record {
  pub key: Bytes,
  pub value: Bytes,
}

impl Record {
  /// `String`, `Vec<u8>` and `Bytes` all convert without copying
  pub fn new(key: impl Into<Bytes>, value: impl Into<Bytes>) -> Self {
    Self { key: key.into(), value: value.into() }
  }

  pub fn value_str(&self) -> Result<&str, Utf8Error> {
    std::str::from_utf8(&self.value)
  }
}

/// Where the cell serves `DropService` for drop `id`.
pub fn socket_path(id: &uuid::Uuid) -> PathBuf {
  format!("/tmp/drainstorm_drop_{id}.sock").into()
}
