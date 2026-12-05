use std::{path::PathBuf, str::Utf8Error};

/// A user-visible tuple; ids are assigned by the framework.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Record {
  pub key: String,
  pub value: Vec<u8>,
}

impl Record {
  pub fn new(key: impl Into<String>, value: impl Into<Vec<u8>>) -> Self {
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
