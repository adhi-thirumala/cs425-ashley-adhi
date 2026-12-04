//! Framework for drop executables. An operator implements [`Operator`]; its binary's `main` is
//! just `drainstorm_drop::run::<MyOp>()`. Everything else (argv, the unix-socket gRPC stream to the
//! cell, tuple ids, drain) lives here.
//!
//! The cell spawns a drop as `<op_exe> <mode> <drop_uuid> [op_args...]` and serves
//! `DropService` on [`socket_path`] for that uuid.

use std::{path::PathBuf, str::Utf8Error};

use drainstorm_shared::{
  FromDrop, Output, Tuple, TupleId, drop_service_client::DropServiceClient, from_drop, to_drop,
};
use hyper_util::rt::TokioIo;
use tokio::{net::UnixStream, sync::mpsc};
use tokio_stream::{StreamExt, wrappers::ReceiverStream};
use tonic::transport::Endpoint;
use uuid::Uuid;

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

/// One stage's operator. `self` is the operator's state, kept for the drop's lifetime
/// (e.g. running counts for an aggregate); stateless operators use a unit-like struct.
pub trait Operator: Sized {
  /// Built once from the stage's `op_args`.
  fn new(args: &[String]) -> anyhow::Result<Self>;

  /// Zero or more outputs per input: return `Option` for a filter, `[r]`/`Some(r)` for a
  /// transform, `Vec` for a fan-out.
  fn process(&mut self, input: Record) -> impl IntoIterator<Item = Record>;
}

/// Where the cell serves `DropService` for drop `id`.
pub fn socket_path(id: &Uuid) -> PathBuf {
  format!("/tmp/drainstorm_drop_{id}.sock").into()
}

/// Entry point for a drop binary: parses argv, connects to the cell, and processes tuples until
/// the cell drains the drop or closes the stream.
pub fn run<O: Operator>() -> anyhow::Result<()> {
  let mut argv = std::env::args().skip(1);
  let usage = "usage: <op_exe> <mode> <drop_uuid> [op_args...]";
  // mode is consumed for durability/rate decisions, which currently live in the cell
  let _mode = argv.next().ok_or_else(|| anyhow::anyhow!(usage))?;
  let id: Uuid = argv.next().ok_or_else(|| anyhow::anyhow!(usage))?.parse()?;
  let args: Vec<String> = argv.collect();

  let op = O::new(&args)?;
  tokio::runtime::Builder::new_current_thread()
    .enable_io()
    .build()?
    .block_on(serve(op, socket_path(&id)))
}

async fn serve<O: Operator>(mut op: O, socket: PathBuf) -> anyhow::Result<()> {
  // the uri is never dialed; the connector always opens the cell's socket
  let channel = Endpoint::from_static("http://drop.sock")
    .connect_with_connector(tower::service_fn(move |_| {
      let socket = socket.clone();
      async move { UnixStream::connect(socket).await.map(TokioIo::new) }
    }))
    .await?;

  let (out_tx, out_rx) = mpsc::channel(128);
  let mut inputs = DropServiceClient::new(channel)
    .run(ReceiverStream::new(out_rx))
    .await?
    .into_inner();

  while let Some(msg) = inputs.next().await {
    match msg?.msg {
      Some(to_drop::Msg::Tuple(tuple)) => {
        let input = tuple.id.unwrap_or_default();
        let tuples = op
          .process(Record { key: tuple.key, value: tuple.value })
          .into_iter()
          .enumerate()
          .map(|(i, Record { key, value })| {
            let mut path = Vec::with_capacity(input.path.len() + 1);
            path.extend_from_slice(&input.path);
            path.push(i as u64);
            Tuple { id: Some(TupleId { path }), key, value }
          })
          .collect();
        let out = FromDrop {
          msg: Some(from_drop::Msg::Output(Output { input: Some(input), tuples })),
        };
        if out_tx.send(out).await.is_err() {
          break; // cell hung up
        }
      }
      Some(to_drop::Msg::Drain(())) => {
        // half-close, but keep the runtime (and so the connection) alive until the cell ends the
        // stream, so outputs still queued in the channel reach it
        drop(out_tx);
        while let Some(Ok(_)) = inputs.next().await {}
        break;
      }
      None => {}
    }
  }
  Ok(())
}
