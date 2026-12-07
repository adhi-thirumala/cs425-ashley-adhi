//! Entry point for a drop binary: parses argv, connects to the cell, and processes tuples until
//! the cell drains the drop or closes the stream.
//!
//! The cell spawns a drop as `<op_exe> <mode> <drop_uuid> [op_args...]` and serves
//! `DropService` on [`super::socket_path`] for that uuid.

use std::path::PathBuf;

use super::{Operator, Record};
use bytes::BytesMut;
use drainstorm_shared::{
  FromDrop, Tuple, TupleBatch, drop_service_client::DropServiceClient,
  tid::{MAX_PARTS, Tid},
  to_drop,
};
use hyper_util::rt::TokioIo;
use tokio::{net::UnixStream, sync::mpsc};
use tokio_stream::{StreamExt, wrappers::ReceiverStream};
use tonic::transport::Endpoint;
use uuid::Uuid;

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
    .block_on(serve(op, super::socket_path(&id)))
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
      Some(to_drop::Msg::Tuples(TupleBatch { tuples })) => {
        let out = process_batch(&mut op, tuples)?;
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

/// Runs a batch through the operator. Outputs get their input's id plus their output index (or
/// just the input's id, for `KEEP_INPUT_ID` operators); the new ids of a batch share one buffer.
fn process_batch<O: Operator>(op: &mut O, tuples: Vec<Tuple>) -> anyhow::Result<FromDrop> {
  let mut out = FromDrop {
    inputs: Vec::with_capacity(tuples.len()),
    counts: Vec::with_capacity(tuples.len()),
    outputs: Vec::with_capacity(tuples.len()),
  };
  // room for every output id of a typical batch (one output per input); grows if needed
  let mut ids = BytesMut::with_capacity(out.inputs.capacity() * MAX_PARTS * 8);
  for Tuple { id, key, value } in tuples {
    let input = Tid::from_wire(&id).ok_or_else(|| anyhow::anyhow!("bad tuple id {id:?}"))?;
    let before = out.outputs.len();
    for (i, Record { key, value }) in op.process(Record { key, value }).into_iter().enumerate() {
      let id = if O::KEEP_INPUT_ID {
        anyhow::ensure!(i == 0, "KEEP_INPUT_ID operator emitted several records for one input");
        id.clone()
      } else {
        let child = input
          .child(i as u64)
          .ok_or_else(|| anyhow::anyhow!("tuple id {input:?} is already at the most stages"))?;
        child.split_wire(&mut ids)
      };
      out.outputs.push(Tuple { id, key, value });
    }
    out.counts.push((out.outputs.len() - before) as u32);
    out.inputs.push(id);
  }
  Ok(out)
}
