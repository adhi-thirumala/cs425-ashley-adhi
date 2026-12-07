//! Entry point for a drop binary: parses argv, connects to the cell, and processes tuples until
//! the cell drains the drop or closes the stream.
//!
//! The cell spawns a drop as `<op_exe> <mode> <drop_uuid> [op_args...]` and serves
//! `DropService` on [`super::socket_path`] for that uuid.

use std::path::PathBuf;

use super::{Operator, Record};
use bytes::{Bytes, BytesMut};
use drainstorm_shared::{
  FromDrop, PackedToDrop, Tuple, TupleBatch,
  drop_service_client::DropServiceClient,
  packed::{
    PackedBatchBuilder, PackedBatchRef, PackedTidsBuilder, PackedTuple, push_count_le,
  },
  tid::{MAX_PARTS, Tid},
  to_drop,
};
use hyper_util::rt::TokioIo;
use tokio::{net::UnixStream, sync::mpsc};
use tokio_stream::{StreamExt, wrappers::ReceiverStream};
use tonic::transport::{Channel, Endpoint};
use uuid::Uuid;

const HTTP2_STREAM_WINDOW: u32 = 8 * 1024 * 1024;
const HTTP2_CONN_WINDOW: u32 = 16 * 1024 * 1024;
const MAX_GRPC_MSG_BYTES: usize = 32 * 1024 * 1024;

pub fn run<O: Operator>() -> anyhow::Result<()> {
  let mut argv = std::env::args().skip(1);
  let usage = "usage: <op_exe> <mode> <drop_uuid> [op_args...]";
  // mode is consumed for durability/rate decisions, which currently live in the cell
  let _mode = argv.next().ok_or_else(|| anyhow::anyhow!(usage))?;
  let id: Uuid = argv.next().ok_or_else(|| anyhow::anyhow!(usage))?.parse()?;
  let args: Vec<String> = argv.collect();

  let op = O::new(&args)?;
  tokio::runtime::Builder::new_current_thread()
    .enable_all()
    .build()?
    .block_on(serve(op, super::socket_path(&id)))
}

pub(crate) async fn connect_drop_service(
  socket: PathBuf,
) -> anyhow::Result<DropServiceClient<Channel>> {
  // the uri is never dialed; the connector always opens the cell's socket
  let channel = Endpoint::from_static("http://drop.sock")
    .initial_stream_window_size(Some(HTTP2_STREAM_WINDOW))
    .initial_connection_window_size(Some(HTTP2_CONN_WINDOW))
    .http2_adaptive_window(true)
    .connect_with_connector(tower::service_fn(move |_| {
      let socket = socket.clone();
      async move { UnixStream::connect(socket).await.map(TokioIo::new) }
    }))
    .await?;

  Ok(
    DropServiceClient::new(channel)
      .max_decoding_message_size(MAX_GRPC_MSG_BYTES)
      .max_encoding_message_size(MAX_GRPC_MSG_BYTES),
  )
}

async fn serve<O: Operator>(mut op: O, socket: PathBuf) -> anyhow::Result<()> {
  let mut client = connect_drop_service(socket).await?;

  let (out_tx, out_rx) = mpsc::channel(128);
  let mut inputs = client.run(ReceiverStream::new(out_rx)).await?.into_inner();

  while let Some(msg) = inputs.next().await {
    match msg?.msg {
      Some(to_drop::Msg::Packed(PackedToDrop { batch_id, payload })) => {
        let out = process_packed_batch(&mut op, batch_id, payload)?;
        if out_tx.send(out).await.is_err() {
          break; // cell hung up
        }
      }
      Some(to_drop::Msg::Tuples(TupleBatch { tuples })) => {
        let out = process_batch(&mut op, tuples)?;
        if out_tx.send(out).await.is_err() {
          break; // cell hung up
        }
      }
      Some(to_drop::Msg::Credits(_)) => {}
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

/// Zero-copy packed batch execution path. Slices keys/values directly from `payload` and encodes
/// input tids, output tuples, and per-input counts into compact binary buffers.
fn process_packed_batch<O: Operator>(
  op: &mut O,
  batch_id: u64,
  payload: Bytes,
) -> anyhow::Result<FromDrop> {
  let batch = PackedBatchRef::parse(&payload)
    .ok_or_else(|| anyhow::anyhow!("malformed packed batch header"))?;
  let count = batch.len() as usize;

  let mut inputs = PackedTidsBuilder::with_capacity(count * 17);
  let mut outputs = PackedBatchBuilder::with_capacity(payload.len());
  let mut counts_le = BytesMut::with_capacity(count * 4);
  let mut seen = 0u32;

  for PackedTuple { id_wire, key, value } in batch.iter() {
    let input_tid =
      Tid::from_wire(id_wire).ok_or_else(|| anyhow::anyhow!("bad tuple id {id_wire:?}"))?;
    let key_bytes = if key.is_empty() { Bytes::new() } else { payload.slice_ref(key) };
    let val_bytes = if value.is_empty() { Bytes::new() } else { payload.slice_ref(value) };

    let mut emitted = 0u32;
    for (i, Record { key: out_key, value: out_val }) in
      op.process(Record { key: key_bytes, value: val_bytes }).into_iter().enumerate()
    {
      if O::KEEP_INPUT_ID {
        anyhow::ensure!(i == 0, "KEEP_INPUT_ID operator emitted several records for one input");
        outputs.push(id_wire, &out_key, &out_val);
      } else {
        let child = input_tid
          .child(i as u64)
          .ok_or_else(|| anyhow::anyhow!("tuple id {input_tid:?} is already at the most stages"))?;
        outputs.push_tid(&child, &out_key, &out_val);
      }
      emitted += 1;
    }

    push_count_le(&mut counts_le, emitted);
    inputs.push(id_wire);
    seen += 1;
  }

  anyhow::ensure!(
    seen == batch.len(),
    "truncated packed batch: expected {} tuples, got {seen}",
    batch.len()
  );

  Ok(FromDrop {
    inputs: Vec::new(),
    counts: Vec::new(),
    outputs: Vec::new(),
    batch_id,
    packed_inputs: inputs.finish(),
    packed_outputs: outputs.finish(),
    counts_le: counts_le.freeze(),
    source: None,
  })
}

/// Runs a batch through the operator. Outputs get their input's id plus their output index (or
/// just the input's id, for `KEEP_INPUT_ID` operators); the new ids of a batch share one buffer.
fn process_batch<O: Operator>(op: &mut O, tuples: Vec<Tuple>) -> anyhow::Result<FromDrop> {
  let mut out = FromDrop {
    inputs: Vec::with_capacity(tuples.len()),
    counts: Vec::with_capacity(tuples.len()),
    outputs: Vec::with_capacity(tuples.len()),
    ..Default::default()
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

#[cfg(test)]
mod tests {
  use super::*;
  use drainstorm_shared::packed::{PackedTidsRef, counts_from_le};

  struct KeepEvenValues;
  impl Operator for KeepEvenValues {
    fn new(_args: &[String]) -> anyhow::Result<Self> {
      Ok(Self)
    }
    fn process(&mut self, input: Record) -> impl IntoIterator<Item = Record> {
      (input.value.len() % 2 == 0).then_some(input)
    }
  }

  struct UpperValue;
  impl Operator for UpperValue {
    fn new(_args: &[String]) -> anyhow::Result<Self> {
      Ok(Self)
    }
    fn process(&mut self, input: Record) -> impl IntoIterator<Item = Record> {
      let upper = input.value.to_ascii_uppercase();
      Some(Record::new(input.key, upper))
    }
  }

  struct SplitWords;
  impl Operator for SplitWords {
    fn new(_args: &[String]) -> anyhow::Result<Self> {
      Ok(Self)
    }
    fn process(&mut self, input: Record) -> impl IntoIterator<Item = Record> {
      let s = std::str::from_utf8(&input.value).unwrap();
      s.split_whitespace()
        .map(|w| Record::new(input.key.clone(), w.as_bytes().to_vec()))
        .collect::<Vec<_>>()
    }
  }

  struct KeepIdOp {
    duplicate: bool,
  }
  impl Operator for KeepIdOp {
    const KEEP_INPUT_ID: bool = true;
    fn new(_args: &[String]) -> anyhow::Result<Self> {
      Ok(Self { duplicate: false })
    }
    fn process(&mut self, input: Record) -> impl IntoIterator<Item = Record> {
      if self.duplicate { vec![input.clone(), input] } else { vec![input] }
    }
  }

  fn build_batch(items: &[(Tid, &[u8], &[u8])]) -> Bytes {
    let mut builder = PackedBatchBuilder::new();
    for (tid, k, v) in items {
      builder.push_tid(tid, k, v);
    }
    builder.finish()
  }

  #[test]
  fn packed_batch_filter() {
    let t0 = Tid::line_only(10);
    let t1 = Tid::line_only(11);
    let t2 = Tid::line_only(12);
    let payload = build_batch(&[(t0, b"k0", b"ab"), (t1, b"k1", b"abc"), (t2, b"k2", b"wxyz")]);

    let mut op = KeepEvenValues;
    let resp = process_packed_batch(&mut op, 77, payload).unwrap();

    assert_eq!(resp.batch_id, 77);
    assert!(resp.inputs.is_empty());
    assert!(resp.counts.is_empty());
    assert!(resp.outputs.is_empty());
    assert!(resp.source.is_none());

    let in_tids: Vec<Tid> = PackedTidsRef::parse(&resp.packed_inputs)
      .unwrap()
      .iter()
      .map(|w| Tid::from_wire(w).unwrap())
      .collect();
    assert_eq!(in_tids, vec![t0, t1, t2]);

    let counts: Vec<u32> = counts_from_le(&resp.counts_le).unwrap().collect();
    assert_eq!(counts, vec![1, 0, 1]);

    let outs = PackedBatchRef::parse(&resp.packed_outputs).unwrap();
    assert!(outs.validate());
    let out_vec: Vec<_> = outs.iter().collect();
    assert_eq!(out_vec.len(), 2);
    assert_eq!(out_vec[0].tid(), Some(t0.child(0).unwrap()));
    assert_eq!(out_vec[0].key, b"k0");
    assert_eq!(out_vec[0].value, b"ab");
    assert_eq!(out_vec[1].tid(), Some(t2.child(0).unwrap()));
    assert_eq!(out_vec[1].key, b"k2");
    assert_eq!(out_vec[1].value, b"wxyz");
  }

  #[test]
  fn packed_batch_transform() {
    let t0 = Tid::line_only(1);
    let t1 = Tid::from_parts(&[2, 5]).unwrap();
    let payload = build_batch(&[(t0, b"a", b"hello"), (t1, b"b", b"world")]);

    let mut op = UpperValue;
    let resp = process_packed_batch(&mut op, 3, payload).unwrap();

    let counts: Vec<u32> = counts_from_le(&resp.counts_le).unwrap().collect();
    assert_eq!(counts, vec![1, 1]);

    let outs: Vec<_> = PackedBatchRef::parse(&resp.packed_outputs).unwrap().iter().collect();
    assert_eq!(outs.len(), 2);
    assert_eq!(outs[0].tid(), Some(Tid::from_parts(&[1, 0]).unwrap()));
    assert_eq!(outs[0].key, b"a");
    assert_eq!(outs[0].value, b"HELLO");
    assert_eq!(outs[1].tid(), Some(Tid::from_parts(&[2, 5, 0]).unwrap()));
    assert_eq!(outs[1].key, b"b");
    assert_eq!(outs[1].value, b"WORLD");
  }

  #[test]
  fn packed_batch_fanout() {
    let t0 = Tid::line_only(0);
    let t1 = Tid::line_only(1);
    let t2 = Tid::line_only(2);
    let payload = build_batch(&[(t0, b"k0", b""), (t1, b"k1", b"one"), (t2, b"k2", b"a b c")]);

    let mut op = SplitWords;
    let resp = process_packed_batch(&mut op, 99, payload).unwrap();

    let counts: Vec<u32> = counts_from_le(&resp.counts_le).unwrap().collect();
    assert_eq!(counts, vec![0, 1, 3]);

    let outs: Vec<_> = PackedBatchRef::parse(&resp.packed_outputs).unwrap().iter().collect();
    assert_eq!(outs.len(), 4);
    assert_eq!(outs[0].tid(), Some(Tid::from_parts(&[1, 0]).unwrap()));
    assert_eq!(outs[0].value, b"one");
    assert_eq!(outs[1].tid(), Some(Tid::from_parts(&[2, 0]).unwrap()));
    assert_eq!(outs[1].value, b"a");
    assert_eq!(outs[2].tid(), Some(Tid::from_parts(&[2, 1]).unwrap()));
    assert_eq!(outs[2].value, b"b");
    assert_eq!(outs[3].tid(), Some(Tid::from_parts(&[2, 2]).unwrap()));
    assert_eq!(outs[3].value, b"c");
  }

  #[test]
  fn packed_batch_empty_keys_and_values() {
    let t0 = Tid::line_only(5);
    let t1 = Tid::line_only(6);
    let t2 = Tid::line_only(7);
    let payload = build_batch(&[(t0, b"", b""), (t1, b"", b"val"), (t2, b"key", b"")]);

    let mut op = UpperValue;
    let resp = process_packed_batch(&mut op, 12, payload).unwrap();

    let outs: Vec<_> = PackedBatchRef::parse(&resp.packed_outputs).unwrap().iter().collect();
    assert_eq!(outs.len(), 3);
    assert_eq!((outs[0].key, outs[0].value), (&b""[..], &b""[..]));
    assert_eq!((outs[1].key, outs[1].value), (&b""[..], &b"VAL"[..]));
    assert_eq!((outs[2].key, outs[2].value), (&b"key"[..], &b""[..]));
  }

  #[test]
  fn packed_batch_keep_input_id() {
    let t0 = Tid::line_only(42);
    let t1 = Tid::from_parts(&[43, 2]).unwrap();
    let payload = build_batch(&[(t0, b"k0", b"v0"), (t1, b"k1", b"v1")]);

    let mut op = KeepIdOp { duplicate: false };
    let resp = process_packed_batch(&mut op, 5, payload.clone()).unwrap();

    let outs: Vec<_> = PackedBatchRef::parse(&resp.packed_outputs).unwrap().iter().collect();
    assert_eq!(outs.len(), 2);
    assert_eq!(outs[0].tid(), Some(t0));
    assert_eq!(outs[1].tid(), Some(t1));

    let mut dup_op = KeepIdOp { duplicate: true };
    assert!(process_packed_batch(&mut dup_op, 5, payload).is_err());
  }

  #[test]
  fn packed_batch_empty_and_malformed() {
    let mut op = UpperValue;
    let empty_resp = process_packed_batch(&mut op, 0, Bytes::new()).unwrap();
    assert_eq!(PackedTidsRef::parse(&empty_resp.packed_inputs).unwrap().len(), 0);
    assert_eq!(PackedBatchRef::parse(&empty_resp.packed_outputs).unwrap().len(), 0);
    assert_eq!(counts_from_le(&empty_resp.counts_le).unwrap().len(), 0);

    // Malformed header (< 4 bytes)
    assert!(process_packed_batch(&mut op, 1, Bytes::from_static(&[1, 2])).is_err());

    // Truncated body
    let valid = build_batch(&[(Tid::line_only(1), b"k", b"value")]);
    let truncated = valid.slice(..valid.len() - 2);
    assert!(process_packed_batch(&mut op, 2, truncated).is_err());

    // Bad tuple id wire length
    let mut bad_id = PackedBatchBuilder::new();
    bad_id.push(&[1, 2, 3], b"k", b"v");
    assert!(process_packed_batch(&mut op, 3, bad_id.finish()).is_err());
  }
}
