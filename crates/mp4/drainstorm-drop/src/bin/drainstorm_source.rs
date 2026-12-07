//! Direct-read source drop: reads `--file <path>` directly in 2 MiB chunks using `memchr` and
//! streams zero-copy `SourceBatch` raw line slices one-way over `DropService::Run`, throttled by
//! `ToDrop::Credits(u32)` flow-control messages from the cell.

use std::{
  future::Future,
  path::PathBuf,
  sync::{
    Arc,
    atomic::{AtomicBool, AtomicI64, Ordering},
  },
  task::Poll,
  time::Duration,
};

use anyhow::Context;
use bytes::{Bytes, BytesMut};
use drainstorm_shared::{
  FromDrop, SourceBatch, drop_service_client::DropServiceClient, to_drop,
};
use hyper_util::rt::TokioIo;
use tokio::{
  fs::File,
  io::{AsyncRead, AsyncReadExt},
  net::UnixStream,
  sync::{Notify, mpsc},
  time::{self, MissedTickBehavior},
};
use tokio_stream::{StreamExt, wrappers::ReceiverStream};
use tonic::transport::{Channel, Endpoint};
use uuid::Uuid;

#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

const INITIAL_CREDITS: u64 = 65_536;
const BATCH_LINES: usize = 2048;
const CHUNK_SIZE: usize = 2 << 20;

const HTTP2_STREAM_WINDOW: u32 = 8 * 1024 * 1024;
const HTTP2_CONN_WINDOW: u32 = 16 * 1024 * 1024;
const MAX_GRPC_MSG_BYTES: usize = 32 * 1024 * 1024;

#[derive(Debug, PartialEq, Eq)]
struct SourceArgs {
  id: Uuid,
  file: PathBuf,
  rate: Option<u64>,
}

fn parse_args(argv: impl IntoIterator<Item = String>) -> anyhow::Result<SourceArgs> {
  let usage = "usage: drainstorm_source <mode> <drop_uuid> --file <path> [--rate <r>]";
  let mut iter = argv.into_iter();
  let _mode = iter.next().ok_or_else(|| anyhow::anyhow!(usage))?;
  let id: Uuid = iter.next().ok_or_else(|| anyhow::anyhow!(usage))?.parse()?;

  let mut file: Option<PathBuf> = None;
  let mut rate: Option<u64> = None;

  while let Some(arg) = iter.next() {
    if arg == "--file" {
      let path = iter
        .next()
        .ok_or_else(|| anyhow::anyhow!("--file requires a path ({usage})"))?;
      anyhow::ensure!(!path.is_empty(), "--file path cannot be empty");
      file = Some(PathBuf::from(path));
    } else if let Some(path) = arg.strip_prefix("--file=") {
      anyhow::ensure!(!path.is_empty(), "--file path cannot be empty");
      file = Some(PathBuf::from(path));
    } else if arg == "--rate" {
      let val = iter
        .next()
        .ok_or_else(|| anyhow::anyhow!("--rate requires a numeric value ({usage})"))?;
      rate = Some(val.parse().with_context(|| format!("invalid --rate value: {val}"))?);
    } else if let Some(val) = arg.strip_prefix("--rate=") {
      rate = Some(val.parse().with_context(|| format!("invalid --rate value: {val}"))?);
    } else {
      anyhow::bail!("unexpected argument: {arg} ({usage})");
    }
  }

  let file = file.ok_or_else(|| anyhow::anyhow!("missing required --file <path> ({usage})"))?;
  let rate = rate.filter(|&r| r > 0);
  Ok(SourceArgs { id, file, rate })
}

struct SourceChunkReader<R> {
  reader: R,
  buf: BytesMut,
  chunk_size: usize,
  eof: bool,
}

impl<R: AsyncRead + Unpin> SourceChunkReader<R> {
  fn new(reader: R) -> Self {
    Self::with_chunk_size(reader, CHUNK_SIZE)
  }

  fn with_chunk_size(reader: R, chunk_size: usize) -> Self {
    Self {
      reader,
      buf: BytesMut::with_capacity(chunk_size),
      chunk_size,
      eof: false,
    }
  }

  /// Reads up to `max_lines` lines and returns `(line_count, raw_lines)` as a zero-copy slice of
  /// the internal read chunk buffer. Returns `Ok(None)` once EOF is reached and the buffer is
  /// drained.
  async fn next_chunk(&mut self, max_lines: usize) -> std::io::Result<Option<(u32, Bytes)>> {
    debug_assert!(max_lines > 0);
    let mut searched = 0usize;
    let mut newlines = 0usize;

    loop {
      for rel_pos in memchr::memchr_iter(b'\n', &self.buf[searched..]) {
        newlines += 1;
        if newlines == max_lines {
          let split_end = searched + rel_pos + 1;
          let raw_lines = self.buf.split_to(split_end).freeze();
          return Ok(Some((max_lines as u32, raw_lines)));
        }
      }
      searched = self.buf.len();

      if self.eof {
        if self.buf.is_empty() {
          return Ok(None);
        }
        let trailing_partial = usize::from(self.buf.last() != Some(&b'\n'));
        let count = newlines + trailing_partial;
        let raw_lines = self.buf.split().freeze();
        return Ok(Some((count as u32, raw_lines)));
      }

      self.buf.reserve(self.chunk_size);
      if self.reader.read_buf(&mut self.buf).await? == 0 {
        self.eof = true;
      }
    }
  }
}

async fn connect_drop_service(socket: PathBuf) -> anyhow::Result<DropServiceClient<Channel>> {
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

async fn wait_tick_or_stop(
  ticker: &mut time::Interval,
  draining: &AtomicBool,
  closed: &AtomicBool,
  notify: &Notify,
) -> bool {
  let mut tick_fut = std::pin::pin!(ticker.tick());
  let mut stop_fut = std::pin::pin!(async {
    while !draining.load(Ordering::SeqCst) && !closed.load(Ordering::SeqCst) {
      notify.notified().await;
    }
  });
  std::future::poll_fn(|cx| {
    if stop_fut.as_mut().poll(cx).is_ready() {
      return Poll::Ready(false);
    }
    if tick_fut.as_mut().poll(cx).is_ready() {
      return Poll::Ready(true);
    }
    Poll::Pending
  })
  .await
}

async fn serve(args: SourceArgs) -> anyhow::Result<()> {
  let file = File::open(&args.file)
    .await
    .with_context(|| format!("failed to open source file {}", args.file.display()))?;
  let mut reader = SourceChunkReader::new(file);

  let mut client = connect_drop_service(drainstorm_drop::socket_path(&args.id)).await?;
  let (out_tx, out_rx) = mpsc::channel(128);
  let mut inputs = client.run(ReceiverStream::new(out_rx)).await?.into_inner();

  let credits = Arc::new(AtomicI64::new(INITIAL_CREDITS as i64));
  let draining = Arc::new(AtomicBool::new(false));
  let closed = Arc::new(AtomicBool::new(false));
  let notify = Arc::new(Notify::new());

  // Continuously poll the inbound stream so HTTP/2 flow control never stalls and Credits / Drain
  // are applied immediately.
  let reader_task = tokio::spawn({
    let credits = Arc::clone(&credits);
    let draining = Arc::clone(&draining);
    let closed = Arc::clone(&closed);
    let notify = Arc::clone(&notify);
    async move {
      while let Some(msg) = inputs.next().await {
        match msg {
          Ok(msg) => match msg.msg {
            Some(to_drop::Msg::Credits(c)) => {
              credits.fetch_add(c as i64, Ordering::SeqCst);
              notify.notify_one();
            }
            Some(to_drop::Msg::Drain(())) => {
              draining.store(true, Ordering::SeqCst);
              notify.notify_one();
              while let Some(Ok(_)) = inputs.next().await {}
              break;
            }
            _ => {}
          },
          Err(_) => break,
        }
      }
      closed.store(true, Ordering::SeqCst);
      notify.notify_one();
    }
  });

  let mut ticker = args.rate.map(|r| {
    let mut t = time::interval(Duration::from_secs_f64(1.0 / r as f64));
    t.set_missed_tick_behavior(MissedTickBehavior::Delay);
    t
  });
  let max_lines = if ticker.is_some() { 1 } else { BATCH_LINES };
  let mut next_line = 0u64;
  let mut sent_eof = false;

  loop {
    if let Some(t) = &mut ticker
      && !wait_tick_or_stop(t, &draining, &closed, &notify).await
    {
      break;
    }

    while credits.load(Ordering::SeqCst) <= 0
      && !draining.load(Ordering::SeqCst)
      && !closed.load(Ordering::SeqCst)
    {
      notify.notified().await;
    }
    if draining.load(Ordering::SeqCst) || closed.load(Ordering::SeqCst) {
      break;
    }

    match reader.next_chunk(max_lines).await? {
      Some((count, raw_lines)) => {
        credits.fetch_sub(count as i64, Ordering::SeqCst);
        let msg = FromDrop {
          source: Some(SourceBatch {
            first_line: next_line,
            count,
            raw_lines,
            eof: false,
          }),
          ..Default::default()
        };
        if out_tx.send(msg).await.is_err() {
          break;
        }
        next_line += count as u64;
      }
      None => {
        let msg = FromDrop {
          source: Some(SourceBatch {
            first_line: next_line,
            count: 0,
            raw_lines: Bytes::new(),
            eof: true,
          }),
          ..Default::default()
        };
        if out_tx.send(msg).await.is_ok() {
          sent_eof = true;
        }
        break;
      }
    }
  }

  // After sending EOF, stay alive until the cell sends Drain or closes the stream (or terminates
  // the process), so the cell finishes flushing and acking everything in flight.
  if sent_eof {
    while !draining.load(Ordering::SeqCst) && !closed.load(Ordering::SeqCst) {
      notify.notified().await;
    }
  }

  drop(out_tx);
  let _ = reader_task.await;
  Ok(())
}

fn main() -> anyhow::Result<()> {
  let args = parse_args(std::env::args().skip(1))?;
  tokio::runtime::Builder::new_current_thread()
    .enable_all()
    .build()?
    .block_on(serve(args))
}

#[cfg(test)]
mod tests {
  use std::io::Cursor;

  use super::*;

  fn block_on<F: Future>(fut: F) -> F::Output {
    tokio::runtime::Builder::new_current_thread()
      .enable_all()
      .build()
      .unwrap()
      .block_on(fut)
  }

  async fn read_all_chunks(
    data: &[u8],
    max_lines: usize,
    chunk_size: usize,
  ) -> Vec<(u32, Vec<u8>)> {
    let mut reader = SourceChunkReader::with_chunk_size(Cursor::new(data.to_vec()), chunk_size);
    let mut out = Vec::new();
    while let Some((count, bytes)) = reader.next_chunk(max_lines).await.unwrap() {
      out.push((count, bytes.to_vec()));
    }
    out
  }

  #[test]
  fn chunk_reader_exact_multiple() {
    let chunks = block_on(read_all_chunks(b"a\nb\nc\nd\n", 2, 64));
    assert_eq!(chunks, vec![(2, b"a\nb\n".to_vec()), (2, b"c\nd\n".to_vec())]);
  }

  #[test]
  fn chunk_reader_non_multiple_with_and_without_trailing_newline() {
    let with_nl = block_on(read_all_chunks(b"a\nb\nc\n", 2, 64));
    assert_eq!(with_nl, vec![(2, b"a\nb\n".to_vec()), (1, b"c\n".to_vec())]);

    let without_nl = block_on(read_all_chunks(b"a\nb\nc", 2, 64));
    assert_eq!(without_nl, vec![(2, b"a\nb\n".to_vec()), (1, b"c".to_vec())]);

    let single_no_nl = block_on(read_all_chunks(b"only_line", 2048, 64));
    assert_eq!(single_no_nl, vec![(1, b"only_line".to_vec())]);
  }

  #[test]
  fn chunk_reader_crlf_and_empty_lines() {
    let crlf = block_on(read_all_chunks(b"one\r\ntwo\r\nthree\r\n", 2, 64));
    assert_eq!(crlf, vec![(2, b"one\r\ntwo\r\n".to_vec()), (1, b"three\r\n".to_vec())]);

    let empties = block_on(read_all_chunks(b"\n\n\n", 2, 64));
    assert_eq!(empties, vec![(2, b"\n\n".to_vec()), (1, b"\n".to_vec())]);
  }

  #[test]
  fn chunk_reader_empty_file() {
    let chunks = block_on(read_all_chunks(b"", 2048, 64));
    assert!(chunks.is_empty());
  }

  #[test]
  fn chunk_reader_single_line_rate_mode() {
    let chunks = block_on(read_all_chunks(b"l0\nl1\r\nl2", 1, 64));
    assert_eq!(
      chunks,
      vec![
        (1, b"l0\n".to_vec()),
        (1, b"l1\r\n".to_vec()),
        (1, b"l2".to_vec()),
      ]
    );
  }

  struct TrickleReader {
    data: Vec<u8>,
    pos: usize,
    max_per_read: usize,
    reads: usize,
  }

  impl AsyncRead for TrickleReader {
    fn poll_read(
      mut self: std::pin::Pin<&mut Self>,
      _cx: &mut std::task::Context<'_>,
      buf: &mut tokio::io::ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
      let remaining = &self.data[self.pos..];
      let n = remaining.len().min(self.max_per_read).min(buf.remaining());
      buf.put_slice(&remaining[..n]);
      self.pos += n;
      self.reads += 1;
      Poll::Ready(Ok(()))
    }
  }

  #[test]
  fn chunk_reader_spans_multiple_reads() {
    // Force at most 5 bytes per read so both multi-line batches and single lines span many reads.
    let mut data = Vec::new();
    for i in 0..15 {
      data.extend_from_slice(format!("line_{i:02}_payload_text\n").as_bytes());
    }
    data.extend_from_slice(b"final_partial_line_spanning_several_chunks");

    let trickle = TrickleReader { data: data.clone(), pos: 0, max_per_read: 5, reads: 0 };
    let mut reader = SourceChunkReader::with_chunk_size(trickle, 5);
    let chunks = block_on(async {
      let mut out = Vec::new();
      while let Some((count, bytes)) = reader.next_chunk(4).await.unwrap() {
        out.push((count, bytes.to_vec()));
      }
      out
    });

    assert!(reader.reader.reads > 50);
    assert_eq!(chunks.len(), 4);
    assert_eq!(chunks[0].0, 4);
    assert_eq!(chunks[1].0, 4);
    assert_eq!(chunks[2].0, 4);
    assert_eq!(chunks[3].0, 4); // 3 newline-terminated + 1 trailing partial line

    let reassembled: Vec<u8> = chunks.into_iter().flat_map(|(_, b)| b).collect();
    assert_eq!(reassembled, data);
  }

  #[test]
  fn parse_args_variants() {
    let id = Uuid::now_v7();
    let id_str = id.to_string();

    let a = parse_args(["plain", &id_str, "--file", "/tmp/in.csv"].map(String::from)).unwrap();
    assert_eq!(a, SourceArgs { id, file: PathBuf::from("/tmp/in.csv"), rate: None });

    let b = parse_args(
      ["exactly_once", &id_str, "--file=/tmp/in.csv", "--rate", "100"].map(String::from),
    )
    .unwrap();
    assert_eq!(b, SourceArgs { id, file: PathBuf::from("/tmp/in.csv"), rate: Some(100) });

    let c = parse_args(["plain", &id_str, "--rate=0", "--file", "/tmp/x"].map(String::from))
      .unwrap();
    assert_eq!(c, SourceArgs { id, file: PathBuf::from("/tmp/x"), rate: None });

    // Missing --file must error
    assert!(parse_args(["plain", &id_str].map(String::from)).is_err());
    // Unknown flag must error
    assert!(parse_args(["plain", &id_str, "--file", "/tmp/x", "--bogus"].map(String::from)).is_err());
  }
}
