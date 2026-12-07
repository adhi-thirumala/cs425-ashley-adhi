use std::{
  io::Write as _,
  sync::{Arc, Mutex, atomic::Ordering, mpsc as std_mpsc},
  thread::JoinHandle,
};

use bytes::{BufMut, Bytes, BytesMut};
use drainstorm_shared::{
  Ack, AckStatus, FromDrop, SourceBatch, ToDrop,
  audit::{self, Audit},
  drop_service_server::DropService,
  mode::Mode,
  packed::{
    PackedBatchBuilder, PackedBatchRef, PackedTidsBuilder, PackedTidsRef, counts_from_le,
    push_count_le,
  },
  tid::Tid,
  to_drop,
};
use tokio::{sync::oneshot, time::Instant};
use tokio_stream::{StreamExt, wrappers::ReceiverStream};
use tonic::{Request, Response, Status, Streaming};
use uuid::Uuid;

use crate::{
  durable_log::{
    BatchWriter, encode_output_raw, encode_processed_range, encode_processed_tids, log_prefix,
    output_prefix,
  },
  source,
  types::{AckSender, DropReceiver, DropSender, DropShared},
};

pub struct DDropServer {
  id: Uuid,
  /// the stage this drop's outputs go to, fixed at start
  next_stage: usize,
  receiver: Mutex<Option<DropReceiver>>,
  /// only populated when `is_source == true` to send `ToDrop::Credits(count)` back to
  /// `drainstorm_source`; `None` for stage drops so `finish_drain` dropping `DropInfo::sender`
  /// closes the `ToDrop` stream cleanly
  source_credits_tx: Mutex<Option<DropSender>>,
  shared: DropShared,
  /// this run's audit trail: every output tuple is recorded
  audit: Arc<Audit>,
  /// final stage only: (dkvs_dest_file, output_task). its outputs go to the console and DKVS
  /// instead of the forwarder
  final_output: Option<(String, u64)>,
  /// `{id}#LOG` batches written by earlier runs (from the replay); this run writes after them
  log_batches: u64,
  /// log the outputs sent on (`O` lines), so a restarted run can resend the unacked ones. false
  /// for the source: its outputs are its input lines, which it can always read again from its file
  log_outputs: bool,
  is_source: bool,
  /// dropped once this run's last batch is flushed, so the cell can wait for that before the
  /// drop restarts (one writer per log)
  flushed: Mutex<Option<oneshot::Sender<()>>>,
}

pub struct DropConfig {
  pub id: Uuid,
  pub next_stage: usize,
  pub final_output: Option<(String, u64)>,
  pub log_batches: u64,
  pub log_outputs: bool,
  pub is_source: bool,
}

impl DDropServer {
  pub fn new(
    config: DropConfig,
    receiver: DropReceiver,
    source_credits_tx: Option<DropSender>,
    shared: DropShared,
    audit: Arc<Audit>,
    flushed: oneshot::Sender<()>,
  ) -> Self {
    let DropConfig {
      id,
      next_stage,
      final_output,
      log_batches,
      log_outputs,
      is_source,
    } = config;
    Self {
      id,
      next_stage,
      receiver: Mutex::new(Some(receiver)),
      source_credits_tx: Mutex::new(source_credits_tx),
      shared,
      audit,
      final_output,
      log_batches,
      log_outputs,
      is_source,
      flushed: Mutex::new(Some(flushed)),
    }
  }
}

#[tonic::async_trait]
impl DropService for DDropServer {
  type RunStream = ReceiverStream<Result<ToDrop, Status>>;
  async fn run(
    &self,
    request: Request<Streaming<FromDrop>>,
  ) -> Result<Response<Self::RunStream>, Status> {
    let receiver = self
      .receiver
      .lock()
      .unwrap()
      .take()
      .ok_or_else(|| Status::already_exists("drop already connected"))?;
    let source_credits_tx = self.source_credits_tx.lock().unwrap().take();
    let shared = &self.shared;
    let batcher = Batcher {
      id: self.id,
      next_stage: self.next_stage,
      log: BatchWriter::new(
        log_prefix(&self.id),
        shared.dkvs.clone(),
        &shared.alive,
        Some(self.log_batches),
      ),
      final_output: self.final_output.as_ref().map(|(dest, task)| {
        BatchWriter::new(output_prefix(dest, *task), shared.dkvs.clone(), &shared.alive, None)
      }),
      log_outputs: self.log_outputs && self.final_output.is_none(),
      is_source: self.is_source,
      source_credits_tx,
      shared: shared.clone(),
      audit: self.audit.clone(),
      pending_source: Vec::new(),
      pending_source_count: 0,
      pending_stage: Vec::new(),
      pending_stage_count: 0,
      stdout_tx: None,
      stdout_handle: None,
    };
    let flushed = self.flushed.lock().unwrap().take();
    tokio::spawn(async move {
      batcher.run(request.into_inner()).await;
      drop(flushed);
    });

    Ok(ReceiverStream::new(receiver).into())
  }
}

struct StageItem {
  local_batch_id: u64,
  packed_inputs: Bytes,
  packed_outputs: Bytes,
  counts_le: Bytes,
  input_count: usize,
  output_count: usize,
}

/// one drop run's outputs, flushed in batches: its durable log and (final stage) its output are
/// written to DKVS before the inputs are marked done and acked, and before outputs move on
struct Batcher {
  id: Uuid,
  next_stage: usize,
  log: BatchWriter,
  final_output: Option<BatchWriter>,
  /// write `O` lines (see DDropServer::log_outputs); never for the final stage, whose outputs
  /// are stored as the job's result instead
  log_outputs: bool,
  is_source: bool,
  source_credits_tx: Option<DropSender>,
  shared: DropShared,
  audit: Arc<Audit>,
  pending_source: Vec<(u64, u32, Bytes)>,
  pending_source_count: usize,
  pending_stage: Vec<StageItem>,
  pending_stage_count: usize,
  stdout_tx: Option<std_mpsc::SyncSender<Bytes>>,
  stdout_handle: Option<JoinHandle<()>>,
}

impl Batcher {
  async fn run(mut self, mut from_drop: Streaming<FromDrop>) {
    if let Some(out) = &mut self.final_output {
      if let Err(e) = out.open().await {
        log_msg(&format!("failed to open final output: {e}"));
      }
      let (tx, rx) = std_mpsc::sync_channel::<Bytes>(64);
      match std::thread::Builder::new()
        .name("final-stdout".into())
        .spawn(move || {
          let stdout = std::io::stdout();
          while let Ok(buf) = rx.recv() {
            if !buf.is_empty() {
              let mut lock = stdout.lock();
              let _ = lock.write_all(&buf);
              let _ = lock.flush();
            }
          }
        }) {
        Ok(handle) => {
          self.stdout_tx = Some(tx);
          self.stdout_handle = Some(handle);
        }
        Err(e) => {
          log_msg(&format!("failed to spawn final stdout thread: {e}"));
        }
      }
    }

    let batch = self.shared.batch;
    let mut deadline = None;
    loop {
      tokio::select! {
        msg = from_drop.next() => match msg {
          Some(Ok(FromDrop { source: Some(SourceBatch { first_line, count, raw_lines, eof }), .. })) => {
            if count > 0 {
              self.pending_source.push((first_line, count, raw_lines));
              self.pending_source_count += count as usize;
            }
            if eof {
              self.flush_source().await;
              deadline = None;
              self.shared.source_done.store(true, Ordering::Relaxed);
            } else if self.pending_source_count >= batch.max_entries {
              self.flush_source().await;
              deadline = None;
            } else if deadline.is_none() && self.pending_source_count > 0 {
              deadline = Some(Instant::now() + batch.max_delay);
            }
          }
          Some(Ok(FromDrop {
            inputs,
            counts,
            outputs,
            batch_id,
            packed_inputs,
            packed_outputs,
            counts_le,
            source: None,
          })) => {
            let (packed_inputs, packed_outputs, counts_le) =
              if packed_inputs.is_empty() && !inputs.is_empty() {
                if inputs.len() != counts.len()
                  || counts.iter().map(|&c| c as usize).sum::<usize>() != outputs.len()
                {
                  log_msg("malformed legacy FromDrop: inputs, counts and outputs don't line up");
                  continue;
                }
                let mut in_b = PackedTidsBuilder::with_capacity(inputs.len() * 16 + 4);
                for id in &inputs {
                  in_b.push(id);
                }
                let mut out_b = PackedBatchBuilder::with_capacity(outputs.len() * 64 + 4);
                for t in &outputs {
                  out_b.push(&t.id, &t.key, &t.value);
                }
                let mut c_b = BytesMut::with_capacity(counts.len() * 4);
                for c in counts {
                  push_count_le(&mut c_b, c);
                }
                (in_b.finish(), out_b.finish(), c_b.freeze())
              } else {
                (packed_inputs, packed_outputs, counts_le)
              };

            let (Some(in_ref), Some(out_ref), Some(counts_iter)) = (
              PackedTidsRef::parse(&packed_inputs),
              PackedBatchRef::parse(&packed_outputs),
              counts_from_le(&counts_le),
            ) else {
              log_msg("malformed packed FromDrop: failed to parse packed buffers");
              continue;
            };
            let input_count = in_ref.len() as usize;
            let output_count = out_ref.len() as usize;
            if counts_iter.len() != input_count
              || counts_iter.map(|c| c as usize).sum::<usize>() != output_count
            {
              log_msg("malformed packed FromDrop: inputs, counts and outputs don't line up");
              continue;
            }

            if input_count > 0 || batch_id != 0 {
              self.pending_stage.push(StageItem {
                local_batch_id: batch_id,
                packed_inputs,
                packed_outputs,
                counts_le,
                input_count,
                output_count,
              });
              self.pending_stage_count += input_count;
            }
            if self.pending_stage_count >= batch.max_entries {
              self.flush_stage().await;
              deadline = None;
            } else if deadline.is_none() && !self.pending_stage.is_empty() {
              deadline = Some(Instant::now() + batch.max_delay);
            }
          }
          Some(Err(e)) => {
            log_msg(&format!("drop stream failed: {e}"));
            break;
          }
          None => break,
        },
        _ = tokio::time::sleep_until(deadline.unwrap_or_else(Instant::now)), if deadline.is_some() => {
          self.flush_source().await;
          self.flush_stage().await;
          deadline = None;
        }
      }
    }

    // whatever the drop sent before it exited still counts as processed
    self.flush_source().await;
    self.flush_stage().await;

    // flush async audit trail and drain background stdout writer before resolving `flushed`
    let audit = self.audit.clone();
    let _ = tokio::task::spawn_blocking(move || audit.flush()).await;
    drop(self.stdout_tx.take());
    if let Some(handle) = self.stdout_handle.take() {
      let _ = tokio::task::spawn_blocking(move || {
        let _ = handle.join();
      })
      .await;
    }
  }

  async fn flush_source(&mut self) {
    if self.pending_source.is_empty() {
      return;
    }
    let chunks = std::mem::take(&mut self.pending_source);
    let total_count = std::mem::take(&mut self.pending_source_count);
    let exactly_once = matches!(**self.shared.mode.load(), Mode::ExactlyOnce(()));

    // 1. Durable log: compact coalesced range lines `P\tfirst-last\n`
    if exactly_once {
      let mut log_buf = Vec::with_capacity(64);
      let mut range: Option<(u64, u64)> = None;
      for &(first, count, _) in &chunks {
        if count == 0 {
          continue;
        }
        let last = first + count as u64 - 1;
        match &mut range {
          Some((_, cur_last)) if *cur_last + 1 == first => {
            *cur_last = last;
          }
          Some((cur_first, cur_last)) => {
            encode_processed_range(*cur_first, *cur_last, &mut log_buf);
            *cur_first = first;
            *cur_last = last;
          }
          None => {
            range = Some((first, last));
          }
        }
      }
      if let Some((cur_first, cur_last)) = range {
        encode_processed_range(cur_first, cur_last, &mut log_buf);
      }
      if !log_buf.is_empty()
        && let Err(e) = self.log.write_bytes(Bytes::from(log_buf)).await
      {
        log_msg(&format!("failed to durably log source inputs: {e}"));
      }
    }

    // 2. Offload raw-byte Audit formatting + disk write to background thread (zero alloc on Tokio)
    let mut stamp = Vec::with_capacity(32);
    audit::format_timestamp(&mut stamp);
    let audit_chunks: Vec<(u64, Bytes)> = chunks.iter().map(|(f, _, b)| (*f, b.clone())).collect();
    self.audit.write_with(move |audit_buf| {
      let mut ibuf = itoa::Buffer::new();
      for (first_line, raw_lines) in audit_chunks {
        for (i, line) in source::iter_raw_lines(&raw_lines).enumerate() {
          let n = first_line + i as u64;
          let key = ibuf.format(n).as_bytes();
          let tid = Tid::line_only(n);
          audit::write_output_line(audit_buf, &stamp, &tid, key, line, &tid);
        }
      }
    });

    // 3. Forward each raw chunk directly to forwarder (backpressure propagates to source credits)
    for (first_line, count, raw_lines) in chunks {
      if !self
        .shared
        .forward_source(self.id, self.next_stage, first_line, count, raw_lines)
        .await
      {
        log_msg("forwarder gone");
        break;
      }
    }

    // 4. Return credits to drainstorm_source
    if total_count > 0
      && let Some(tx) = &self.source_credits_tx
      && tx
        .send(Ok(ToDrop {
          msg: Some(to_drop::Msg::Credits(
            u32::try_from(total_count).unwrap_or(u32::MAX),
          )),
        }))
        .await
        .is_err()
    {
      log_msg("source credits channel closed");
    }
  }

  async fn flush_stage(&mut self) {
    if self.pending_stage.is_empty() {
      return;
    }
    let items = std::mem::take(&mut self.pending_stage);
    let total_inputs = std::mem::take(&mut self.pending_stage_count);
    let exactly_once = matches!(**self.shared.mode.load(), Mode::ExactlyOnce(()));

    // 1. Parse all input tids once into a single Vec<Tid>
    let mut input_tids = Vec::with_capacity(total_inputs);
    for item in &items {
      if let Some(in_ref) = PackedTidsRef::parse(&item.packed_inputs) {
        for id_wire in in_ref.iter() {
          input_tids.push(Tid::from_wire(id_wire).unwrap_or_default());
        }
      }
    }

    // 2. Final stage: build one contiguous Bytes buffer of `value\n` lines
    let final_bytes = self.final_output.as_ref().map(|_| {
      let est: usize = items.iter().map(|it| it.packed_outputs.len()).sum();
      let mut buf = BytesMut::with_capacity(est);
      for item in &items {
        if let Some(out_ref) = PackedBatchRef::parse(&item.packed_outputs) {
          for t in out_ref.iter() {
            buf.extend_from_slice(t.value);
            buf.put_u8(b'\n');
          }
        }
      }
      buf.freeze()
    });

    // 3. Exactly-once durable log: compact P lines + raw O lines (non-final stages)
    let log_bytes = exactly_once.then(|| {
      let est_out: usize = if self.log_outputs {
        items.iter().map(|it| it.packed_outputs.len()).sum()
      } else {
        0
      };
      let mut log_buf = Vec::with_capacity(input_tids.len() * 8 + est_out);
      encode_processed_tids(&input_tids, &mut log_buf);
      if self.log_outputs {
        for item in &items {
          if let Some(out_ref) = PackedBatchRef::parse(&item.packed_outputs) {
            for t in out_ref.iter() {
              if let Some(tid) = t.tid() {
                encode_output_raw(&tid, t.key, t.value, &mut log_buf);
              }
            }
          }
        }
      }
      Bytes::from(log_buf)
    });

    // 4. Write final output and durable log concurrently to DKVS
    let store_output = async {
      if let (Some(out), Some(bytes)) = (&mut self.final_output, &final_bytes)
        && let Err(e) = out.write_bytes(bytes.clone()).await
      {
        log_msg(&format!("failed to store final output: {e}"));
      }
    };
    let store_log = async {
      if let Some(bytes) = log_bytes
        && let Err(e) = self.log.write_bytes(bytes).await
      {
        // still done in memory (the cell never fails); only a restart elsewhere loses it
        log_msg(&format!("failed to durably log inputs: {e}"));
      }
    };
    tokio::join!(store_output, store_log);

    // 5. Send final output to non-blocking background stdout writer thread
    if let Some(bytes) = final_bytes
      && !bytes.is_empty()
      && let Some(tx) = &self.stdout_tx
    {
      match tx.try_send(bytes) {
        Ok(()) => {}
        Err(std_mpsc::TrySendError::Full(buf)) => {
          let tx = tx.clone();
          let _ = tokio::task::spawn_blocking(move || {
            let _ = tx.send(buf);
          })
          .await;
        }
        Err(std_mpsc::TrySendError::Disconnected(_)) => {}
      }
    }

    // 6. Mark inputs done in TidSet before releasing in_progress
    if exactly_once && !self.is_source {
      let mut done = self.shared.done.lock().unwrap();
      let done = done.entry(self.id).or_default();
      for &tid in &input_tids {
        done.insert(tid);
      }
    }

    // 7. Offload raw-byte Audit formatting + disk write to background thread
    let total_outputs: usize = items.iter().map(|it| it.output_count).sum();
    if total_outputs > 0 {
      let mut stamp = Vec::with_capacity(32);
      audit::format_timestamp(&mut stamp);
      let audit_items: Vec<(Bytes, Bytes, usize)> = items
        .iter()
        .map(|it| (it.counts_le.clone(), it.packed_outputs.clone(), it.input_count))
        .collect();
      let audit_tids = input_tids.clone();
      self.audit.write_with(move |audit_buf| {
        let mut tid_idx = 0usize;
        for (counts_le, packed_outputs, input_count) in audit_items {
          let Some(counts) = counts_from_le(&counts_le) else {
            tid_idx += input_count;
            continue;
          };
          let Some(out_ref) = PackedBatchRef::parse(&packed_outputs) else {
            tid_idx += input_count;
            continue;
          };
          let mut out_iter = out_ref.iter();
          for c in counts {
            let in_tid = audit_tids.get(tid_idx).copied().unwrap_or_default();
            tid_idx += 1;
            for _ in 0..c {
              if let Some(t) = out_iter.next() {
                let out_tid = t.tid().unwrap_or_default();
                audit::write_output_line(audit_buf, &stamp, &out_tid, t.key, t.value, &in_tid);
              }
            }
          }
        }
      });
    }

    // 8. Forward packed outputs before releasing in_progress, so outstanding never dips to 0
    if self.final_output.is_none() && total_outputs > 0 {
      let out_batches: Vec<Bytes> = items
        .iter()
        .filter(|it| it.output_count > 0)
        .map(|it| it.packed_outputs.clone())
        .collect();
      if !self
        .shared
        .forward_packed(self.id, self.next_stage, out_batches, total_outputs)
        .await
      {
        log_msg("forwarder gone");
      }
    }

    // 9. Release in_progress and send grouped batch-ID Acks
    let mut groups: Vec<(AckSender, Vec<u64>)> = Vec::new();
    let mut push_ack = |tx: AckSender, upstream_batch_id: u64| {
      match groups.iter_mut().find(|(g, _)| g.same_channel(&tx)) {
        Some((_, ids)) => ids.push(upstream_batch_id),
        None => groups.push((tx, vec![upstream_batch_id])),
      }
    };
    {
      let mut ip = self.shared.in_progress.lock().unwrap();
      if let Some(this_drop) = ip.get_mut(&self.id) {
        if exactly_once {
          for item in &items {
            if let Some(pb) = this_drop.batches.remove(&item.local_batch_id) {
              let ready = pb
                .gate
                .as_ref()
                .is_none_or(|rem| rem.fetch_sub(1, Ordering::AcqRel) == 1);
              if ready {
                push_ack(pb.ack_tx, pb.upstream_batch_id);
              }
            }
          }
          for tid in &input_tids {
            this_drop.tids.remove(tid);
            if let Some(waiters) = this_drop.dup_waiters.remove(tid) {
              for w in waiters {
                if w.remaining.fetch_sub(1, Ordering::AcqRel) == 1 {
                  push_ack(w.ack_tx, w.upstream_batch_id);
                }
              }
            }
          }
        }
        this_drop.tuple_count = this_drop.tuple_count.saturating_sub(total_inputs);
      }
    }
    for (tx, batch_ids) in groups {
      let ack = Ack {
        ids: Vec::new(),
        batch_ids,
        status: AckStatus::Ok as i32,
      };
      if tx.send(Ok(ack)).await.is_err() {
        log_msg("upstream ack stream closed");
      }
    }
  }
}

/// everything logged here is something going wrong (or about to), so warn
fn log_msg(msg: &str) {
  tracing::warn!("{msg}");
}
