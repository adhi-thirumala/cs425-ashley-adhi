use std::{
  net::SocketAddr,
  sync::{
    Arc, Mutex,
    atomic::{AtomicU64, AtomicUsize, Ordering},
  },
  time::{Duration, Instant},
};

use arc_swap::ArcSwap;
use bytes::Bytes;
use dkvs_client::{Client, Consistency, Options, new_ring};
use drainstorm_drop::socket_path;
use drainstorm_shared::{
  Ack, AckStatus, DropId, DropRate, DropSpec, DropStarted, PackedToDrop, ProcessRequest,
  Rejection, ReportRatesRequest, Stage, TaskDiedRequest, ToDrop, Topology, TupleId,
  audit::Audit,
  cell_service_client::CellServiceClient,
  cell_service_server::CellService,
  drop_service_server::DropServiceServer,
  eye_service_client::EyeServiceClient,
  mode::Mode,
  packed::{PackedBatchBuilder, PackedBatchRef},
  tid::Tid,
  to_drop,
};
use local_ip_address::local_ip;
use tokio::{
  net::UnixListener,
  process::{Child, Command},
  sync::{RwLock, mpsc, oneshot},
  task::JoinSet,
};
use tokio_stream::{
  StreamExt,
  wrappers::{ReceiverStream, UnixListenerStream},
};
use tonic::{
  Request, Response, Status, Streaming,
  transport::{Channel, Server},
};
use uuid::Uuid;

use crate::{
  drop_server::{DDropServer, DropConfig},
  drops::{DropInfo, Drops, next_instance},
  durable_log::replay_log,
  forwarder::{ack_logger, forwarder},
  source,
  topology::Topo,
  types::{
    Alive, CellInfo, Cells, Done, DropSender, DropServerHandle, DropShared, DupWaiter, Forward,
    InProgress, Outstanding, PendingBatch, Rejections, SharedMode,
  },
};

const STREAM_WINDOW_BYTES: u32 = 8 * 1024 * 1024;
const CONN_WINDOW_BYTES: u32 = 16 * 1024 * 1024;
const MAX_MSG_BYTES: usize = 32 * 1024 * 1024;

fn next_local_batch_id() -> u64 {
  static NEXT: AtomicU64 = AtomicU64::new(1);
  NEXT.fetch_add(1, Ordering::Relaxed)
}

async fn connect_cells(machines: &[dshared::Machine], cell_port: u16) -> anyhow::Result<Cells> {
  Ok(
    dshared::grpc::lazy_channels(machines, cell_port, |e| {
      e.tcp_nodelay(true)
        .initial_stream_window_size(Some(STREAM_WINDOW_BYTES))
        .initial_connection_window_size(Some(CONN_WINDOW_BYTES))
        .http2_adaptive_window(true)
    })
    .await?
    .into_iter()
    .map(|(vm, channel)| {
      (
        vm,
        CellServiceClient::new(channel)
          .max_decoding_message_size(MAX_MSG_BYTES)
          .max_encoding_message_size(MAX_MSG_BYTES),
      )
    })
    .collect(),
  )
}

async fn connect_eye(
  machines: &[dshared::Machine],
  leader: u64,
  eye_port: u16,
) -> anyhow::Result<EyeServiceClient<Channel>> {
  Ok(EyeServiceClient::new(
    dshared::grpc::lazy_channels(
      std::slice::from_ref(
        machines
          .iter()
          .find(|m| u64::from(m.machine_number) == leader)
          .ok_or_else(|| anyhow::anyhow!("leader vm {leader} not in machines file"))?,
      ),
      eye_port,
      |e| e,
    )
    .await?
    .remove(&leader)
    .ok_or_else(|| anyhow::anyhow!("could not resolve leader vm {leader}"))?,
  ))
}

pub struct DCellServer {
  topology: Arc<ArcSwap<Topo>>,
  drops: Arc<RwLock<Drops>>,
  info: CellInfo,
  shared: DropShared,
  upstreams: Mutex<JoinSet<()>>,
  eye: EyeServiceClient<Channel>,
  rejections: Rejections,
}

impl DCellServer {
  pub async fn new(info: CellInfo) -> anyhow::Result<Self> {
    let machines = dshared::into_machines(&info.machines).await?;
    let cells = connect_cells(&machines, info.cell_port).await?;

    let (ring, _) = new_ring(&info.machines).await?;
    let dkvs: Client = Client::new(
      ring,
      Options {
        replication: 3,
        r: 2,
        w: 2,
        consistency: Consistency::Strong,
        addr: SocketAddr::new(local_ip()?, info.cell_port),
      },
    )?;

    let topology = Arc::new(ArcSwap::from_pointee(Topo::new(Topology::default())));
    let mode = Arc::new(ArcSwap::from_pointee(Mode::Plain(())));
    let eye = connect_eye(&machines, info.leader, info.eye_port).await?;
    let alive: Alive = dkvs.ring().values().copied().collect();
    let done = Done::default();
    let outstanding = Outstanding::default();
    let (acked, acked_rx) = mpsc::unbounded_channel();
    tokio::spawn(ack_logger(acked_rx, dkvs.clone(), alive.clone(), info.batch));
    let (forward, forward_rx) = mpsc::channel(1024);
    tokio::spawn(forwarder(
      forward_rx,
      topology.clone(),
      cells,
      outstanding.clone(),
      acked,
    ));

    let drops = Arc::new(RwLock::new(Drops::default()));
    let rejections = Rejections::default();
    let shared = DropShared {
      in_progress: InProgress::default(),
      forward,
      outstanding,
      source_done: Default::default(),
      mode,
      dkvs,
      alive,
      done,
      batch: info.batch,
    };
    tokio::spawn(report_rates(
      drops.clone(),
      u64::from(info.vm),
      eye.clone(),
      rejections.clone(),
      shared.clone(),
    ));

    Ok(Self {
      topology,
      drops,
      info,
      upstreams: Mutex::new(JoinSet::new()),
      eye,
      rejections,
      shared,
    })
  }
}

async fn teardown_drop(info: DropInfo) {
  if let Some(feeder) = info.feeder {
    feeder.abort();
  }
  info.audit.log("task stopped (killed by the cell)");
  let _ = info.kill.send(());
  let _ = info.watcher.await;
}

const DRAIN_TIMEOUT: Duration = Duration::from_secs(30);

/// ends a draining drop's input stream, waits for it to exit (killing it after DRAIN_TIMEOUT),
/// then cleans up what its watcher skips: the drop already left `drops`, so the watcher
/// doesn't own its socket (and it reports a "death" the eye ignores, since it's not live)
async fn finish_drain(id: Uuid, info: DropInfo, in_progress: InProgress) {
  let DropInfo {
    sender,
    kill,
    mut watcher,
    feeder,
    audit,
    ..
  } = info;
  if let Some(feeder) = feeder {
    feeder.abort();
  }
  drop(sender);
  if tokio::time::timeout(DRAIN_TIMEOUT, &mut watcher).await.is_err() {
    log(&format!("drop {id} didn't finish draining in {DRAIN_TIMEOUT:?}; killing it"));
    audit.log(format_args!("drain timed out after {DRAIN_TIMEOUT:?}; killed"));
    let _ = kill.send(());
    let _ = watcher.await;
  } else {
    audit.log("task drained and exited");
  }
  let _ = tokio::fs::remove_file(socket_path(&id)).await;
  in_progress.lock().unwrap().remove(&id);
}

/// how long a dead drop's last flush (its pending log + outputs) may take before the cell moves
/// on anyway; DKVS is always up, so this only bounds a stuck put
const FLUSH_WAIT: Duration = Duration::from_secs(10);

async fn watch_drop(
  id: Uuid,
  instance: u64,
  vm: u64,
  pid: u32,
  mut child: Child,
  server: DropServerHandle,
  flushed: oneshot::Receiver<()>,
  kill: oneshot::Receiver<()>,
  drops: Arc<RwLock<Drops>>,
  shared: DropShared,
  mut eye: EyeServiceClient<Channel>,
  audit: Arc<Audit>,
) {
  let died = tokio::select! {
    _ = kill => {
      if let Err(e) = child.kill().await {
        log(&format!("failed to kill drop {id}: {e}"));
      }
      false
    }
    status = child.wait() => {
      log(&format!("drop {id} exited on its own: {status:?}"));
      audit.log(format_args!("task exited on its own: {status:?}"));
      true
    }
  };

  let owns_socket = !died || drops.write().await.remove_instance(&id, instance);

  server.abort();
  let _ = server.await;
  // the run's last batch (whatever the drop sent before exiting) is logged and forwarded before
  // anyone restarts it: a restarted run must find it in DKVS and be the log's only writer
  if tokio::time::timeout(FLUSH_WAIT, flushed).await.is_err() {
    log(&format!("drop {id}'s last flush didn't finish in {FLUSH_WAIT:?}"));
  }
  if owns_socket {
    let _ = tokio::fs::remove_file(socket_path(&id)).await;
    shared.in_progress.lock().unwrap().remove(&id);
  }
  // exactly-once: the outputs this run still owes the next stage are in its DKVS log; the
  // restarted run resends the unacked ones from there, not this cell
  if matches!(**shared.mode.load(), Mode::ExactlyOnce(()))
    && shared.forward.send(Forward::Forget(id)).await.is_err()
  {
    log("forwarder gone");
  }

  if died {
    let mut backoff = Duration::from_millis(100);
    loop {
      let request = Request::new(TaskDiedRequest {
        id: Some(DropId {
          uuid: id.as_bytes().to_vec(),
        }),
        vm,
        pid,
      });
      match eye.task_died(request).await {
        Ok(_) => break,
        Err(e) => {
          log(&format!(
            "telling eye drop {id} died failed: {e}; retrying in {backoff:?}"
          ));
          tokio::time::sleep(backoff).await;
          backoff = (backoff * 2).min(Duration::from_secs(2));
        }
      }
    }
  }
}

const RATE_PERIOD: Duration = Duration::from_secs(1);

/// every RATE_PERIOD, reports to the eye each local drop's input rate (tuples/sec), the
/// duplicates rejected since the last report, and how much work the cell still has outstanding
/// (the eye ends the run once that's 0 everywhere and the source is done)
async fn report_rates(
  drops: Arc<RwLock<Drops>>,
  vm: u64,
  mut eye: EyeServiceClient<Channel>,
  rejections: Rejections,
  shared: DropShared,
) {
  let mut tick = tokio::time::interval(RATE_PERIOD);
  let mut last = Instant::now();
  let mut was_busy = false;
  let mut sent_source_done = false;
  loop {
    tick.tick().await;
    let now = Instant::now();
    let secs = (now - last).as_secs_f64();
    last = now;

    // rates are sent in every mode (the leader's audit trail logs every task's rate each second;
    // the eye only autoscales on them in autoscale mode)
    let rates: Vec<_> = drops
      .read()
      .await
      .take_counts()
      .into_iter()
      .map(|(id, n)| DropRate {
        id: Some(DropId {
          uuid: id.as_bytes().to_vec(),
        }),
        tuples_per_sec: n as f64 / secs,
      })
      .collect();
    let rejections = std::mem::take(&mut *rejections.lock().unwrap());
    let in_progress: usize = shared
      .in_progress
      .lock()
      .unwrap()
      .values()
      .map(|d| d.tuple_count)
      .sum();
    let outstanding = in_progress as u64 + shared.outstanding.load(Ordering::Relaxed);
    let busy = outstanding > 0;
    let source_done = shared.source_done.load(Ordering::Relaxed);
    if !source_done {
      sent_source_done = false;
    }
    // one more report after going idle, so the eye doesn't keep this cell's last busy report
    if rates.is_empty()
      && rejections.is_empty()
      && !busy
      && !was_busy
      && (!source_done || sent_source_done)
    {
      continue;
    }
    let request = ReportRatesRequest {
      vm,
      rates,
      rejections,
      outstanding,
      source_done,
    };
    match eye.report_rates(request).await {
      Ok(_) => {
        was_busy = busy;
        if source_done {
          sent_source_done = true;
        }
      }
      Err(e) => log(&format!("failed to report rates: {e}")),
    }
  }
}

fn get_uuid(drop_id: DropId) -> Result<Uuid, Status> {
  Ok(
    uuid::Uuid::from_slice(&drop_id.uuid)
      .map_err(|_| Status::invalid_argument("DropId must be 16 bytes"))?,
  )
}

struct NewDrop {
  server: DropServerHandle,
  /// resolves once the run's last batch is flushed
  flushed: oneshot::Receiver<()>,
  child: Child,
  sender: DropSender,
  started: DropStarted,
  audit: Arc<Audit>,
}

async fn create_drop(
  config: DropConfig,
  stage: Stage,
  mode: Mode,
  shared: DropShared,
) -> Result<NewDrop, Status> {
  let id = config.id;
  let audit = Arc::new(
    Audit::create(&format!("task_{id}"))
      .map_err(|e| Status::internal(format!("can't create audit trail: {e}")))?,
  );
  let socket_path = socket_path(&id);
  match tokio::fs::remove_file(&socket_path).await {
    Ok(()) => {}
    Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
    Err(e) => return Err(e.into()),
  }
  let (sender, receiver) = mpsc::channel(128);
  let (flushed_tx, flushed) = oneshot::channel();
  // Only give `DDropServer` a sender clone for the source drop (for `ToDrop::Credits`). Stage
  // drops rely on `finish_drain` dropping the sole `DropInfo::sender` to EOF the stream.
  let source_credits_tx = config.is_source.then(|| sender.clone());

  let drop_server = tokio::spawn(
    Server::builder()
      .initial_stream_window_size(Some(STREAM_WINDOW_BYTES))
      .initial_connection_window_size(Some(CONN_WINDOW_BYTES))
      .http2_adaptive_window(Some(true))
      .add_service(
        DropServiceServer::new(DDropServer::new(
          config,
          receiver,
          source_credits_tx,
          shared,
          audit.clone(),
          flushed_tx,
        ))
        .max_decoding_message_size(MAX_MSG_BYTES)
        .max_encoding_message_size(MAX_MSG_BYTES),
      )
      .serve_with_incoming(UnixListenerStream::new(UnixListener::bind(&socket_path)?)),
  );

  let mut child = match Command::new(&stage.exe)
    .args([mode.to_string(), id.to_string()])
    .args(&stage.args)
    .spawn()
  {
    Ok(child) => child,
    Err(e) => {
      drop_server.abort();
      let _ = tokio::fs::remove_file(&socket_path).await;
      return Err(e.into());
    }
  };

  let pid = match child.id() {
    Some(pid) => pid,
    None => {
      let _ = child.wait().await;
      drop_server.abort();
      let _ = tokio::fs::remove_file(&socket_path).await;
      return Err(Status::internal("Drop exited before reporting a pid"));
    }
  };

  Ok(NewDrop {
    server: drop_server,
    flushed,
    child,
    sender,
    started: DropStarted {
      pid,
      audit_file: audit.path().display().to_string(),
    },
    audit,
  })
}

#[tonic::async_trait]
impl CellService for DCellServer {
  async fn start_job(&self, request: Request<DropSpec>) -> Result<Response<DropStarted>, Status> {
    let info = request.into_inner();
    let id = info
      .id
      .ok_or_else(|| Status::invalid_argument("Missing id"))?;
    let id = get_uuid(id)?;
    let mut stage = info
      .stage
      .ok_or_else(|| Status::invalid_argument("Missing stage"))?;
    let mode = info
      .mode
      .ok_or_else(|| Status::invalid_argument("Missing mode"))?
      .mode
      .ok_or_else(|| Status::invalid_argument("Missing mode?????"))?;
    let topology = Topo::new(
      info
        .topology
        .ok_or_else(|| Status::invalid_argument("Missing topology"))?,
    );
    let next_stage = topology
      .next_stage_of(&id)
      .ok_or_else(|| Status::invalid_argument("drop is not in the topology it was started with"))?;

    // Direct-reading source: verify readability up front and pass `--file` (and optional `--rate`)
    // directly to `drainstorm_source` so there is no cell->source echo round-trip.
    let is_source = if let Some(spec) = info.source {
      source::check_readable(&spec.file).await?;
      stage.args.push("--file".to_owned());
      stage.args.push(spec.file);
      if let Some(r) = spec.rate.filter(|&r| r > 0) {
        stage.args.push("--rate".to_owned());
        stage.args.push(r.to_string());
      }
      self.shared.source_done.store(false, Ordering::Relaxed);
      true
    } else {
      false
    };

    let old = self.drops.write().await.remove(&id);
    if let Some(old) = old {
      teardown_drop(old).await;
    }

    let replayed = replay_log(&id, &self.shared.dkvs, &self.shared.alive).await?;
    let replayed_count = replayed.done.len();
    self
      .shared
      .done
      .lock()
      .unwrap()
      .entry(id)
      .or_default()
      .extend(replayed.done);

    let (exe, args) = (stage.exe.clone(), stage.args.clone());
    let NewDrop {
      server,
      flushed,
      child,
      sender,
      started,
      audit,
    } = create_drop(
      DropConfig {
        id,
        next_stage,
        final_output: info.final_output.map(|f| (f.dkvs_dest_file, f.output_task)),
        log_batches: replayed.log_batches,
        log_outputs: !is_source,
        is_source,
      },
      stage,
      mode.clone(),
      self.shared.clone(),
    )
    .await
    .map_err(|e| Status::internal(format!("Failed to start drop: {e}")))?;
    audit.log(format_args!(
      "task {} {id}: vm {} pid {} op_exe {exe:?} args {args:?} mode {mode}; replayed from its \
       DKVS log: {replayed_count} processed inputs, {} outputs not yet acked (resending)",
      if info.restart { "restarted" } else { "started" },
      self.info.vm,
      started.pid,
      replayed.unacked.len(),
    ));

    self.topology.store(Arc::new(topology));
    self.shared.mode.store(Arc::new(mode));

    let mut drops = self.drops.write().await;
    let instance = next_instance();
    let (kill, kill_rx) = oneshot::channel();
    let watcher = tokio::spawn(watch_drop(
      id,
      instance,
      u64::from(self.info.vm),
      started.pid,
      child,
      server,
      flushed,
      kill_rx,
      self.drops.clone(),
      self.shared.clone(),
      self.eye.clone(),
      audit.clone(),
    ));
    drops.add(
      id,
      DropInfo {
        sender,
        kill,
        watcher,
        instance,
        feeder: None,
        received: Default::default(),
        audit,
      },
    );
    drop(drops);

    // the outputs an earlier run logged but the next stage never acked; the next stage rejects
    // any it did process (as duplicates) and acks them
    if !self.shared.forward_tuples(id, next_stage, replayed.unacked).await {
      log("forwarder gone");
    }

    Ok(started.into())
  }

  async fn stop_job(&self, request: Request<DropId>) -> Result<Response<()>, Status> {
    teardown_drop(
      self
        .drops
        .write()
        .await
        .remove(&get_uuid(request.into_inner())?)
        .ok_or_else(|| Status::not_found("No such drop"))?,
    )
    .await;

    Ok(().into())
  }

  // graceful stop (autoscale scale-down). the eye has already taken the drop out of the
  // topology, so upstream sends new tuples elsewhere; this lets the drop finish what it was
  // already given (in autoscale mode those tuples are acked, so they must not be lost)
  async fn drain(&self, request: Request<DropId>) -> Result<Response<()>, Status> {
    let id = get_uuid(request.into_inner())?;
    // removed under the write lock, which waits out any handle_from_cell mid-feed (they feed
    // under the read lock), so nothing can be queued after Drain. from now on tuples for this
    // drop get WrongCell and are resent upstream under the new topology
    let info = self
      .drops
      .write()
      .await
      .remove(&id)
      .ok_or_else(|| Status::not_found("No such drop"))?;
    // the drop processes everything queued before this, flushes its outputs, and exits once
    // the stream ends (when `info.sender`, the last sender, is dropped in finish_drain)
    if info
      .sender
      .send(Ok(ToDrop {
        msg: Some(to_drop::Msg::Drain(())),
      }))
      .await
      .is_err()
    {
      log(&format!("drop {id} was already gone when drained"));
    }
    // returns now: working through the queue can outlast the eye's RPC timeout
    tokio::spawn(finish_drain(id, info, self.shared.in_progress.clone()));
    Ok(().into())
  }

  async fn update_topology(&self, request: Request<Topology>) -> Result<Response<()>, Status> {
    self
      .topology
      .store(Arc::new(Topo::new(request.into_inner())));
    Ok(().into())
  }

  async fn clear_up(&self, _request: Request<()>) -> Result<Response<()>, Status> {
    self.upstreams.lock().unwrap().abort_all();

    for (_, info) in self.drops.write().await.take_all() {
      teardown_drop(info).await;
    }

    self.shared.in_progress.lock().unwrap().clear();
    self.shared.done.lock().unwrap().clear();
    self
      .topology
      .store(Arc::new(Topo::new(Topology::default())));
    self.shared.mode.store(Arc::new(Mode::Plain(())));
    self.shared.source_done.store(false, Ordering::Relaxed);

    if self.shared.forward.send(Forward::Reset).await.is_err() {
      log("forwarder gone");
    }

    Ok(().into())
  }

  type ProcessStream = tokio_stream::wrappers::ReceiverStream<Result<Ack, Status>>;

  // one per cell-cell pair, receiving packed batches, feeding DDropServer, and streaming batch Acks
  async fn process(
    &self,
    request: Request<Streaming<ProcessRequest>>,
  ) -> Result<Response<Self::ProcessStream>, Status> {
    let incoming = request.into_inner();
    let (outgoing, listening) = mpsc::channel(128);

    {
      let mut upstreams = self.upstreams.lock().unwrap();
      while upstreams.try_join_next().is_some() {}
      upstreams.spawn({
        let drops = self.drops.clone();
        let in_progress = self.shared.in_progress.clone();
        let mode = self.shared.mode.clone();
        let done = self.shared.done.clone();
        let rejections = self.rejections.clone();
        async move {
          handle_from_cell(incoming, drops, outgoing, in_progress, mode, done, rejections).await;
        }
      });
    }

    Ok(ReceiverStream::new(listening).into())
  }
}

async fn feed_packed(
  drops: &RwLock<Drops>,
  id: &Uuid,
  local_batch_id: u64,
  payload: Bytes,
  n: u64,
) -> bool {
  // fed while holding the drops read lock: drain takes the write lock to remove the drop
  // before queueing Drain, so no tuple can land behind Drain (where the drop would ignore it)
  let drops = drops.read().await;
  match drops.feed(id) {
    None => false,
    Some((to_drop, received)) => {
      let sent = to_drop
        .send(Ok(ToDrop {
          msg: Some(to_drop::Msg::Packed(PackedToDrop {
            batch_id: local_batch_id,
            payload,
          })),
        }))
        .await
        .is_ok();
      if sent {
        received.fetch_add(n, Ordering::Relaxed);
      }
      sent
    }
  }
}

enum EoAction {
  FeedOriginal {
    local_batch_id: u64,
    count: usize,
  },
  AckNow,
  WaitOnly,
  FeedFiltered {
    local_batch_id: u64,
    payload: Bytes,
    fresh_tids: Vec<Tid>,
  },
}

async fn handle_from_cell(
  mut incoming: Streaming<ProcessRequest>,
  drops: Arc<RwLock<Drops>>,
  outgoing: mpsc::Sender<Result<Ack, Status>>,
  in_progress: InProgress,
  mode: SharedMode,
  done: Done,
  rejections: Rejections,
) {
  let ack_batch = |batch_id: u64, status: AckStatus| {
    Ok(Ack {
      ids: Vec::new(),
      batch_ids: vec![batch_id],
      status: status as i32,
    })
  };

  // "A clean end [to the stream] gives you None"
  while let Some(req) = incoming.next().await {
    let Ok(ProcessRequest {
      dest,
      tuples,
      batch_id,
      packed,
    }) = req
    else {
      log("upstream stream failed");
      break;
    };
    let Some(id) = dest.and_then(|dest| get_uuid(dest).ok()) else {
      log("batch with a missing or bad dest");
      continue;
    };

    // Legacy fallback if a sender still populates `tuples` instead of `packed`
    let packed = if packed.is_empty() && !tuples.is_empty() {
      let est: usize = 4
        + tuples
          .iter()
          .map(|t| 9 + t.id.len() + t.key.len() + t.value.len())
          .sum::<usize>();
      let mut builder = PackedBatchBuilder::with_capacity(est);
      for t in &tuples {
        builder.push(&t.id, &t.key, &t.value);
      }
      builder.finish()
    } else {
      packed
    };

    let Some(batch_ref) = PackedBatchRef::parse(&packed) else {
      log("malformed packed ProcessRequest");
      continue;
    };
    let count = batch_ref.len() as usize;
    if count == 0 {
      if outgoing.send(ack_batch(batch_id, AckStatus::Ok)).await.is_err() {
        log("upstream ack stream closed");
        break;
      }
      continue;
    }

    let Some(audit) = drops.read().await.audit(&id) else {
      log("no local drop for dest");
      if outgoing
        .send(ack_batch(batch_id, AckStatus::WrongCell))
        .await
        .is_err()
      {
        log("upstream ack stream closed");
        break;
      }
      continue;
    };

    let exactly_once = matches!(**mode.load(), Mode::ExactlyOnce(()));

    if !exactly_once {
      // Fast path for Plain / Autoscale: zero-copy feed and immediate batch-ID Ack
      let local_batch_id = next_local_batch_id();
      {
        let mut ip = in_progress.lock().unwrap();
        ip.entry(id).or_default().tuple_count += count;
      }
      let fed = feed_packed(&drops, &id, local_batch_id, packed, count as u64).await;
      if !fed {
        log("drop gone before the tuples could be fed");
        if let Some(this_drop) = in_progress.lock().unwrap().get_mut(&id) {
          this_drop.tuple_count = this_drop.tuple_count.saturating_sub(count);
        }
        continue;
      }
      // At-least-once: acked once in the drop's queue (so a drain can't lose them)
      if outgoing.send(ack_batch(batch_id, AckStatus::Ok)).await.is_err() {
        log("upstream ack stream closed");
        break;
      }
      continue;
    }

    // Exactly-once path: dense TidSet scan with zero-copy fast path when no duplicates exist
    let mut rejected: Vec<(Tid, Vec<u8>, &'static str)> = Vec::new();
    let action = {
      let mut ip = in_progress.lock().unwrap();
      let this_drop = ip.entry(id).or_default();
      let done_guard = done.lock().unwrap();
      let done_set = done_guard.get(&id);

      let mut any_special = false;
      let mut scanned = 0usize;
      for tuple in batch_ref.iter() {
        scanned += 1;
        let Some(tid) = tuple.tid() else {
          any_special = true;
          break;
        };
        if this_drop.tids.contains(&tid) || done_set.is_some_and(|s| s.contains(&tid)) {
          any_special = true;
          break;
        }
      }
      if scanned != count {
        any_special = true;
      }

      if !any_special {
        let mut inserted_count = 0usize;
        for tuple in batch_ref.iter() {
          if let Some(tid) = tuple.tid()
            && this_drop.tids.insert(tid)
          {
            inserted_count += 1;
          }
        }
        let local_batch_id = next_local_batch_id();
        this_drop.batches.insert(
          local_batch_id,
          PendingBatch {
            upstream_batch_id: batch_id,
            ack_tx: outgoing.clone(),
            gate: None,
          },
        );
        this_drop.tuple_count += inserted_count;
        EoAction::FeedOriginal {
          local_batch_id,
          count: inserted_count,
        }
      } else {
        let mut fresh = PackedBatchBuilder::with_capacity(packed.len());
        let mut fresh_tids = Vec::new();
        let mut in_prog_dups = Vec::new();
        for tuple in batch_ref.iter() {
          let Some(tid) = tuple.tid() else {
            log("tuple with a bad id");
            continue;
          };
          if this_drop.tids.contains(&tid) {
            rejected.push((tid, tuple.key.to_vec(), "already in progress"));
            in_prog_dups.push(tid);
          } else if done_set.is_some_and(|s| s.contains(&tid)) {
            rejected.push((tid, tuple.key.to_vec(), "already processed"));
          } else {
            this_drop.tids.insert(tid);
            fresh.push(tuple.id_wire, tuple.key, tuple.value);
            fresh_tids.push(tid);
          }
        }
        if !in_prog_dups.is_empty() {
          in_prog_dups.sort_unstable();
          in_prog_dups.dedup();
        }

        if fresh.is_empty() && in_prog_dups.is_empty() {
          EoAction::AckNow
        } else if fresh.is_empty() {
          let remaining = Arc::new(AtomicUsize::new(in_prog_dups.len()));
          for tid in in_prog_dups {
            this_drop.dup_waiters.entry(tid).or_default().push(DupWaiter {
              ack_tx: outgoing.clone(),
              upstream_batch_id: batch_id,
              remaining: remaining.clone(),
            });
          }
          EoAction::WaitOnly
        } else {
          let local_batch_id = next_local_batch_id();
          let gate = if in_prog_dups.is_empty() {
            None
          } else {
            let remaining = Arc::new(AtomicUsize::new(in_prog_dups.len() + 1));
            for tid in in_prog_dups {
              this_drop.dup_waiters.entry(tid).or_default().push(DupWaiter {
                ack_tx: outgoing.clone(),
                upstream_batch_id: batch_id,
                remaining: remaining.clone(),
              });
            }
            Some(remaining)
          };
          this_drop.batches.insert(
            local_batch_id,
            PendingBatch {
              upstream_batch_id: batch_id,
              ack_tx: outgoing.clone(),
              gate,
            },
          );
          this_drop.tuple_count += fresh_tids.len();
          EoAction::FeedFiltered {
            local_batch_id,
            payload: fresh.finish(),
            fresh_tids,
          }
        }
      }
    };

    // spec: every rejected duplicate goes in the task's audit trail, and (with the vm and task
    // that rejected it) in the leader's, which report_rates sends it on to
    if !rejected.is_empty() {
      audit.log_all(rejected.iter().map(|(tid, key, reason)| {
        format!(
          "rejected duplicate {tid:?} key={:?}: {reason}",
          String::from_utf8_lossy(key)
        )
      }));
      rejections
        .lock()
        .unwrap()
        .extend(rejected.into_iter().map(|(tid, key, reason)| Rejection {
          id: Some(DropId {
            uuid: id.as_bytes().to_vec(),
          }),
          tuple: Some(TupleId {
            path: tid.parts().to_vec(),
          }),
          key: String::from_utf8_lossy(&key).into_owned(),
          reason: reason.to_owned(),
        }));
    }

    match action {
      EoAction::AckNow => {
        if outgoing.send(ack_batch(batch_id, AckStatus::Ok)).await.is_err() {
          log("upstream ack stream closed");
          break;
        }
      }
      EoAction::WaitOnly => {}
      EoAction::FeedOriginal {
        local_batch_id,
        count: n,
      } => {
        let rollback = packed.clone();
        let fed = feed_packed(&drops, &id, local_batch_id, packed, n as u64).await;
        if !fed {
          log("drop gone before the tuples could be fed");
          if let Some(this_drop) = in_progress.lock().unwrap().get_mut(&id) {
            this_drop.batches.remove(&local_batch_id);
            if let Some(r) = PackedBatchRef::parse(&rollback) {
              for t in r.iter() {
                if let Some(tid) = t.tid() {
                  this_drop.tids.remove(&tid);
                }
              }
            }
            this_drop.tuple_count = this_drop.tuple_count.saturating_sub(n);
          }
        }
      }
      EoAction::FeedFiltered {
        local_batch_id,
        payload,
        fresh_tids,
      } => {
        let n = fresh_tids.len();
        let fed = feed_packed(&drops, &id, local_batch_id, payload, n as u64).await;
        if !fed {
          log("drop gone before the tuples could be fed");
          if let Some(this_drop) = in_progress.lock().unwrap().get_mut(&id) {
            this_drop.batches.remove(&local_batch_id);
            for tid in &fresh_tids {
              this_drop.tids.remove(tid);
            }
            this_drop.tuple_count = this_drop.tuple_count.saturating_sub(n);
          }
        }
      }
    }
  }
}

/// everything logged here is something going wrong (or about to), so warn
fn log(msg: &str) {
  tracing::warn!("{msg}");
}
