use std::{
  net::SocketAddr,
  sync::{Arc, Mutex},
  time::{Duration, Instant},
};
use drainstorm_drop::socket_path;

use arc_swap::ArcSwap;
use drainstorm_shared::eye_service_client::EyeServiceClient;
use drainstorm_shared::{
  Ack, AckStatus, DropId, DropRate, DropSpec, DropStarted, ProcessRequest, Rejection, ReportRatesRequest,
  Stage, TaskDiedRequest, ToDrop, Topology,
  cell_service_client::CellServiceClient,
  cell_service_server::CellService,
  drop_service_server::DropServiceServer,
  mode::Mode,
  to_drop::{self},
};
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
use drainstorm_shared::audit::Audit;
use uuid::Uuid;

use crate::{
  drop_server::DDropServer,
  drops::{DropInfo, Drops, next_instance},
  durable_log::replay_log,
  forwarder::forwarder,
  topology::Topo,
  source,
  types::{
    Alive, CellInfo, Cells, Done, DropSender, DropServerHandle, DropShared, Forward, InProgress,
    Rejections, SharedMode,
  },
};

use dkvs_client::{Client, Consistency, Options, new_ring};
use local_ip_address::local_ip;

async fn connect_cells(machines: &[dshared::Machine], cell_port: u16) -> anyhow::Result<Cells> {
  Ok(
    dshared::grpc::lazy_channels(machines, cell_port, |e| e)
      .await?
      .into_iter()
      .map(|(vm, channel)| (vm, CellServiceClient::new(channel)))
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
    let (forward, forward_rx) = mpsc::channel(1024);
    tokio::spawn(forwarder(
      forward_rx,
      topology.clone(),
      cells,
    ));

    let drops = Arc::new(RwLock::new(Drops::default()));
    let rejections = Rejections::default();
    tokio::spawn(report_rates(
      drops.clone(),
      u64::from(info.vm),
      eye.clone(),
      rejections.clone(),
    ));

    Ok(Self {
      topology,
      drops,
      info,
      upstreams: Mutex::new(JoinSet::new()),
      eye,
      rejections,
      shared: DropShared {
        in_progress: InProgress::default(),
        forward,
        mode,
        dkvs,
        alive,
        done,
      },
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

async fn watch_drop(
  id: Uuid,
  instance: u64,
  vm: u64,
  pid: u32,
  mut child: Child,
  server: DropServerHandle,
  kill: oneshot::Receiver<()>,
  drops: Arc<RwLock<Drops>>,
  in_progress: InProgress,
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
  if owns_socket {
    let _ = tokio::fs::remove_file(socket_path(&id)).await;
    in_progress.lock().unwrap().remove(&id);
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

/// every RATE_PERIOD, reports each local drop's input rate (tuples/sec), and the duplicates
/// rejected since the last report, to the eye
async fn report_rates(
  drops: Arc<RwLock<Drops>>,
  vm: u64,
  mut eye: EyeServiceClient<Channel>,
  rejections: Rejections,
) {
  let mut tick = tokio::time::interval(RATE_PERIOD);
  let mut last = Instant::now();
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
    if rates.is_empty() && rejections.is_empty() {
      continue;
    }
    let request = ReportRatesRequest {
      vm,
      rates,
      rejections,
    };
    if let Err(e) = eye.report_rates(request).await {
      log(&format!("failed to report rates: {e}"));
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
  child: Child,
  sender: DropSender,
  started: DropStarted,
  audit: Arc<Audit>,
}

async fn create_drop(
  id: Uuid,
  next_stage: usize,
  stage: Stage,
  mode: Mode,
  shared: DropShared,
  final_output: Option<(String, u64)>,
) -> Result<NewDrop, Status> {
  let audit = Arc::new(
    Audit::create(&format!("task_{id}")).map_err(|e| Status::internal(format!("can't create audit trail: {e}")))?,
  );
  let socket_path = socket_path(&id);
  match tokio::fs::remove_file(&socket_path).await {
    Ok(()) => {}
    Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
    Err(e) => return Err(e.into()),
  }
  let (sender, receiver) = mpsc::channel(128);

  let drop_server = tokio::spawn(
    Server::builder()
      .add_service(DropServiceServer::new(DDropServer::new(
        id,
        next_stage,
        receiver,
        shared,
        audit.clone(),
        final_output,
      )))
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
      return Err(Status::internal("Drop exited before reporting a pid").into());
    }
  };

  Ok(NewDrop {
    server: drop_server,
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
    let stage = info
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
    // opened before spawning so a bad path fails start_job instead of a background task
    let source = match info.source {
      Some(spec) => Some((source::open(&spec.file).await?, spec)),
      None => None,
    };

    let old = self.drops.write().await.remove(&id);
    if let Some(old) = old {
      teardown_drop(old).await;
    }

    let replayed = replay_log(&id, &self.shared.dkvs, &self.shared.alive).await?;
    let replayed_count = replayed.len();
    self.shared.done.lock().unwrap().entry(id).or_default().extend(replayed);

    let (exe, args) = (stage.exe.clone(), stage.args.clone());
    let NewDrop {
      server,
      child,
      sender,
      started,
      audit,
    } = create_drop(
      id,
      next_stage,
      stage,
      mode.clone(),
      self.shared.clone(),
      info
        .final_output
        .map(|f| (f.dkvs_dest_file, f.output_task)),
    )
      .await
      .map_err(|e| Status::internal(format!("Failed to start drop: {e}")))?;
    audit.log(format_args!(
      "task {} {id}: vm {} pid {} op_exe {exe:?} args {args:?} mode {mode}; {replayed_count} \
       processed inputs replayed from its DKVS log",
      if info.restart { "restarted" } else { "started" },
      self.info.vm,
      started.pid,
    ));
    let feeder = source.map(|(lines, spec)| {
      tokio::spawn(source::feed(
        spec,
        lines,
        sender.clone(),
        id,
        self.shared.in_progress.clone(),
      ))
    });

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
      kill_rx,
      self.drops.clone(),
      self.shared.in_progress.clone(),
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
        feeder,
        received: Default::default(),
        audit,
      },
    );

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

    if self.shared.forward.send(Forward::Reset).await.is_err() {
      log("forwarder gone");
    }

    Ok(().into())
  }

  type ProcessStream = tokio_stream::wrappers::ReceiverStream<Result<Ack, Status>>;

  // one per cell-cell pair, receiving tuples, sends them to DDropServer, waits for output, and streams ACKs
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

async fn handle_from_cell(
  mut incoming: Streaming<ProcessRequest>,
  drops: Arc<RwLock<Drops>>,
  outgoing: mpsc::Sender<Result<Ack, Status>>,
  in_progress: InProgress,
  mode: SharedMode,
  done: Done,
  rejections: Rejections,
) {
  // "A clean end [to the stream] gives you None"
  while let Some(req) = incoming.next().await {
    let Ok(req) = req else {
      log("upstream stream failed");
      break;
    };
    let Some(tuple) = req.tuple else {
      log("request missing tuple");
      continue;
    };
    let Some(tuple_id) = tuple.id.clone() else {
      log("tuple missing id");
      continue;
    };
    let Some(dest) = req.dest else {
      log("tuple missing dest");
      continue;
    };
    let Ok(id) = get_uuid(dest) else {
      log("bad dest id");
      continue;
    };
    let Some(audit) = drops.read().await.audit(&id) else {
      log("no local drop for dest");
      let ack = Ack {
        id: Some(tuple_id),
        status: AckStatus::WrongCell as i32,
      };
      if outgoing.send(Ok(ack)).await.is_err() {
        log("upstream ack stream closed");
        break;
      }
      continue;
    };

    let exactly_once = matches!(**mode.load(), Mode::ExactlyOnce(()));

    let duplicate = {
      let mut in_progress = in_progress.lock().unwrap();
      let this_drop = in_progress.entry(id).or_default();
      if exactly_once && let Some(ack_tx) = this_drop.get_mut(&tuple_id.path) {
        // the drop is working on this tuple
        *ack_tx = outgoing.clone();
        Some(false)
      } else if exactly_once
        && done
          .lock()
          .unwrap()
          .get(&id)
          .is_some_and(|set| set.contains(&tuple_id.path))
      {
        // the drop is done with this tuple
        Some(true)
      } else {
        // the drop will work on this tuple
        this_drop.insert(tuple_id.path.clone(), outgoing.clone());
        None
      }
    };
    // spec: every rejected duplicate goes in the task's audit trail, and (with the vm and task
    // that rejected it) in the leader's, which report_rates sends it on to
    if let Some(processed) = duplicate {
      let reason = if processed { "already processed" } else { "already in progress" };
      audit.log(format_args!(
        "rejected duplicate {:?} key={:?}: {reason}",
        tuple_id.path, tuple.key
      ));
      rejections.lock().unwrap().push(Rejection {
        id: Some(DropId {
          uuid: id.as_bytes().to_vec(),
        }),
        tuple: Some(tuple_id.clone()),
        key: tuple.key.clone(),
        reason: reason.to_owned(),
      });
    }
    match duplicate {
      Some(true) => {
        let ack = Ack {
          id: Some(tuple_id),
          status: AckStatus::Ok as i32,
        };
        if outgoing.send(Ok(ack)).await.is_err() {
          log("upstream ack stream closed");
          break;
        }
        continue;
      }
      Some(false) => continue,
      None => {}
    }

    // fed while holding the drops read lock: drain takes the write lock to remove the drop
    // before queueing Drain, so no tuple can land behind Drain (where the drop would ignore it)
    let fed = {
      let drops = drops.read().await;
      match drops.feed(&id) {
        // stopped or drained since the check above
        None => false,
        Some((to_drop, received)) => {
          let sent = to_drop
            .send(Ok(ToDrop {
              msg: Some(to_drop::Msg::Tuple(tuple)),
            }))
            .await
            .is_ok();
          if sent {
            received.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
          }
          sent
        }
      }
    };
    if !fed {
      // not acked, so upstream resends it (routed by the then-current topology)
      log("drop gone before the tuple could be fed");
      if let Some(this_drop) = in_progress.lock().unwrap().get_mut(&id) {
        this_drop.remove(&tuple_id.path);
      }
      continue;
    }

    // this accomplishes at-least-once: acked once it's in the drop's queue (so a drain, which
    // lets the drop finish its queue, can't lose it), not before
    if !exactly_once {
      let ack = Ack {
        id: Some(tuple_id),
        status: AckStatus::Ok as i32,
      };
      if outgoing.send(Ok(ack)).await.is_err() {
        log("upstream ack stream closed");
        break;
      }
    }
  }
}

/// everything logged here is something going wrong (or about to), so warn
fn log(msg: &str) {
  tracing::warn!("{msg}");
}
