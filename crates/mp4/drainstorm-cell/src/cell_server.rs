use std::{
  net::SocketAddr,
  sync::{Arc, Mutex},
  time::Duration,
};
use drainstorm_drop::socket_path;

use arc_swap::ArcSwap;
use drainstorm_shared::eye_service_client::EyeServiceClient;
use drainstorm_shared::{
  Ack, AckStatus, DropId, DropSpec, DropStarted, ProcessRequest, Stage, TaskDiedRequest, ToDrop,
  Topology,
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
    SharedMode,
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
  // rate tracking on input rate
  // shared value - might need multiple per drop, maintaining the value in the cell
  // add on every tuple
  // every one second swap it with zero
  // and i guess report to the eye?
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
      dkvs.clone(),
      alive.clone(),
    ));

    Ok(Self {
      topology,
      drops: Arc::new(RwLock::new(Drops::default())),
      info,
      upstreams: Mutex::new(JoinSet::new()),
      eye,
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
  let _ = info.kill.send(());
  let _ = info.watcher.await;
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
    // retrying is safe: the eye ignores a report unless vm + pid match the drop's current run,
    // so a repeated or late report can't bury a replacement that reuses this drop's id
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

fn get_uuid(drop_id: DropId) -> Result<Uuid, Status> {
  Ok(
    uuid::Uuid::from_slice(&drop_id.uuid)
      .map_err(|_| Status::invalid_argument("DropId must be 16 bytes"))?,
  )
}

/// a just-started drop: its server, process, tuple channel, and what to tell the eye
struct NewDrop {
  server: DropServerHandle,
  child: Child,
  sender: DropSender,
  started: DropStarted,
}

async fn create_drop(
  id: Uuid,
  stage: Stage,
  mode: Mode,
  shared: DropShared,
) -> Result<NewDrop, Status> {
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
        id, receiver, shared,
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
      audit_file: "".to_string(),
    },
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
    let topology = info
      .topology
      .ok_or_else(|| Status::invalid_argument("Missing topology"))?;
    // opened before spawning so a bad path fails start_job instead of a background task
    let source = match info.source {
      Some(spec) => Some((source::open(&spec.file).await?, spec)),
      None => None,
    };

    let old = self.drops.write().await.remove(&id);
    if let Some(old) = old {
      teardown_drop(old).await;
    }

    // always replay, even if this cell already knows the drop: a restarted drop keeps its id, so
    // runs on other cells may have logged inputs since this cell last hosted it. merged, not
    // replaced, so inputs marked here whose log write failed aren't forgotten
    let replayed = replay_log(&id, &self.shared.dkvs, &self.shared.alive).await?;
    self.shared.done.lock().unwrap().entry(id).or_default().extend(replayed);

    let NewDrop {
      server,
      child,
      sender,
      started,
    } = create_drop(id, stage, mode.clone(), self.shared.clone())
      .await
      .map_err(|e| Status::internal(format!("Failed to start drop: {e}")))?;
    let feeder = source.map(|(lines, spec)| {
      tokio::spawn(source::feed(
        spec,
        lines,
        sender.clone(),
        id,
        self.shared.in_progress.clone(),
      ))
    });

    self.topology.store(Arc::new(Topo::new(topology)));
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
    ));
    drops.add(
      id,
      DropInfo {
        sender,
        kill,
        watcher,
        instance,
        feeder,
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

  // graceful stop
  async fn drain(&self, request: Request<DropId>) -> Result<Response<()>, Status> {
    todo!()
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
        async move {
          handle_from_cell(incoming, drops, outgoing, in_progress, mode, done).await;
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
    let Some(to_drop) = drops.read().await.sender(&id) else {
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

    // also do autoscaling rate tracking here, "within 3 seconds"

    let exactly_once = matches!(**mode.load(), Mode::ExactlyOnce(()));

    if !exactly_once {
      let ack = Ack {
        id: Some(tuple_id.clone()),
        status: AckStatus::Ok as i32,
      };
      if outgoing.send(Ok(ack)).await.is_err() {
        log("upstream ack stream closed");
        break;
      }
    }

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

    let sent = to_drop
      .send(Ok(ToDrop {
        msg: Some(to_drop::Msg::Tuple(tuple)),
      }))
      .await;
    if sent.is_err() {
      log("drop's channel closed");
      if let Some(this_drop) = in_progress.lock().unwrap().get_mut(&id) {
        this_drop.remove(&tuple_id.path);
      }
      continue;
    }
  }
}

fn log(msg: &str) {}
