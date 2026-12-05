use std::{
  path::Path,
  sync::{Arc, Mutex},
};
use drainstorm_drop::socket_path;

use arc_swap::ArcSwap;
use drainstorm_shared::{
  Ack, AckStatus, DropId, DropSpec, DropStarted, ProcessRequest, Stage, ToDrop, Topology,
  cell_service_client::CellServiceClient,
  cell_service_server::CellService,
  drop_service_server::DropServiceServer,
  mode::Mode,
  to_drop::{self},
};
use tokio::{
  net::UnixListener,
  process::Command,
  sync::{RwLock, mpsc},
  task::JoinSet,
};
use tokio_stream::{
  StreamExt,
  wrappers::{ReceiverStream, UnixListenerStream},
};
use tonic::{
  Request, Response, Status, Streaming,
  transport::Server,
};
use uuid::Uuid;

use crate::{
  drop_server::DDropServer,
  drops::{DropInfo, Drops},
  forwarder::forwarder,
  topology::Topo,
  source,
  types::{CellInfo, Cells, Forward, ForwardSender, PendingAcks},
};

async fn connect_cells(machines: &[dshared::Machine], cell_port: u16) -> anyhow::Result<Cells> {
  Ok(
    dshared::grpc::lazy_channels(machines, cell_port, |e| e)
      .await?
      .into_iter()
      .map(|(vm, channel)| (vm, CellServiceClient::new(channel)))
      .collect(),
  )
}

pub struct DCellServer {
  topology: Arc<ArcSwap<Topo>>,
  drops: Arc<RwLock<Drops>>,
  info: CellInfo,
  pending_acks: PendingAcks, 
  forward: ForwardSender,
  streams: Mutex<JoinSet<()>>,
  // rate tracking
}

impl DCellServer {
  pub async fn new(info: CellInfo) -> anyhow::Result<Self> {
    let machines = dshared::into_machines(&info.machines).await?;
    let cells = connect_cells(&machines, info.cell_port).await?;

    let topology = Arc::new(ArcSwap::from_pointee(Topo::new(Topology::default())));
    let (forward, forward_rx) = mpsc::channel(1024);
    tokio::spawn(forwarder(forward_rx, topology.clone(), cells));

    Ok(Self {
      topology,
      drops: Arc::new(RwLock::new(Drops::default())),
      info,
      pending_acks: PendingAcks::default(),
      forward,
      streams: Mutex::new(JoinSet::new()),
    })
  }
}

async fn teardown_drop(id: &Uuid, mut info: DropInfo) -> std::io::Result<()> {
  if let Some(feeder) = info.feeder.take() {
    feeder.abort();
  }
  info.server.abort();
  let _ = info.server.await;
  info.child.kill().await?;
  let _ = tokio::fs::remove_file(socket_path(id)).await;
  Ok(())
}

fn get_uuid(drop_id: DropId) -> Result<Uuid, Status> {
  Ok(
    uuid::Uuid::from_slice(&drop_id.uuid)
      .map_err(|_| Status::invalid_argument("DropId must be 16 bytes"))?,
  )
}

async fn create_drop(
  id: Uuid,
  stage: Stage,
  mode: Mode,
  pending_acks: PendingAcks,
  forward: ForwardSender,
) -> Result<(DropInfo, DropStarted), Status> {
  let socket_path = socket_path(&id);
  if Path::new(&socket_path).exists() {
    tokio::fs::remove_file(&socket_path).await?; // something something blocking?  i mean it's probably fine...
  }
  let stream = UnixListenerStream::new(UnixListener::bind(&socket_path)?);
  let (sender, receiver) = mpsc::channel(128);

  let drop_server = tokio::spawn(
    Server::builder()
      .add_service(DropServiceServer::new(DDropServer::new(id, receiver, pending_acks, forward)))
      .serve_with_incoming(stream),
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

  Ok((
    DropInfo {
      server: drop_server,
      child,
      sender,
      feeder: None,
    },
    DropStarted {
      pid,
      audit_file: "".to_string(),
    },
  ))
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

    let (mut drop_info, started) = create_drop(id, stage, mode, self.pending_acks.clone(), self.forward.clone())
      .await
      .map_err(|e| Status::internal(format!("Failed to start drop: {e}")))?;
    drop_info.feeder = source.map(|(lines, spec)| {
      tokio::spawn(source::feed(
        spec,
        lines,
        drop_info.sender.clone(),
        self.pending_acks.clone(),
      ))
    });

    self.topology.store(Arc::new(Topo::new(topology)));
    self.drops.write().await.add(id, drop_info);

    Ok(started.into())
  }

  async fn stop_job(&self, request: Request<DropId>) -> Result<Response<()>, Status> {
    let id = get_uuid(request.into_inner())?;
    let removed = self
      .drops
      .write()
      .await
      .remove(&id)
      .ok_or_else(|| Status::not_found("No such drop"))?;

    teardown_drop(&id, removed).await?;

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
    self.streams.lock().unwrap().abort_all(); // unwrap...
    
    let all = self.drops.write().await.take_all();
    for (id, info) in all {
      if let Err(e) = teardown_drop(&id, info).await {
        log(&format!("failed to tear down drop {id}: {e}"));
      }
    }

    self.pending_acks.lock().unwrap().clear();
    self.topology.store(Arc::new(Topo::new(Topology::default())));

    if self.forward.send(Forward::Reset).await.is_err() {
      log("forwarder gone");
    }

    Ok(().into())
  }

  type ProcessStream = tokio_stream::wrappers::ReceiverStream<Result<Ack, Status>>;

  // one per cell-cell pair, receiving tuples, sends them to DDropServer, waits for output, and streaming ACKs
  async fn process(
    &self,
    request: Request<Streaming<ProcessRequest>>,
  ) -> Result<Response<Self::ProcessStream>, Status> {
    let incoming = request.into_inner();
    let (outgoing, listening) = mpsc::channel(128);

    {
      let mut streams = self.streams.lock().unwrap();
      while streams.try_join_next().is_some() {}
      streams.spawn({
        let drops = self.drops.clone();
        let pending_acks = self.pending_acks.clone();
        async move {
          feed_tuples(incoming, drops, outgoing, pending_acks).await;
        }
      });
    }

    Ok(ReceiverStream::new(listening).into())
  }
}

async fn feed_tuples(
  mut incoming: Streaming<ProcessRequest>,
  drops: Arc<RwLock<Drops>>,
  outgoing: mpsc::Sender<Result<Ack, Status>>,
  pending_acks: PendingAcks,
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

    pending_acks
      .lock()
      .unwrap()
      .insert(tuple_id.path.clone(), outgoing.clone());

    let sent = to_drop
      .send(Ok(ToDrop {
        msg: Some(to_drop::Msg::Tuple(tuple)),
      }))
      .await;
    if sent.is_err() {
      log("drop's channel closed");
      pending_acks.lock().unwrap().remove(&tuple_id.path);
      continue;
    }
  }
}

// fah a dkvs client

fn log(msg: &str) {}
