use std::{
  collections::{BTreeSet, HashMap},
  net::SocketAddr,
  time::Duration,
};

use tokio::{sync::RwLock, task::JoinSet};
use tonic::{
  Request, Response, Status,
  transport::{Channel, Endpoint},
};

use drainstorm_shared::{
  DropId, DropLocation, DropSpec, JobSpec, ListTasksResponse, ReportRatesRequest, SourceSpec,
  Stage, StageTopology, StartJobRequest, TaskInfo, TaskRef, Topology,
  cell_service_client::CellServiceClient, eye_service_server::EyeService,
};
use dshared::{Machine, dns::Dns};
use uuid::Uuid;

/// Upper bound on any single eye → cell RPC, so one hung cell can't hold the job lock forever.
const CELL_RPC_TIMEOUT: Duration = Duration::from_secs(5);

const SOURCE_EXE: &str = "./drainstorm_source";

struct Job {
  spec: JobSpec,
  source_vm: u64,
  topology: Topology,
  drops: HashMap<Uuid, DropState>,
}

struct DropState {
  stage: Option<usize>,
  vm: u64,
  pid: u32,
  audit_file: String,
  rate: f64,
}

pub struct EyeServer {
  cells: HashMap<u64, CellServiceClient<Channel>>,
  job: RwLock<Option<Job>>,
}

impl EyeServer {
  pub async fn new(machines: &[Machine], cell_port: u16) -> anyhow::Result<Self> {
    let dns = Dns::new()?;
    let cells = machines
      .iter()
      .map(|m| {
        let (dns, hostname, vm) = (dns.clone(), m.hostname.clone(), u64::from(m.machine_number));
        async move {
          let ip = dns.lookup(&hostname).await?;
          Ok::<_, anyhow::Error>((vm, {
            let addr = SocketAddr::new(ip, cell_port);
            Ok::<_, anyhow::Error>(CellServiceClient::new(
              dshared::grpc::keepalive(Endpoint::from_shared(format!("http://{addr}"))?)
                .timeout(CELL_RPC_TIMEOUT)
                .connect_timeout(Duration::from_secs(2))
                .connect_lazy(),
            ))
          }?))
        }
      })
      .collect::<JoinSet<_>>()
      .join_all()
      .await
      .into_iter()
      .filter_map(|res| res.inspect_err(|e| tracing::error!("{e}")).ok())
      .collect();
    Ok(Self {
      cells,
      job: RwLock::new(None),
    })
  }

  fn cell(&self, vm: u64) -> Result<CellServiceClient<Channel>, Status> {
    self
      .cells
      .get(&vm)
      .cloned()
      .ok_or_else(|| Status::internal(format!("no cell client for vm {vm}")))
  }

  async fn spawn_drops(
    &self,
    spec: &JobSpec,
    topology: &Topology,
  ) -> Result<HashMap<Uuid, DropState>, Status> {
    let (started, failed): (Vec<_>, Vec<_>) = topology
      .stages
      .iter()
      .zip(&spec.stages)
      .enumerate()
      .flat_map(|(idx, (stage_topology, stage))| {
        stage_topology
          .drops
          .iter()
          .map(move |location| (idx, stage, location))
      })
      .map(|(idx, stage, DropLocation { id, vm })| {
        let (vm, cell) = (*vm, self.cell(*vm));
        let request = DropSpec {
          id: id.clone(),
          stage: Some(stage.clone()),
          mode: spec.mode.clone(),
          topology: Some(topology.clone()),
          source: None,
        };
        async move {
          let uuid = request
            .id
            .as_ref()
            .and_then(|id| Uuid::from_slice(&id.uuid).ok())
            .ok_or_else(|| Status::internal(format!("drop on vm {vm} has no valid id")))?;
          let started = cell?
            .start_job(request)
            .await
            .map_err({
              let action = "start";
              let vm = vm;
              let uuid = uuid;
              move |e| {
                Status::new(
                  e.code(),
                  format!("vm {vm} failed to {action} drop {uuid}: {}", e.message()),
                )
              }
            })?
            .into_inner();
          Ok::<_, Status>((
            uuid,
            DropState {
              stage: Some(idx),
              vm,
              pid: started.pid,
              audit_file: started.audit_file,
              rate: 0.0,
            },
          ))
        }
      })
      .collect::<JoinSet<_>>()
      .join_all()
      .await
      .into_iter()
      .partition(Result::is_ok);
    let drops = started.into_iter().flatten().collect::<HashMap<_, _>>();
    match failed.into_iter().find_map(Result::err) {
      Some(err) => {
        self.stop_drops(&drops).await;
        Err(err)
      }
      None => Ok(drops),
    }
  }

  /// Best-effort teardown; failures are logged, not returned.
  async fn stop_drops(&self, drops: &HashMap<Uuid, DropState>) {
    drops
      .iter()
      .map(|(&uuid, drop)| {
        let (vm, cell) = (drop.vm, self.cell(drop.vm));
        async move {
          cell?
            .stop_job(DropId {
              uuid: uuid.as_bytes().to_vec(),
            })
            .await
            .map_err({
              let action = "stop";
              let vm = vm;
              let uuid = uuid;
              move |e| {
                Status::new(
                  e.code(),
                  format!("vm {vm} failed to {action} drop {uuid}: {}", e.message()),
                )
              }
            })
        }
      })
      .collect::<JoinSet<_>>()
      .join_all()
      .await
      .into_iter()
      .filter_map(Result::err)
      .for_each(|e| tracing::warn!("{}", e.message()));
  }
}

fn build_topology(
  spec: &JobSpec,
  vms: impl IntoIterator<Item = u64>,
  source: Uuid,
  source_vm: u64,
) -> Result<Topology, Status> {
  if spec.stages.is_empty() {
    return Err(Status::invalid_argument("job has no stages"));
  }
  if spec.tasks_per_stage == 0 {
    return Err(Status::invalid_argument(
      "tasks_per_stage must be at least 1",
    ));
  }
  let vms = vms.into_iter().collect::<BTreeSet<_>>();
  if vms.is_empty() {
    return Err(Status::failed_precondition(
      "eye has no machines configured",
    ));
  }

  let mut placement = vms
    .iter()
    .copied()
    .filter(|&vm| vms.len() == 1 || vm != source_vm)
    .cycle();
  let stages = spec
    .stages
    .iter()
    .map(|_| StageTopology {
      drops: (0..spec.tasks_per_stage)
        .map(|_| Uuid::now_v7())
        .collect::<BTreeSet<_>>()
        .into_iter()
        .zip(&mut placement)
        .map(|(uuid, vm)| DropLocation {
          id: Some(DropId {
            uuid: uuid.as_bytes().to_vec(),
          }),
          vm,
        })
        .collect(),
    })
    .collect();
  Ok(Topology {
    version: 1,
    stages,
    source: Some(DropLocation {
      id: Some(DropId {
        uuid: source.as_bytes().to_vec(),
      }),
      vm: source_vm,
    }),
  })
}

#[tonic::async_trait]
impl EyeService for EyeServer {
  async fn start_job(&self, request: Request<StartJobRequest>) -> Result<Response<()>, Status> {
    let StartJobRequest { spec, source_vm } = request.into_inner();
    let spec = spec.ok_or_else(|| Status::invalid_argument("didnt send job spec"))?;
    spec
      .mode
      .as_ref()
      .and_then(|m| m.mode.as_ref())
      .ok_or_else(|| Status::invalid_argument("didnt send mode"))?;
    let mut source_cell = self
      .cells
      .get(&source_vm)
      .cloned()
      .ok_or_else(|| Status::invalid_argument(format!("no cell on source vm {source_vm}")))?;

    let mut job = self.job.write().await;
    if job.is_some() {
      return Err(Status::failed_precondition(
        "a job is already running; terminate_run first",
      ));
    }
    let source_uuid = Uuid::now_v7();
    let topology = build_topology(&spec, self.cells.keys().copied(), source_uuid, source_vm)?;
    let mut drops = self.spawn_drops(&spec, &topology).await?;

    let source = DropSpec {
      id: Some(DropId {
        uuid: source_uuid.as_bytes().to_vec(),
      }),
      // Identity operator; the source's cell reads `input_src_file` and feeds it.
      stage: Some(Stage {
        exe: SOURCE_EXE.to_owned(),
        args: Vec::new(),
      }),
      mode: spec.mode.clone(),
      topology: Some(topology.clone()),
      source: Some(SourceSpec {
        file: spec.input_src_file.clone(),
        rate: spec.input_rate,
      }),
    };
    let started = match source_cell.start_job(source).await {
      Ok(started) => started.into_inner(),
      Err(e) => {
        self.stop_drops(&drops).await;
        return Err(Status::new(
          e.code(),
          format!("vm {source_vm} failed to start source: {}", e.message()),
        ));
      }
    };
    drops.insert(
      source_uuid,
      DropState {
        stage: None,
        vm: source_vm,
        pid: started.pid,
        audit_file: started.audit_file,
        rate: 0.0,
      },
    );
    *job = Some(Job {
      spec,
      source_vm,
      topology,
      drops,
    });
    Ok(Response::new(()))
  }

  async fn list_tasks(&self, request: Request<()>) -> Result<Response<ListTasksResponse>, Status> {
    let job = self.job.read().await;
    match &*job {
      Some(j) => Ok(
        ListTasksResponse {
          tasks: j
            .drops
            .iter()
            .map(|(uuid, drop)| TaskInfo {
              id: Some(DropId {
                uuid: uuid.as_bytes().to_vec(),
              }),
              vm: drop.vm,
              pid: drop.pid,
              op_exe: drop
                .stage
                .map_or(SOURCE_EXE, |idx| j.spec.stages[idx].exe.as_str())
                .to_owned(),
              audit_file: drop.audit_file.clone(),
            })
            .collect(),
        }
        .into(),
      ),
      None => Ok(ListTasksResponse { tasks: Vec::new() }.into()),
    }
  }

  async fn kill_task(&self, request: Request<TaskRef>) -> Result<Response<()>, Status> {
    todo!()
  }

  async fn resolve_task(&self, request: Request<TaskRef>) -> Result<Response<DropId>, Status> {
    todo!()
  }

  async fn terminate_run(&self, request: Request<()>) -> Result<Response<()>, Status> {
    todo!()
  }

  /// Cell
  async fn report_rates(
    &self,
    request: Request<ReportRatesRequest>,
  ) -> Result<Response<()>, Status> {
    todo!()
  }

  async fn task_died(&self, request: Request<DropId>) -> Result<Response<()>, Status> {
    todo!()
  }
}
