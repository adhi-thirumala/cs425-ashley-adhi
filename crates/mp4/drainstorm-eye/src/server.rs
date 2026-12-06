use std::{
  collections::{BTreeSet, HashMap},
  time::{Duration, Instant},
};

use tokio::{
  sync::{RwLock, mpsc},
  task::JoinSet,
};
use tonic::{Code, Request, Response, Status, transport::Channel};

use drainstorm_shared::{
  Autoscale, DropId, DropLocation, DropRate, DropSpec, JobSpec, ListTasksResponse,
  ReportRatesRequest, SourceSpec, Stage, StageTopology, StartJobRequest, TaskDiedRequest,
  TaskInfo, TaskRef,
  Topology, cell_service_client::CellServiceClient, eye_service_server::EyeService, mode,
};
use dshared::Machine;
use uuid::Uuid;

/// Upper bound on any single eye → cell RPC, so one hung cell can't hold the job lock forever.
const CELL_RPC_TIMEOUT: Duration = Duration::from_secs(5);

const SOURCE_EXE: &str = "./drainstorm_source";

/// Marks a stage stateful when it appears in that stage's op_args; the eye strips it before
/// the args reach the exe. Stateful stages never autoscale: changing the drop count reshuffles
/// `hash(key) % len`, moving keys away from the drop holding their aggregate.
const STATEFUL_FLAG: &str = "--stateful";

/// Minimum time between scaling steps on one stage, so a new drop (reporting 0 until its first
/// report) or a drained one's lost share can settle into the rates before the next decision.
const SCALE_COOLDOWN: Duration = Duration::from_secs(5);

/// One cell's per-drop output rates (tuples/sec) from a single `report_rates` call.
pub type RateReport = Vec<(Uuid, f64)>;

struct Job {
  spec: JobSpec,
  topology: Topology,
  /// Live drops only; everything that schedules, routes, or tears down reads this.
  drops: HashMap<Uuid, DropState>,
  /// Killed, crashed, or drained runs, oldest first, kept so `resolve_task` can still find their
  /// logs. A list, not a map: a restarted drop keeps its uuid, so one uuid can die many times.
  dead: Vec<(Uuid, DropState)>,
  /// Per stage, from `STATEFUL_FLAG`.
  stateful: Vec<bool>,
  /// Per stage, when it last scaled (or job start); gates `SCALE_COOLDOWN`.
  scaled_at: Vec<Instant>,
}

impl Job {
  /// Moves a drop from `drops` to `dead`; `None` if it wasn't live.
  fn bury(&mut self, uuid: Uuid) -> Option<&DropState> {
    let drop = self.drops.remove(&uuid)?;
    self.dead.push((uuid, drop));
    self.dead.last().map(|(_, d)| d)
  }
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
  /// `report_rates` only enqueues; `resource_manager` drains this off the RPC path.
  rates: mpsc::Sender<RateReport>,
}

impl EyeServer {
  pub async fn new(
    machines: &[Machine],
    cell_port: u16,
    rates: mpsc::Sender<RateReport>,
  ) -> anyhow::Result<Self> {
    let cells = dshared::grpc::lazy_channels(machines, cell_port, |e| e.timeout(CELL_RPC_TIMEOUT))
      .await?
      .into_iter()
      .map(|(vm, channel)| (vm, CellServiceClient::new(channel)))
      .collect();
    Ok(Self {
      cells,
      job: RwLock::new(None),
      rates,
    })
  }

  /// Runs for the eye's lifetime, applying rate reports in arrival order and autoscaling
  /// off the rates they leave behind.
  pub async fn resource_manager(&self, mut rates: mpsc::Receiver<RateReport>) {
    while let Some(report) = rates.recv().await {
      let mut job = self.job.write().await;
      // A report queued before terminate_run is expected; skip it.
      let Some(job) = job.as_mut() else {
        continue;
      };
      // Drops that died since the cell measured them are skipped; their rate is meaningless now.
      report.into_iter().for_each(|(uuid, rate)| {
        if let Some(drop) = job.drops.get_mut(&uuid) {
          drop.rate = rate;
        }
      });
      self.autoscale(job).await;
    }
  }

  /// At most one step per stage per cooldown: add a drop when the stage's mean per-drop rate is
  /// above HW, drain one when it's below LW. No-op unless the job runs in autoscale mode.
  async fn autoscale(&self, job: &mut Job) {
    let Some(mode::Mode::Autoscale(Autoscale { lw, hw })) =
      job.spec.mode.as_ref().and_then(|m| m.mode.as_ref())
    else {
      return;
    };
    let (lw, hw) = (*lw as f64, *hw as f64);
    for stage in 0..job.stateful.len() {
      if job.stateful[stage] || job.scaled_at[stage].elapsed() < SCALE_COOLDOWN {
        continue;
      }
      let rates = job
        .drops
        .iter()
        .filter(|(_, d)| d.stage == Some(stage))
        .map(|(&uuid, d)| (uuid, d.rate))
        .collect::<Vec<_>>();
      let mean = rates.iter().map(|&(_, r)| r).sum::<f64>() / rates.len() as f64;
      let result = if mean > hw {
        tracing::info!("stage {stage} at {mean:.1} tuples/s/drop > hw {hw}; scaling up");
        self.scale_up(job, stage).await
      } else if mean < lw && rates.len() > 1 {
        // The idlest drop has the least in flight to drain.
        let Some(&(victim, _)) = rates.iter().min_by(|a, b| a.1.total_cmp(&b.1)) else {
          continue;
        };
        tracing::info!("stage {stage} at {mean:.1} tuples/s/drop < lw {lw}; scaling down");
        self.scale_down(job, stage, victim).await
      } else {
        continue;
      };
      // Even a failed step waits out the cooldown, so a broken cell isn't hammered every report.
      job.scaled_at[stage] = Instant::now();
      if let Err(e) = result {
        tracing::error!("{}", e.message());
      }
    }
  }

  async fn scale_up(&self, job: &mut Job, stage: usize) -> Result<(), Status> {
    let vm = self.least_loaded_vm(job)?;
    let uuid = Uuid::now_v7();
    let mut topology = job.topology.clone();
    // now_v7 is newer than every existing id, so appending keeps the stage sorted by uuid.
    topology
      .stages
      .get_mut(stage)
      .ok_or_else(|| Status::internal(format!("no stage {stage} in topology")))?
      .drops
      .push(DropLocation {
        id: Some(DropId {
          uuid: uuid.as_bytes().to_vec(),
        }),
        vm,
      });
    topology.version += 1;
    self
      .start_stage_drop(job, stage, uuid, vm, &topology)
      .await?;
    tracing::info!("scaled stage {stage} up with drop {uuid} on vm {vm}");
    // The new drop's cell already got this topology with start_job.
    self.push_topology(&topology, Some(vm)).await;
    job.topology = topology;
    Ok(())
  }

  /// Pulls `victim` out of the topology first so nothing new routes to it, then has its cell
  /// drain what's already in flight before stopping it.
  async fn scale_down(&self, job: &mut Job, stage: usize, victim: Uuid) -> Result<(), Status> {
    let mut topology = job.topology.clone();
    topology
      .stages
      .get_mut(stage)
      .ok_or_else(|| Status::internal(format!("no stage {stage} in topology")))?
      .drops
      .retain(|loc| {
        loc
          .id
          .as_ref()
          .is_none_or(|id| id.uuid != victim.as_bytes())
      });
    topology.version += 1;
    self.push_topology(&topology, None).await;
    job.topology = topology;
    let vm = job
      .bury(victim)
      .map(|d| d.vm)
      .ok_or_else(|| Status::internal(format!("drop {victim} is not live")))?;
    self
      .cell(vm)?
      .drain(DropId {
        uuid: victim.as_bytes().to_vec(),
      })
      .await
      .map_err(|e| {
        Status::new(
          e.code(),
          format!("vm {vm} failed to drain drop {victim}: {}", e.message()),
        )
      })?;
    tracing::info!("scaled stage {stage} down by draining drop {victim} on vm {vm}");
    Ok(())
  }

  /// Fewest live drops wins, ties to the lowest vm; the source's vm is avoided unless it's
  /// the only one.
  fn least_loaded_vm(&self, job: &Job) -> Result<u64, Status> {
    let source_vm = job.topology.source.as_ref().map(|s| s.vm);
    self
      .cells
      .keys()
      .copied()
      .filter(|&vm| self.cells.len() == 1 || Some(vm) != source_vm)
      .min_by_key(|&vm| (job.drops.values().filter(|d| d.vm == vm).count(), vm))
      .ok_or_else(|| Status::failed_precondition("eye has no machines configured"))
  }

  /// Starts stage drop `uuid` on `vm` under `topology`, which must already place it there.
  async fn start_stage_drop(
    &self,
    job: &mut Job,
    stage: usize,
    uuid: Uuid,
    vm: u64,
    topology: &Topology,
  ) -> Result<(), Status> {
    let started = self
      .cell(vm)?
      .start_job(DropSpec {
        id: Some(DropId {
          uuid: uuid.as_bytes().to_vec(),
        }),
        stage: Some(job.spec.stages[stage].clone()),
        mode: job.spec.mode.clone(),
        topology: Some(topology.clone()),
        source: None,
      })
      .await
      .map_err(|e| {
        Status::new(
          e.code(),
          format!("vm {vm} failed to start drop {uuid}: {}", e.message()),
        )
      })?
      .into_inner();
    job.drops.insert(
      uuid,
      DropState {
        stage: Some(stage),
        vm,
        pid: started.pid,
        audit_file: started.audit_file,
        rate: 0.0,
      },
    );
    Ok(())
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
            .map_err(|e| {
              Status::new(
                e.code(),
                format!("vm {vm} failed to start drop {uuid}: {}", e.message()),
              )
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
            .map_err(|e| {
              Status::new(
                e.code(),
                format!("vm {vm} failed to stop drop {uuid}: {}", e.message()),
              )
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

  /// Starts a replacement for stage drop `dead` in the same topology slot, so keys keep
  /// hashing to the same index, then pushes the new topology version to every cell.
  /// The replacement keeps `dead`'s uuid: the cells key exactly-once state (durable log, done
  /// and in-progress sets, the forwarder's unacked outputs) by it, so it must survive restarts.
  async fn respawn(&self, job: &mut Job, dead: Uuid, stage: usize) -> Result<(), Status> {
    let vm = self.least_loaded_vm(job)?;
    let uuid = dead;

    let mut topology = job.topology.clone();
    let slot = topology
      .stages
      .get_mut(stage)
      .and_then(|s| {
        s.drops
          .iter_mut()
          .find(|loc| loc.id.as_ref().is_some_and(|id| id.uuid == dead.as_bytes()))
      })
      .ok_or_else(|| Status::internal(format!("drop {dead} missing from stage {stage}")))?;
    *slot = DropLocation {
      id: Some(DropId {
        uuid: uuid.as_bytes().to_vec(),
      }),
      vm,
    };
    topology.version += 1;

    self
      .start_stage_drop(job, stage, uuid, vm, &topology)
      .await
      .map_err(|e| Status::new(e.code(), format!("replacing {dead}: {}", e.message())))?;
    tracing::info!("respawned drop {dead} as {uuid} on vm {vm}");
    // The replacement's cell already got this topology with start_job.
    self.push_topology(&topology, Some(vm)).await;
    job.topology = topology;
    Ok(())
  }

  /// Best-effort; a cell that misses an update keeps routing on the old version.
  async fn push_topology(&self, topology: &Topology, skip_vm: Option<u64>) {
    self
      .cells
      .iter()
      .filter(|&(&vm, _)| Some(vm) != skip_vm)
      .map(|(&vm, cell)| {
        let (mut cell, topology) = (cell.clone(), topology.clone());
        async move {
          cell
            .update_topology(topology)
            .await
            .map_err(|e| format!("vm {vm} failed to update topology: {}", e.message()))
        }
      })
      .collect::<JoinSet<_>>()
      .join_all()
      .await
      .into_iter()
      .filter_map(Result::err)
      .for_each(|e| tracing::warn!("{e}"));
  }

  /// clear_up every cell, not just ones with live drops: it also resets streams,
  /// pending acks, and topology left over from drops that already died.
  async fn clear_cells(&self) {
    self
      .cells
      .iter()
      .map(|(&vm, cell)| {
        let mut cell = cell.clone();
        async move {
          cell
            .clear_up(())
            .await
            .map_err(|e| format!("vm {vm} failed to clear up: {}", e.message()))
        }
      })
      .collect::<JoinSet<_>>()
      .join_all()
      .await
      .into_iter()
      .filter_map(Result::err)
      .for_each(|e| tracing::warn!("{e}"));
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
    let mut spec = spec.ok_or_else(|| Status::invalid_argument("didnt send job spec"))?;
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
    let stateful = spec
      .stages
      .iter_mut()
      .map(|stage| {
        let len = stage.args.len();
        stage.args.retain(|arg| arg != STATEFUL_FLAG);
        stage.args.len() != len
      })
      .collect::<Vec<_>>();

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
      scaled_at: vec![Instant::now(); spec.stages.len()],
      spec,
      topology,
      drops,
      dead: Vec::new(),
      stateful,
    });
    Ok(Response::new(()))
  }

  async fn list_tasks(&self, _request: Request<()>) -> Result<Response<ListTasksResponse>, Status> {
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
    let TaskRef { vm, pid } = request.into_inner();
    let mut job = self.job.write().await;
    let job = job
      .as_mut()
      .ok_or_else(|| Status::failed_precondition("no job running"))?;
    let (uuid, stage) = job
      .drops
      .iter()
      .find(|(_, d)| d.vm == vm && d.pid == pid)
      .map(|(&uuid, d)| (uuid, d.stage))
      .ok_or_else(|| Status::not_found(format!("no live task with pid {pid} on vm {vm}")))?;
    // Only the source's cell knows its read offset, so a respawned source would replay input.
    let stage = stage.ok_or_else(|| Status::failed_precondition("the source cannot be killed"))?;
    match self
      .cell(vm)?
      .stop_job(DropId {
        uuid: uuid.as_bytes().to_vec(),
      })
      .await
    {
      Ok(_) => {}
      // The cell already lost it (crashed before we got here); it's dead either way.
      Err(e) if e.code() == Code::NotFound => {
        tracing::warn!("vm {vm} had no drop {uuid} to kill: {}", e.message());
      }
      Err(e) => {
        return Err(Status::new(
          e.code(),
          format!("vm {vm} failed to stop drop {uuid}: {}", e.message()),
        ));
      }
    }
    job.bury(uuid);
    self
      .respawn(job, uuid, stage)
      .await
      .map_err(|e| Status::new(e.code(), format!("killed drop {uuid}, but {}", e.message())))?;
    Ok(Response::new(()))
  }

  async fn resolve_task(&self, request: Request<TaskRef>) -> Result<Response<DropId>, Status> {
    let TaskRef { vm, pid } = request.into_inner();
    let job = self.job.read().await;
    let job = job
      .as_ref()
      .ok_or_else(|| Status::failed_precondition("no job running"))?;
    // Live PIDs are unique per VM. Dead ones may share a recycled PID, so prefer
    // the newest; `dead` is oldest first.
    job
      .drops
      .iter()
      .find(|(_, d)| d.vm == vm && d.pid == pid)
      .map(|(uuid, _)| uuid)
      .or_else(|| {
        job
          .dead
          .iter()
          .rev()
          .find(|(_, d)| d.vm == vm && d.pid == pid)
          .map(|(uuid, _)| uuid)
      })
      .map(|uuid| {
        Response::new(DropId {
          uuid: uuid.as_bytes().to_vec(),
        })
      })
      .ok_or_else(|| Status::not_found(format!("no task with pid {pid} on vm {vm}")))
  }

  async fn terminate_run(&self, _request: Request<()>) -> Result<Response<()>, Status> {
    // Hold the lock through cleanup so a new start_job can't interleave with it.
    let mut job = self.job.write().await;
    *job = None;
    self.clear_cells().await;
    Ok(Response::new(()))
  }

  /// Each cell reports its drops' output rates about once a second; this just queues them
  /// for `resource_manager`, so cells never wait on the job lock.
  async fn report_rates(
    &self,
    request: Request<ReportRatesRequest>,
  ) -> Result<Response<()>, Status> {
    let ReportRatesRequest { vm, rates } = request.into_inner();
    let rates = rates
      .into_iter()
      .map(|DropRate { id, tuples_per_sec }| {
        id.and_then(|id| Uuid::from_slice(&id.uuid).ok())
          .map(|uuid| (uuid, tuples_per_sec))
          .ok_or_else(|| Status::invalid_argument(format!("vm {vm} reported a bad drop id")))
      })
      .collect::<Result<Vec<_>, _>>()?;
    match self.rates.try_send(rates) {
      Ok(()) => Ok(Response::new(())),
      // Reports are periodic and the next one supersedes this; dropping it beats stalling the cell.
      Err(mpsc::error::TrySendError::Full(_)) => {
        tracing::warn!("rate queue full; dropped report from vm {vm}");
        Ok(Response::new(()))
      }
      Err(mpsc::error::TrySendError::Closed(_)) => {
        Err(Status::internal("resource manager is not running"))
      }
    }
  }

  async fn task_died(&self, request: Request<TaskDiedRequest>) -> Result<Response<()>, Status> {
    let TaskDiedRequest { id, vm, pid } = request.into_inner();
    let uuid = Uuid::from_slice(&id.unwrap_or_default().uuid)
      .map_err(|e| Status::invalid_argument(format!("bad drop id: {e}")))?;
    let mut guard = self.job.write().await;
    // A report racing kill_task or terminate_run is expected; treat it as a no-op.
    let Some(job) = guard.as_mut() else {
      return Ok(Response::new(()));
    };
    // Only the drop's current run counts. The cell retries until it gets Ok, so a report can
    // repeat or arrive late, after the drop was already restarted under the same uuid; that
    // report is about an older run and must not bury the replacement.
    if !job.drops.get(&uuid).is_some_and(|d| d.vm == vm && d.pid == pid) {
      return Ok(Response::new(()));
    }
    let Some(stage) = job.bury(uuid).map(|d| d.stage) else {
      return Ok(Response::new(()));
    };
    match stage {
      Some(stage) => {
        tracing::warn!("drop {uuid} (stage {stage}) died; respawning");
        if let Err(e) = self.respawn(job, uuid, stage).await {
          tracing::error!("{}", e.message());
        }
      }
      // The source's read offset died with it, so the job can't continue correctly.
      None => {
        tracing::error!("source {uuid} died; aborting job");
        *guard = None;
        self.clear_cells().await;
      }
    }
    Ok(Response::new(()))
  }
}
