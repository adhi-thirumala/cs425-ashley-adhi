use std::{
  collections::{BTreeSet, HashMap},
  sync::Arc,
  time::{Duration, Instant},
};

use tokio::{
  sync::{RwLock, mpsc},
  task::JoinSet,
};
use tonic::{Code, Request, Response, Status, transport::Channel};

use drainstorm_shared::audit::Audit;
use drainstorm_shared::{
  Autoscale, DropId, FinalOutput, DropLocation, DropRate, DropSpec, JobSpec, ListTasksResponse,
  Rejection, ReportRatesRequest, SourceSpec, Stage, StageTopology, StartJobRequest, TaskDiedRequest,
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

/// `--partition-column N` in a stage's op_args (stripped like `STATEFUL_FLAG`): tuples are routed
/// into that stage by CSV column N of their value instead of their key, so e.g. an aggregate
/// grouping by column N sees every line of a group in one task.
const PARTITION_FLAG: &str = "--partition-column";

/// A rate report covers about the second before it arrives. After a scaling step, a stage is only
/// sampled again once every drop in it has reported a window that starts after the step, so the
/// new drop (or a drained one's lost share) is in the rates; a decision lands ~1-2s after a step.
const RATE_WINDOW: Duration = Duration::from_millis(1100);

/// The run has ended once the source is done and every cell has reported no outstanding work
/// this many times in a row.
const IDLE_REPORTS_TO_END: u32 = 2;

/// One cell's `report_rates` call: its drops' input rates (tuples/sec), the duplicates they
/// rejected since its last report, and its outstanding work.
pub struct RateReport {
  vm: u64,
  rates: Vec<(Uuid, f64)>,
  rejections: Vec<Rejection>,
  outstanding: u64,
  source_done: bool,
}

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
  /// Per stage, when it last scaled (or job start); see `RATE_WINDOW`.
  scaled_at: Vec<Instant>,
  /// The RainStorm command that started this run, as typed.
  command: String,
  /// This run's leader audit trail (a new file per run).
  audit: Arc<Audit>,
  /// Next unused final-stage output task number. Numbers are never reused (a drained task's
  /// stored output stays under its number), so the repl's tasks 0, 1, ... have no gaps.
  next_output_task: u64,
  /// Per vm that has reported: consecutive reports with no outstanding work.
  idle_reports: HashMap<u64, u32>,
  /// The source has read all its input and had every line acked.
  source_done: bool,
  /// "run ended" is already in the audit trail.
  ended: bool,
}

impl Job {
  fn last_stage(&self) -> usize {
    self.spec.stages.len() - 1
  }

  fn final_output(&self, task: Option<u64>) -> Option<FinalOutput> {
    task.map(|output_task| FinalOutput {
      dkvs_dest_file: self.spec.dkvs_dest_file.clone(),
      output_task,
    })
  }

  fn op_exe(&self, stage: Option<usize>) -> &str {
    stage.map_or(SOURCE_EXE, |idx| self.spec.stages[idx].exe.as_str())
  }

  /// Audit line for a task starting or restarting: the spec wants its vm, pid, op_exe, and
  /// audit trail file.
  fn audit_task(&self, event: &str, uuid: Uuid) {
    if let Some(d) = self.drops.get(&uuid) {
      let stage = d.stage.map_or("source".to_owned(), |s| format!("stage {s}"));
      self.audit.log(format_args!(
        "{event} task {uuid} ({stage}): vm {} pid {} op_exe {} audit_file {}",
        d.vm,
        d.pid,
        self.op_exe(d.stage),
        d.audit_file
      ));
    }
  }

  /// Moves a drop from `drops` to `dead`; `None` if it wasn't live.
  fn bury(&mut self, uuid: Uuid) -> Option<&DropState> {
    let drop = self.drops.remove(&uuid)?;
    self.dead.push((uuid, drop));
    self.dead.last().map(|(_, d)| d)
  }

  /// Records the end of the run once all input is processed: the source is done, and every vm
  /// that hosts a drop or has reported work reports none, `IDLE_REPORTS_TO_END` times in a row.
  fn check_ended(&mut self) {
    let idle = |vm: &u64| self.idle_reports.get(vm).is_some_and(|&n| n >= IDLE_REPORTS_TO_END);
    if self.ended
      || !self.source_done
      || !self.drops.values().map(|d| d.vm).all(|vm| idle(&vm))
      || !self.idle_reports.keys().all(idle)
    {
      return;
    }
    self.ended = true;
    tracing::info!("run ended: all input processed");
    self.audit.log(format_args!(
      "run ended (input exhausted and every tuple processed): {}",
      self.command
    ));
  }
}

struct DropState {
  stage: Option<usize>,
  /// final stage only: the task number its output is stored under (`<dest>#<task>#<n>`)
  output_task: Option<u64>,
  vm: u64,
  pid: u32,
  audit_file: String,
  /// Latest input rate (tuples/sec) and when it arrived; None until the first report.
  rate: Option<(f64, Instant)>,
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
      let RateReport {
        vm,
        rates,
        rejections,
        outstanding,
        source_done,
      } = report;
      let now = Instant::now();
      // Drops that died since the cell measured them are skipped; their rate is meaningless now.
      for (uuid, rate) in rates {
        if let Some(drop) = job.drops.get_mut(&uuid) {
          drop.rate = Some((rate, now));
          let stage = drop.stage.map_or("source".to_owned(), |s| format!("stage {s}"));
          job
            .audit
            .log(format_args!("rate: task {uuid} ({stage}) on vm {vm}: {rate:.1} tuples/s"));
        }
      }
      for Rejection {
        id,
        tuple,
        key,
        reason,
      } in rejections
      {
        let task = id
          .and_then(|id| Uuid::from_slice(&id.uuid).ok())
          .map_or("?".to_owned(), |u| u.to_string());
        let path = tuple.map(|t| t.path).unwrap_or_default();
        job.audit.log(format_args!(
          "rejected duplicate {path:?} key={key:?} by task {task} on vm {vm}: {reason}"
        ));
      }
      let idle = job.idle_reports.entry(vm).or_default();
      *idle = if outstanding == 0 { *idle + 1 } else { 0 };
      job.source_done |= source_done;
      job.check_ended();
      self.autoscale(job).await;
    }
  }

  /// Adds a drop when a stage's mean per-drop input rate is above HW, drains one when it's below
  /// LW; one step at a time per stage, each sampled on fresh rates (see `RATE_WINDOW`). No-op
  /// unless the job runs in autoscale mode.
  async fn autoscale(&self, job: &mut Job) {
    let Some(mode::Mode::Autoscale(Autoscale { lw, hw })) =
      job.spec.mode.as_ref().and_then(|m| m.mode.as_ref())
    else {
      return;
    };
    let (lw, hw) = (*lw as f64, *hw as f64);
    for stage in 0..job.stateful.len() {
      if job.stateful[stage] {
        continue;
      }
      let fresh_after = job.scaled_at[stage] + RATE_WINDOW;
      let rates = job
        .drops
        .iter()
        .filter(|(_, d)| d.stage == Some(stage))
        .map(|(&uuid, d)| d.rate.filter(|&(_, at)| at >= fresh_after).map(|(r, _)| (uuid, r)))
        .collect::<Option<Vec<_>>>();
      // a drop with no report since the last step: wait for it
      let Some(rates) = rates.filter(|r| !r.is_empty()) else {
        continue;
      };
      let mean = rates.iter().map(|&(_, r)| r).sum::<f64>() / rates.len() as f64;
      let result = if mean > hw {
        tracing::info!("stage {stage} at {mean:.1} tuples/s/drop > hw {hw}; scaling up");
        job.audit.log(format_args!(
          "autoscale: upscale stage {stage}: measured {mean:.1} tuples/s/task > HW {hw}; \
           starting a new task"
        ));
        self.scale_up(job, stage).await
      } else if mean < lw && rates.len() > 1 {
        // The idlest drop has the least in flight to drain.
        let Some(&(victim, _)) = rates.iter().min_by(|a, b| a.1.total_cmp(&b.1)) else {
          continue;
        };
        tracing::info!("stage {stage} at {mean:.1} tuples/s/drop < lw {lw}; scaling down");
        job.audit.log(format_args!(
          "autoscale: downscale stage {stage}: measured {mean:.1} tuples/s/task < LW {lw}; \
           stopping task {victim}"
        ));
        self.scale_down(job, stage, victim).await
      } else {
        continue;
      };
      // Even a failed step waits for fresh rates, so a broken cell isn't hammered every report.
      job.scaled_at[stage] = Instant::now();
      if let Err(e) = result {
        tracing::error!("{}", e.message());
        job.audit.log(format_args!("autoscale step on stage {stage} failed: {}", e.message()));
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
    let output_task = (stage == job.last_stage()).then(|| {
      job.next_output_task += 1;
      job.next_output_task - 1
    });
    self
      .start_stage_drop(job, stage, uuid, vm, &topology, false, output_task)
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
    job.audit.log(format_args!(
      "ended task {victim} (stage {stage}) on vm {vm}: drained by downscale"
    ));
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
    restart: bool,
    output_task: Option<u64>,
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
        restart,
        final_output: job.final_output(output_task),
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
        output_task,
        vm,
        pid: started.pid,
        audit_file: started.audit_file,
        rate: None,
      },
    );
    job.audit_task(if restart { "restarted" } else { "started" }, uuid);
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
          .enumerate()
          .map(move |(pos, location)| (idx, pos, stage, location))
      })
      .map(|(idx, pos, stage, DropLocation { id, vm })| {
        let (vm, cell) = (*vm, self.cell(*vm));
        // final-stage drops start out as output tasks 0..k (start_job sets next_output_task to k)
        let output_task = (idx == spec.stages.len() - 1).then_some(pos as u64);
        let request = DropSpec {
          id: id.clone(),
          stage: Some(stage.clone()),
          mode: spec.mode.clone(),
          topology: Some(topology.clone()),
          source: None,
          restart: false,
          final_output: output_task.map(|output_task| FinalOutput {
            dkvs_dest_file: spec.dkvs_dest_file.clone(),
            output_task,
          }),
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
              output_task,
              vm,
              pid: started.pid,
              audit_file: started.audit_file,
              rate: None,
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

    // the replacement stores its output where the dead run did
    let output_task = job
      .dead
      .iter()
      .rev()
      .find(|(u, _)| *u == dead)
      .and_then(|(_, d)| d.output_task);
    self
      .start_stage_drop(job, stage, uuid, vm, &topology, true, output_task)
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

/// The framework's own flags in a stage's op_args, removed before the args reach the exe.
#[derive(Default)]
struct StageFlags {
  stateful: bool,
  partition_column: Option<u32>,
}

fn take_stage_flags(args: &mut Vec<String>) -> Result<StageFlags, Status> {
  let mut flags = StageFlags::default();
  let mut rest = Vec::with_capacity(args.len());
  let mut words = std::mem::take(args).into_iter();
  while let Some(word) = words.next() {
    let column = if word == STATEFUL_FLAG {
      flags.stateful = true;
      continue;
    } else if word == PARTITION_FLAG {
      words.next()
    } else if let Some(value) = word.strip_prefix(PARTITION_FLAG).and_then(|v| v.strip_prefix('=')) {
      Some(value.to_owned())
    } else {
      rest.push(word);
      continue;
    };
    let column = column
      .and_then(|c| c.parse().ok())
      .ok_or_else(|| Status::invalid_argument(format!("{PARTITION_FLAG} needs a column number")))?;
    flags.partition_column = Some(column);
  }
  *args = rest;
  Ok(flags)
}

fn build_topology(
  spec: &JobSpec,
  partition_columns: &[Option<u32>],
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
  let stages = partition_columns
    .iter()
    .map(|&partition_column| StageTopology {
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
      partition_column,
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
    let StartJobRequest {
      spec,
      source_vm,
      command,
    } = request.into_inner();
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
    let flags = spec
      .stages
      .iter_mut()
      .map(|stage| take_stage_flags(&mut stage.args))
      .collect::<Result<Vec<_>, _>>()?;
    let stateful = flags.iter().map(|f| f.stateful).collect::<Vec<_>>();
    let partition_columns = flags.iter().map(|f| f.partition_column).collect::<Vec<_>>();

    let mut job = self.job.write().await;
    if job.is_some() {
      return Err(Status::failed_precondition(
        "a job is already running; terminate_run first",
      ));
    }
    // spec: a new leader audit trail file for every RainStorm invocation
    let audit = Arc::new(
      Audit::create("leader_run")
        .map_err(|e| Status::internal(format!("can't create leader audit trail: {e}")))?,
    );
    audit.log(format_args!("run starting: {command}"));
    let failed = |e: &Status| audit.log(format_args!("run failed to start: {}", e.message()));
    let source_uuid = Uuid::now_v7();
    let topology = build_topology(
      &spec,
      &partition_columns,
      self.cells.keys().copied(),
      source_uuid,
      source_vm,
    )
    .inspect_err(failed)?;
    let mut drops = self.spawn_drops(&spec, &topology).await.inspect_err(failed)?;
    let topology_last_len = topology.stages.last().map_or(0, |s| s.drops.len() as u64);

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
      restart: false,
      final_output: None,
    };
    let started = match source_cell.start_job(source).await {
      Ok(started) => started.into_inner(),
      Err(e) => {
        self.stop_drops(&drops).await;
        let e = Status::new(
          e.code(),
          format!("vm {source_vm} failed to start source: {}", e.message()),
        );
        failed(&e);
        return Err(e);
      }
    };
    drops.insert(
      source_uuid,
      DropState {
        stage: None,
        output_task: None,
        vm: source_vm,
        pid: started.pid,
        audit_file: started.audit_file,
        rate: None,
      },
    );
    let new = Job {
      scaled_at: vec![Instant::now(); spec.stages.len()],
      spec,
      topology,
      drops,
      dead: Vec::new(),
      stateful,
      command,
      audit,
      next_output_task: topology_last_len,
      idle_reports: HashMap::new(),
      source_done: false,
      ended: false,
    };
    let mut ids: Vec<_> = new.drops.keys().copied().collect();
    ids.sort_unstable_by_key(|u| new.drops[u].stage.map_or(0, |s| s + 1));
    for uuid in ids {
      new.audit_task("started", uuid);
    }
    new.audit.log(format_args!("run started: {}", new.command));
    *job = Some(new);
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
    job.audit.log(format_args!(
      "detected failed task {uuid} (stage {stage}) on vm {vm} pid {pid}: killed by kill_task; \
       ended task {uuid}"
    ));
    job.bury(uuid);
    self
      .respawn(job, uuid, stage)
      .await
      .inspect_err(|e| {
        job
          .audit
          .log(format_args!("failed to restart task {uuid}: {}", e.message()))
      })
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
    if let Some(j) = job.take() {
      self.clear_cells().await;
      for (uuid, d) in &j.drops {
        j.audit.log(format_args!(
          "ended task {uuid} on vm {} pid {}: run terminated",
          d.vm, d.pid
        ));
      }
      if j.ended {
        j.audit.log(format_args!("run terminated (terminate_run): {}", j.command));
      } else {
        j.audit.log(format_args!(
          "run ended (terminate_run, before all input was processed): {}",
          j.command
        ));
      }
    } else {
      self.clear_cells().await;
    }
    Ok(Response::new(()))
  }

  /// Each cell reports its drops' input rates about once a second; this just queues them
  /// for `resource_manager`, so cells never wait on the job lock.
  async fn report_rates(
    &self,
    request: Request<ReportRatesRequest>,
  ) -> Result<Response<()>, Status> {
    let ReportRatesRequest {
      vm,
      rates,
      rejections,
      outstanding,
      source_done,
    } = request.into_inner();
    let rates = rates
      .into_iter()
      .map(|DropRate { id, tuples_per_sec }| {
        id.and_then(|id| Uuid::from_slice(&id.uuid).ok())
          .map(|uuid| (uuid, tuples_per_sec))
          .ok_or_else(|| Status::invalid_argument(format!("vm {vm} reported a bad drop id")))
      })
      .collect::<Result<Vec<_>, _>>()?;
    match self.rates.try_send(RateReport {
      vm,
      rates,
      rejections,
      outstanding,
      source_done,
    }) {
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
    let op_exe = job.op_exe(job.drops.get(&uuid).and_then(|d| d.stage)).to_owned();
    let Some(stage) = job.bury(uuid).map(|d| d.stage) else {
      return Ok(Response::new(()));
    };
    job.audit.log(format_args!(
      "detected failed task {uuid} on vm {vm} pid {pid} (op_exe {op_exe}); ended task {uuid}"
    ));
    match stage {
      Some(stage) => {
        tracing::warn!("drop {uuid} (stage {stage}) died; respawning");
        if let Err(e) = self.respawn(job, uuid, stage).await {
          tracing::error!("{}", e.message());
          job
            .audit
            .log(format_args!("failed to restart task {uuid}: {}", e.message()));
        }
      }
      // The source's read offset died with it, so the job can't continue correctly.
      None => {
        tracing::error!("source {uuid} died; aborting job");
        if let Some(j) = guard.take() {
          j.audit
            .log(format_args!("run ended (source failed, aborted): {}", j.command));
        }
        self.clear_cells().await;
      }
    }
    Ok(Response::new(()))
  }
}

#[cfg(test)]
mod tests {
  use super::*;

  fn args(words: &[&str]) -> Vec<String> {
    words.iter().map(|w| w.to_string()).collect()
  }

  #[test]
  fn framework_flags_are_stripped() {
    let mut a = args(&["2", "--partition-column", "2", "--stateful"]);
    let flags = take_stage_flags(&mut a).unwrap();
    assert_eq!(a, ["2"]);
    assert!(flags.stateful);
    assert_eq!(flags.partition_column, Some(2));

    let mut a = args(&["--partition-column=5", "x"]);
    assert_eq!(take_stage_flags(&mut a).unwrap().partition_column, Some(5));
    assert_eq!(a, ["x"]);

    let mut a = args(&["Bicycle"]);
    let flags = take_stage_flags(&mut a).unwrap();
    assert!(!flags.stateful && flags.partition_column.is_none());
  }

  #[test]
  fn partition_flag_needs_a_number() {
    assert!(take_stage_flags(&mut args(&["--partition-column"])).is_err());
    assert!(take_stage_flags(&mut args(&["--partition-column", "x"])).is_err());
  }
}
