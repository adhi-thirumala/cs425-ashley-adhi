use std::{path::PathBuf, sync::Arc};

use bytes::Bytes;
use clap::{Args, Subcommand, error::ErrorKind};
use dkvs_client::repl::{ClientCommands, ClientHandler};
use dshared::repl::Handler;
use tokio::{fs, task::JoinSet};
use tonic::transport::Channel;
use uuid::Uuid;

use drainstorm_shared::{
  Autoscale, JobSpec, Mode, Stage, StartJobRequest, TaskInfo, TaskRef,
  eye_service_client::EyeServiceClient, mode,
};

/// Chunks fetched concurrently per DKVS round trip when reassembling a chunked value.
const CHUNK_WINDOW: u64 = 8;

/// DKVS key of batch `n` of a drop's log, `n` counting up from 0: `<drop_uuid>#LOG#<n>` holds its
/// processed inputs (`P`) and the outputs it sent on (`O`), `<drop_uuid>#ACK#<n>` the outputs the
/// next stage acked (`A`).
fn log_chunk_key(id: &Uuid, part: &str, n: u64) -> String {
  format!("{id}#{part}#{n}")
}

/// DKVS key of chunk `n` written by final-stage task `task`: `<dest_file>#<task>#<n>`, both
/// counting up from 0 with no gaps.
fn output_chunk_key(dest_file: &str, task: u64, n: u64) -> String {
  format!("{dest_file}#{task}#{n}")
}

pub struct DrainstormEye {
  pub kv: ClientHandler,
  pub machine_num: u64,
  pub eye: EyeServiceClient<Channel>,
}

#[derive(Subcommand, Debug)]
#[command(rename_all = "snake_case")]
pub enum Commands {
  #[command(flatten)]
  Dkvs(ClientCommands),
  #[command(name = "RainStorm")]
  RainStorm(RainStormArgs),
  ListTasks,
  KillTask {
    vm_id: u64,
    pid: u32,
  },
  DumpLog {
    vm_id: u64,
    pid: u32,
    filename: PathBuf,
  },
  FinalStageOutput {
    dest_file: String,
  },
  TerminateRun,
}

#[derive(Args, Debug)]
#[command(rename_all = "snake_case")]
pub struct RainStormArgs {
  #[arg(value_parser = clap::value_parser!(u8).range(1..=3))]
  n_stages: u8,
  #[arg(value_parser = clap::value_parser!(u32).range(1..))]
  tasks_per_stage: u32,
  #[arg(required = true, num_args = 2..=6, value_names = ["OP_EXE", "OP_ARGS"])]
  ops: Vec<String>,
  #[arg(long)]
  input_src_file: PathBuf,
  #[arg(long)]
  dkvs_dest_file: String,
  #[arg(long, conflicts_with = "autoscale_enabled")]
  exactly_once: bool,
  #[arg(long, requires_all = ["input_rate", "lw", "hw"])]
  autoscale_enabled: bool,
  #[arg(long)]
  input_rate: Option<u64>,
  #[arg(long, requires = "autoscale_enabled")]
  lw: Option<u64>,
  #[arg(long, requires = "autoscale_enabled")]
  hw: Option<u64>,
}

impl RainStormArgs {
  /// the command as it would be typed, for the leader's audit trail (spec: record the
  /// invocation that started each run, with the exact parameters)
  fn command_line(&self) -> String {
    let mut words = vec![
      "RainStorm".to_owned(),
      self.n_stages.to_string(),
      self.tasks_per_stage.to_string(),
    ];
    words.extend(self.ops.iter().cloned());
    words.push("--input_src_file".to_owned());
    words.push(self.input_src_file.display().to_string());
    words.push("--dkvs_dest_file".to_owned());
    words.push(self.dkvs_dest_file.clone());
    if self.exactly_once {
      words.push("--exactly_once".to_owned());
    }
    if self.autoscale_enabled {
      words.push("--autoscale_enabled".to_owned());
    }
    for (flag, value) in [("--input_rate", self.input_rate), ("--lw", self.lw), ("--hw", self.hw)] {
      if let Some(value) = value {
        words.push(flag.to_owned());
        words.push(value.to_string());
      }
    }
    shlex::try_join(words.iter().map(String::as_str)).unwrap_or_else(|_| words.join(" "))
  }

  fn mode(&self) -> mode::Mode {
    match (self.exactly_once, self.lw, self.hw) {
      (true, _, _) => mode::Mode::ExactlyOnce(()),
      (false, Some(lw), Some(hw)) if self.autoscale_enabled => {
        mode::Mode::Autoscale(Autoscale { lw, hw })
      }
      _ => mode::Mode::Plain(()),
    }
  }

  async fn into_spec(self) -> anyhow::Result<JobSpec> {
    let mode = self.mode();
    // the source runs on this vm, so resolve the path here rather than in the cell's cwd
    let input_src_file = fs::canonicalize(&self.input_src_file)
      .await
      .map_err(|e| anyhow::anyhow!("{}: {e}", self.input_src_file.display()))?;
    Ok(JobSpec {
      tasks_per_stage: self.tasks_per_stage,
      stages: parse_stages(self.n_stages, self.ops)?,
      input_src_file: input_src_file.to_string_lossy().into_owned(),
      dkvs_dest_file: self.dkvs_dest_file,
      input_rate: self.input_rate,
      mode: Some(Mode { mode: Some(mode) }),
    })
  }
}

impl Handler for DrainstormEye {
  type Cmd = Commands;

  async fn handle(&self, cmd: Commands) -> anyhow::Result<String> {
    match cmd {
      Commands::Dkvs(cmd) => self.kv.handle(cmd).await,
      Commands::RainStorm(args) => self.rainstorm(args).await,
      Commands::ListTasks => self.list_tasks().await,
      Commands::KillTask { vm_id, pid } => self.kill_task(vm_id, pid).await,
      Commands::DumpLog {
        vm_id,
        pid,
        filename,
      } => self.dump_log(vm_id, pid, filename).await,
      Commands::FinalStageOutput { dest_file } => self.final_stage_output(dest_file).await,
      Commands::TerminateRun => self.terminate_run().await,
    }
  }
}

impl DrainstormEye {
  async fn rainstorm(&self, args: RainStormArgs) -> anyhow::Result<String> {
    let command = args.command_line();
    let request = StartJobRequest {
      spec: Some(args.into_spec().await?),
      source_vm: self.machine_num,
      command,
    };
    self.eye.clone().start_job(request).await?;
    Ok(format!(
      "started job with source on vm {}",
      self.machine_num
    ))
  }

  async fn list_tasks(&self) -> anyhow::Result<String> {
    let mut tasks = self.eye.clone().list_tasks(()).await?.into_inner().tasks;
    if tasks.is_empty() {
      return Ok("no tasks running".to_owned());
    }
    tasks.sort_unstable_by_key(|t| (t.vm, t.pid));
    Ok(
      std::iter::once(format!(
        "{:<4} {:<8} {:<32} {}",
        "VM", "PID", "OP_EXE", "AUDIT_FILE"
      ))
      .chain(tasks.into_iter().map(
        |TaskInfo {
           vm,
           pid,
           op_exe,
           audit_file,
           ..
         }| format!("{vm:<4} {pid:<8} {op_exe:<32} {audit_file}"),
      ))
      .collect::<Vec<_>>()
      .join("\n"),
    )
  }

  async fn kill_task(&self, vm: u64, pid: u32) -> anyhow::Result<String> {
    self.eye.clone().kill_task(TaskRef { vm, pid }).await?;
    Ok(format!("killed task {pid} on vm {vm}"))
  }

  async fn dump_log(&self, vm: u64, pid: u32, filename: PathBuf) -> anyhow::Result<String> {
    let id = self
      .eye
      .clone()
      .resolve_task(TaskRef { vm, pid })
      .await?
      .into_inner();
    let id = Uuid::from_slice(&id.uuid)?;
    let log = self.read_chunks(|n| log_chunk_key(&id, "LOG", n)).await?;
    let acks = self.read_chunks(|n| log_chunk_key(&id, "ACK", n)).await?;
    let text = [log.concat(), acks.concat()].concat();
    fs::write(&filename, &text).await?;
    Ok(format!(
      "wrote {} bytes ({} log + {} ack batches) of drop {id}'s log to {}",
      text.len(),
      log.len(),
      acks.len(),
      filename.display()
    ))
  }

  async fn final_stage_output(&self, dest_file: String) -> anyhow::Result<String> {
    let mut chunks = Vec::new();
    let mut tasks = 0;
    loop {
      let task_chunks = self
        .read_chunks(|n| output_chunk_key(&dest_file, tasks, n))
        .await?;
      if task_chunks.is_empty() {
        break;
      }
      chunks.extend(task_chunks);
      tasks += 1;
    }
    let output = chunks.concat();
    fs::write(&dest_file, &output).await?;
    Ok(format!(
      "wrote {} bytes from {tasks} final-stage tasks to {dest_file}",
      output.len()
    ))
  }

  async fn terminate_run(&self) -> anyhow::Result<String> {
    self.eye.clone().terminate_run(()).await?;
    Ok("terminated run".to_owned())
  }

  /// Reads chunks `key(0), key(1), ...` in windows of [`CHUNK_WINDOW`] concurrent gets, stopping
  /// at the first missing chunk.
  async fn read_chunks(&self, key: impl Fn(u64) -> String) -> anyhow::Result<Vec<Bytes>> {
    let alive: Arc<[_]> = self.kv.alive().await?.into();
    let mut chunks = Vec::new();
    for start in (0..).step_by(CHUNK_WINDOW as usize) {
      let mut window = (start..start + CHUNK_WINDOW)
        .map(|n| {
          let (client, alive, key) = (self.kv.client.clone(), alive.clone(), key(n));
          async move { client.get(key, &alive).await.map(|entry| (n, entry)) }
        })
        .collect::<JoinSet<_>>()
        .join_all()
        .await
        .into_iter()
        .collect::<Result<Vec<_>, _>>()?;
      // join_all yields in completion order
      window.sort_unstable_by_key(|&(n, _)| n);
      let before = chunks.len();
      chunks.extend(
        window
          .into_iter()
          .map_while(|(_, entry)| entry.map(|e| e.value)),
      );
      if chunks.len() - before < CHUNK_WINDOW as usize {
        break;
      }
    }
    Ok(chunks)
  }
}

fn parse_stages(n_stages: u8, ops: Vec<String>) -> Result<Vec<Stage>, clap::Error> {
  if ops.len() != 2 * n_stages as usize {
    return Err(clap::Error::raw(
      ErrorKind::WrongNumberOfValues,
      format!(
        "expected {n_stages} <OP_EXE> <OP_ARGS> pairs ({} words), got {} words\n",
        2 * n_stages,
        ops.len()
      ),
    ));
  }
  let mut ops = ops.into_iter();
  let mut stages = Vec::with_capacity(n_stages as usize);
  while let (Some(exe), Some(args)) = (ops.next(), ops.next()) {
    let Some(args) = shlex::split(&args) else {
      return Err(clap::Error::raw(
        ErrorKind::InvalidValue,
        format!("unbalanced quotes in args for '{exe}': {args:?}\n"),
      ));
    };
    stages.push(Stage { exe, args });
  }
  Ok(stages)
}
