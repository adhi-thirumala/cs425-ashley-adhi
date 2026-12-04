use std::{collections::HashMap, path::PathBuf};

use clap::{Subcommand, error::ErrorKind};
use dkvs_client::repl::{ClientCommands, ClientHandler};
use dshared::repl::Handler;
use tonic::transport::Channel;

use drainstorm_shared::cell_service_client::CellServiceClient;

pub struct DrainstormEye {
  pub kv: ClientHandler,
  pub machine_num: u16,
  pub machine_channels: HashMap<u64, CellServiceClient<Channel>>,
}

#[derive(Subcommand, Debug)]
#[command(rename_all = "snake_case")]
pub enum Commands {
  #[command(flatten)]
  Dkvs(ClientCommands),
  #[command(name = "RainStorm", rename_all = "snake_case")]
  RainStorm {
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
  },
  ListTasks, //storable in dkvs or just in memory of the coordinator - second seems simpler
  KillTask {
    vm_id: u64,
    pid: u32,
  }, //trivially implementable via grpc
  DumpLog {
    vm_id: u64,
    pid: u32,
    filename: PathBuf,
  }, //what is the point of this we have mp1 bro
  FinalStageOutput {
    dest_file: String,
  }, //trivial via grpc
  TerminateRun, //trivial via grpc
}

impl Handler for DrainstormEye {
  type Cmd = Commands;

  async fn handle(&self, cmd: Commands) -> anyhow::Result<String> {
    match cmd {
      Commands::Dkvs(cmd) => self.kv.handle(cmd).await,
      Commands::RainStorm {
        n_stages,
        tasks_per_stage,
        ops,
        input_src_file,
        dkvs_dest_file,
        exactly_once,
        autoscale_enabled,
        input_rate,
        lw,
        hw,
      } => {
        let stages = parse_stages(n_stages, ops)?;
        todo!()
      }
      Commands::ListTasks => todo!(),
      Commands::KillTask { vm_id, pid } => todo!(),
      Commands::DumpLog {
        vm_id,
        pid,
        filename,
      } => todo!(),
      Commands::FinalStageOutput { dest_file } => todo!(),
      Commands::TerminateRun => todo!(),
    }
  }
}

struct Stage {
  exe: PathBuf,
  args: Vec<String>, //might be a more idiomatic way to do this - also like we dont want to fuck with clap - not sure where it would ever determine where this ends, so maybe just make this a String during clap parse and shlex it later? - so explicitly quote it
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
    stages.push(Stage {
      exe: exe.into(),
      args,
    });
  }
  Ok(stages)
}
