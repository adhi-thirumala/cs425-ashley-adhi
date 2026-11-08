use anyhow::{anyhow, bail};
use tokio::{sync::mpsc, task::JoinSet}; // hhhhhhhhhhh

use arc_swap::ArcSwap;
use clap::{Parser, Subcommand, ValueEnum};
use dgroup_member::{MembershipListCommand, types::Member};
use rustyline_async::{Readline, ReadlineEvent};
use std::io::Write;
use tokio::{fs, sync::oneshot};

use crate::{
  db::Store,
  error::{DKVSError, NodeError, Result},
  query::{connect, hash, put},
  types::{
    Config, Ring,
    kv::{
      Mode::{self, Eventual},
      ModeRequest,
    },
  },
};

#[derive(Debug, Parser)]
#[command(multicall = true)]
struct Cli {
  #[command(subcommand)]
  command: Commands,
}

#[derive(Debug, Subcommand)]
#[command(rename_all = "snake_case")]
enum Commands {
  Put {
    key: String,
    filename: String,
  },
  Get {
    key: String,
    filename: String,
  },
  Ls {
    key: String,
  },
  Liststore,
  Getfromreplica {
    vm: String,
    key: String,
    filename: String,
  },
  ListMemIds,
  Multiput {
    key: String,
    #[arg(required = true, num_args = 1..)]
    vms: Vec<String>,
  },
  ConsistencyMode {
    #[arg(value_enum)]
    mode: Consistency,
  },
  Exit,
}

#[derive(ValueEnum, Clone, Copy, Debug)]
pub(crate) enum Consistency {
  Strong,
  #[value(name = "eventual-noRR")]
  EventualNoRr,
  #[value(name = "eventual-RR")]
  EventualRr,
}

// maybe too many ?s
async fn get_alive(membership_sender: &mpsc::Sender<MembershipListCommand>) -> Result<Vec<Member>> {
  let (sender, receive) = oneshot::channel();
  membership_sender
    .send(MembershipListCommand::AliveListMembers { sender })
    .await
    .map_err(|e| DKVSError::MembershipError {
      error: e.to_string(),
    })?;
  Ok(receive.await.map_err(|e| DKVSError::MembershipError {
    error: e.to_string(),
  })?)
}

async fn handle_put(
  key: &String,
  filename: &String,
  config: &ArcSwap<Config>,
  ring: &Ring,
  membership_sender: &mpsc::Sender<MembershipListCommand>,
) -> Result<String> {
  let members = get_alive(&membership_sender).await?;

  let acks = put(
    key.clone(),
    fs::read(&filename)
      .await
      .map_err(|e| DKVSError::Io {
        path: filename.clone().into(),
        source: e,
      })?
      .into(),
    &config.load(),
    &members,
    &ring,
  )
  .await?;
  Ok(format!(
    // maybe do that reverse dns stuff
    "{filename} written with {key} ({}) at nodes {acks:?}",
    hash(&key)
  ))
}

async fn handle_consistency_mode(
  membership_sender: &mpsc::Sender<MembershipListCommand>,
  mode: Consistency,
) -> Result<String> {
  let mode: Mode = mode.into();
  let mut tasks = get_alive(&membership_sender)
    .await?
    .into_iter()
    .map(|member| async move {
      connect(member)
        .await?
        .0
        .mode(ModeRequest { mode: mode.into() })
        .await
        .map_err(|e| NodeError::Rpc {
          member,
          source: Box::new(e),
        })?;
      Ok::<_, NodeError>(member)
    })
    .collect::<JoinSet<_>>();
  let mut acks = Vec::with_capacity(tasks.len());
  let mut errs = Vec::with_capacity(tasks.len());
  while let Some(val) = tasks.join_next().await {
    match val {
      Ok(Ok(mem)) => acks.push(mem),
      Ok(Err(e)) => {
        tracing::error!("receieved error when updating mode with error {}", e);
        errs.push(e);
      }
      Err(e) => tracing::error!("join error lmao {e}"),
    }
  }
  Ok(format!(
    "switched {acks:#?} to mode {mode:#?}. received errors {errs:#?}"
  ))
}

// --help is automatically generated -- but it seems i did it wrong
pub(crate) async fn repl(
  config: ArcSwap<Config>,
  ring: Ring,
  membership_sender: mpsc::Sender<MembershipListCommand>,
  store: Store,
) -> anyhow::Result<()> {
  let (mut rl, mut stdout) = Readline::new("> dvks ".into())?;

  loop {
    match rl.readline().await {
      Ok(ReadlineEvent::Line(line)) => {
        let line = line.trim();
        if line.is_empty() {
          continue;
        }
        rl.add_history_entry(line.into());
        let line = line.split_whitespace();
        let res = match Cli::try_parse_from(line) {
          Ok(cli) => match cli.command {
            Commands::Put { key, filename } => {
              handle_put(&key, &filename, &config, &ring, &membership_sender).await
            }
            Commands::Get { key, filename } => todo!(),
            Commands::Ls { key } => todo!(),
            Commands::Liststore => todo!(),
            Commands::Getfromreplica { vm, key, filename } => todo!(),
            Commands::ListMemIds => todo!(),
            Commands::Multiput { key, vms } => todo!(),
            Commands::ConsistencyMode { mode } => {
              handle_consistency_mode(&membership_sender, mode).await
            }
            Commands::Exit => break,
          },
          Err(e) => {
            return Err(anyhow!("Command not recognized: {e}"));
          }
        };

        let _ = match res {
          Ok(val) => writeln!(stdout, "{val}"),
          Err(e) => writeln!(stdout, "{e}"),
        };
      }
      Ok(ReadlineEvent::Eof) | Ok(ReadlineEvent::Interrupted) => break,
      Err(e) => todo!(),
    };
  }

  rl.flush()?;
  Ok(())
}

impl Into<crate::types::kv::Mode> for Consistency {
  fn into(self) -> crate::types::kv::Mode {
    match self {
      Consistency::Strong => crate::types::kv::Mode::Strong,
      Consistency::EventualNoRr => crate::types::kv::Mode::Eventual,
      Consistency::EventualRr => crate::types::kv::Mode::EventualRr,
    }
  }
}
