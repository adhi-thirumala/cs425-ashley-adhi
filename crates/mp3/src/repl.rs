use std::sync::mpsc;

use arc_swap::ArcSwap;
use clap::{Parser, Subcommand, ValueEnum};
use dgroup_member::MembershipListCommand;
use rustyline_async::{Readline, ReadlineEvent};
use std::io::Write;
use tokio::{fs, sync::oneshot};

use crate::{
  db::Store,
  error::DKVSError,
  query::{get, hash, put},
  types::{Config, Ring},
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
enum Consistency {
  Strong,
  #[value(name = "eventual-noRR")]
  EventualNoRr,
  #[value(name = "eventual-RR")]
  EventualRr,
}

// DRY!!
macro_rules! send {
  ($tx: expr, $command: ident) => {{
    let (sender, receive) = oneshot::channel();
    if let Err(e) = $tx.send(MembershipListCommand::$command(sender)) {
      // mpmc does not implement Future?
      tracing::error!("failed to send command with error: {}", e.to_string());
      continue;
    }
    match receive.await {
      Ok(val) => val,
      Err(e) => {
        tracing::error!(
          "failed to process {} with error: {}",
          stringify!($command),
          e.to_string()
        );
        continue;
      }
    }
  }};
}

// --help is automatically generated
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
        let cmd = match Cli::try_parse_from(line.trim().split_whitespace()) {
          Ok(cli) => match cli.command {
            Commands::Put { key, filename } => {
              match put(
                key,
                fs::read(&filename)
                  .await
                  .map_err(|e| DKVSError::Io {
                    path: filename.into(),
                    source: e,
                  })?
                  .into(),
                &config.load(),
                send!(membership_sender, List).nodes.into(), // refactor
                &ring,
              )
              .await
              {
                Ok(nodes) => {
                  // maybe do that reverse dns stuff
                  writeln!(
                    stdout,
                    "{filename} written with {key} ({}) at nodes {nodes:?}",
                    hash(&key)
                  )
                }
                Err(e) => writeln!(stdout, "Error: {e:?}"),
              };
            }
            Commands::Get { key, filename } => todo!(),
            Commands::Ls { key } => todo!(),
            Commands::Liststore => todo!(),
            Commands::Getfromreplica { vm, key, filename } => todo!(),
            Commands::ListMemIds => todo!(),
            Commands::Multiput { key, vms } => todo!(),
            Commands::ConsistencyMode { mode } => todo!(),
            Commands::Exit => todo!(),
          },
          Err(e) => todo!(),
        };
      }
      Ok(ReadlineEvent::Eof) | Ok(ReadlineEvent::Interrupted) => break,
      Err(e) => todo!(),
    };
  }

  rl.flush()?;

  // put key filename
  // get key filename
  // ls key
  // liststore
  // getfromreplica VM[n] key filename
  // list_mem_ids
  // multiput key vm1 ... vmn
  // consistency_mode strong, eventual-noRR, eventual-RR
  // help
  // ashley just make this into a clap struct somehow - maybe make with clanker
  Ok(())
}
