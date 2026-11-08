// there is way more printing to do

use anyhow::{anyhow};
use bytes::Bytes;
use hickory_resolver::Resolver;
use tokio::{sync::mpsc, task::JoinSet}; 

use arc_swap::ArcSwap;
use clap::{Parser, Subcommand, ValueEnum};
use dgroup_member::{MembershipListCommand, types::Member};
use rustyline_async::{Readline, ReadlineEvent};
use std::{io::Write, time::SystemTime};
use tokio::{fs, sync::oneshot};

use crate::{
  db::Store,
  error::{
    NodeError, Op, {DKVSError, Result},
  },
  query::{connect, get, get_replicas, get_from_member, hash, put},
  types::{
    Config, Ring,
    kv::GetRequest,
    kv::{
      Mode::{self},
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
    port: u16,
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

async fn write_to_file(filename: &String, bytes: Bytes) -> Result<()> {
  Ok(
    fs::write(filename.clone(), bytes)
      .await
      .map_err(|e| DKVSError::Io {
        path: filename.into(),
        source: e,
      })?,
  )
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
    &get_alive(membership_sender).await?,
    &ring,
  )
  .await?;
  Ok(format!(
    // maybe do that reverse dns stuff
    "{filename} written with {key} ({}) at nodes {acks:?}",
    hash(&key)
  ))
}

async fn handle_get(
  key: &String,
  filename: &String,
  config: &ArcSwap<Config>,
  ring: &Ring,
  membership_sender: &mpsc::Sender<MembershipListCommand>,
) -> Result<String> {
  let res = get(
    key.clone(),
    &config.load(),
    &get_alive(membership_sender).await?,
    ring,
  )
  .await?;

  if let Some(bytes) = res {
    write_to_file(filename, bytes).await?;
    Ok(format!(
      "Successful GET, value for {key} ({}) stored at {filename}",
      hash(key)
    ))
  } else {
    Ok(format!("Successful GET, no value was found"))
  }
}

async fn handle_ls(
  key: &String,
  config: &ArcSwap<Config>,
  ring: &Ring,
  membership_sender: &mpsc::Sender<MembershipListCommand>,
) -> Result<String> {
  let (replicas, _) = get_replicas(
    key,
    &config.load(),
    ring,
    &get_alive(membership_sender).await?,
    Op::Write,
  )?;

  Ok(format!(
    "Key {key} ({}) is stored at {replicas:#?}",
    hash(key)
  ))
}

async fn handle_liststore(store: &Store) -> Result<String> {
  // machines do not know who they are
  let me = "String";

  let list = store
    .get_all()
    .await?
    .into_iter()
    .map(|key| (key.clone(), hash(&key)))
    .collect::<Vec<_>>();

  Ok(format!("Keys (hash) stored at {me}\n{list:#?}"))
}

async fn handle_getfromreplica(
  vm: String, // i suspect this is an annoying string for us
  key: String,
  filename: String,
) -> Result<String> {
  // connect to the VM
  let member = Member {
    ip: "0.0.0.0".parse().unwrap(),
    port: 0,
    timestamp: SystemTime::now(),
  }; // haha

  // send the get for key
  let resp = connect(member)
    .await?
    .0
    .get(tonic::Request::new(GetRequest {
      key: key.clone(),
      value: true,
    }))
    .await
    .map_err(|e| NodeError::Rpc {
      member,
      source: Box::new(e),
    })?
    .into_inner()
    .entry;

  if let Some(entry) = resp {
    write_to_file(&filename, entry.value).await?;
    Ok(format!(
      "Successful GET from replica {vm} for {key}, result stored at {filename}"
    ))
  } else {
    // return not found
    Ok(format!(
      "Successful GET from replica {vm} for {key}, no value found"
    ))
  }
}

async fn handle_listmemids(ring: &Ring) -> Result<String> {
  Ok(format!("{:#?}", ring.into_iter().collect::<Vec<_>>()))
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
            Commands::Getfromreplica {
              vm,
              port,
              key,
              filename,
            } => {
              let ip = Resolver::builder_tokio()?
                .build()?
                .lookup_ip(&vm)
                .await?
                .into_iter()
                .next()
                .ok_or_else(|| {
                  DKVSError::NetError(hickory_resolver::net::NetError::NoConnections)
                })?;
              let value = get_from_member(
                Member {
                  ip,
                  port,
                  timestamp: SystemTime::now(),
                },
                key.clone(),
                true,
              )
              .await;
              match value {
                Ok(resp) => match resp.entry {
                  Some(entry) => fs::write(&filename, entry.value)
                    .await
                    .map(|_| format!("WROTE KEY {key} TO FILE {filename} from {vm}:{port}"))
                    .map_err(|e| DKVSError::Io {
                      path: filename.into(),
                      source: e,
                    }),
                  None => Ok("NOT FOUND".into()),
                },
                Err(e) => Err(if e.is_timeout() {
                  DKVSError::Timeout {
                    op: Op::Read,
                    acks: 0,
                    needed: 1,
                  }
                } else {
                  DKVSError::QuorumFailed {
                    op: Op::Read,
                    acks: 0,
                    needed: 1,
                    node_errors: vec![e],
                  }
                }),
              }
            }
            Commands::ListMemIds => todo!(),
            Commands::Get { key, filename } => {
              handle_get(&key, &filename, &config, &ring, &membership_sender).await
            }
            Commands::Ls { key } => handle_ls(&key, &config, &ring, &membership_sender).await,
            Commands::Liststore => handle_liststore(&store).await,
            Commands::ListMemIds => handle_listmemids(&ring).await,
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
