use bytes::Bytes;
use hickory_resolver::Resolver;
use tokio::{sync::mpsc, task::JoinSet};

use clap::{Parser, Subcommand, ValueEnum};
use dgroup_member::{MembershipListCommand, types::Member};
use rustyline_async::{Readline, ReadlineEvent};
use std::{
  collections::HashMap,
  hash::{Hash, Hasher},
  io::Write,
  time::SystemTime,
};
use tokio::{fs, sync::oneshot};
use xxhash_rust::xxh3::Xxh3;

use crate::{
  db::Store,
  error::{DKVSError, NodeError, Op, Result},
  query::{connect, get, get_from_member, get_replicas, hash, put},
  types::{
    Config, Ring,
    kv::{Mode, ModeRequest, MultiPutRequest},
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
    vms: Vec<u16>,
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
  config: &Config,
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
    &config,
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
  config: &Config,
  ring: &Ring,
  membership_sender: &mpsc::Sender<MembershipListCommand>,
) -> Result<String> {
  let res = get(
    key.clone(),
    &config,
    &get_alive(membership_sender).await?,
    ring,
  )
  .await?;

  if let Some(entry) = res {
    write_to_file(filename, entry.value).await?;
    Ok(format!(
      "Successful GET, version ({}, {}, {}) value for {key} ({}) stored at {filename}",
      entry.timestamp,
      entry.addr,
      entry.port,
      hash(key)
    ))
  } else {
    Ok(format!(
      "Successful GET, value for {key} ({}) was NOT FOUND",
      hash(key)
    ))
  }
}

async fn handle_ls(key: &String, config: &Config, ring: &Ring) -> Result<String> {
  let (replicas, _) = get_replicas(key, &config, ring, &vec![], Op::Write, false)?;
  let hashes = replicas
    .into_iter()
    .map(|replica| {
      let mut hasher = Xxh3::default();
      replica.hash(&mut hasher);
      (replica, hasher.finish())
    })
    .collect::<Vec<_>>();

  Ok(format!(
    "Key {key} ({}) is stored at {hashes:#?}",
    hash(key)
  ))
}

async fn handle_liststore(
  store: &Store,
  config: &Config,
  number_map: &HashMap<u16, Member>,
  machine_num: u16,
) -> Result<String> {
  // machines do not know who they are

  let list = store
    .get_all()
    .await?
    .into_iter()
    .map(|key| (key.clone(), hash(&key)))
    .collect::<Vec<_>>();
  let me = number_map[&machine_num];
  let mut hasher = Xxh3::default();
  me.hash(&mut hasher);
  let hash = hasher.finish();

  Ok(format!(
    "Keys (hash) stored at {}:{} with ring_id {hash}\n{list:#?}",
    config.ip, config.port
  ))
}

async fn handle_getfromreplica(
  vm: String, // i suspect this is an annoying string for us
  key: String,
  filename: String,
  port: u16,
  config: &Config,
) -> Result<String> {
  let ip = Resolver::builder_tokio()?
    .build()?
    .lookup_ip(&vm)
    .await?
    .into_iter()
    .next()
    .ok_or_else(|| DKVSError::NetError(hickory_resolver::net::NetError::NoConnections))?;
  let value = get_from_member(
    Member {
      ip,
      port,
      timestamp: SystemTime::now(),
    },
    key.clone(),
    true,
    config,
  )
  .await;
  match value {
    Ok(resp) => match resp.0.entry {
      Some(entry) => fs::write(&filename, entry.value)
        .await
        .map(|_| {
          format!(
            "WROTE KEY {key} with VERSION ({}, {}, {}) TO FILE {filename} from {vm}:{port}",
            entry.addr, entry.port, entry.timestamp
          )
        })
        .map_err(|e| DKVSError::Io {
          path: filename.into(),
          source: e,
        }),
      None => Ok(format!("KEY {key} not NOT FOUND from {vm}:{port}")),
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

async fn handle_listmemids(
  membership_sender: &mpsc::Sender<MembershipListCommand>,
  ring: &Ring,
) -> Result<String> {
  Ok(format!(
    "alive nodes: {:#?}\n ring: {:#?}",
    get_alive(membership_sender).await?,
    ring.into_iter().collect::<Vec<_>>()
  ))
}

async fn handle_consistency_mode(
  membership_sender: &mpsc::Sender<MembershipListCommand>,
  mode: Consistency,
  config: &Config,
) -> Result<String> {
  let mode: Mode = mode.into();
  let mut tasks = get_alive(&membership_sender)
    .await?
    .into_iter()
    .map(|member| {
      let config = config.clone();
      async move {
        connect(member, &config)
          .await?
          .0
          .mode(ModeRequest { mode: mode.into() })
          .await
          .map_err(|e| NodeError::Rpc {
            member,
            source: Box::new(e),
          })?;
        Ok::<_, NodeError>(member)
      }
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

async fn handle_multiput(
  members: Vec<u16>,
  key: String,
  number_map: &HashMap<u16, Member>,
  config: &Config,
) -> Result<String> {
  let mut tasks = members
    .into_iter()
    .map(|machine_num| {
      let key = key.clone();
      let member = number_map[&machine_num].clone();
      let config = config.clone();
      async move {
        connect(member, &config)
          .await?
          .0
          .multi_put(MultiPutRequest { key })
          .await
          .map_err(|e| NodeError::Rpc {
            member: member,
            source: Box::new(e),
          })?;
        Ok::<_, NodeError>(member)
      }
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
    "ran multiput on {acks:#?}, received errors {errs:#?}"
  ))
}

// --help is automatically generated -- but it seems i did it wrong
pub(crate) async fn repl(
  config: Config,
  ring: Ring,
  membership_sender: mpsc::Sender<MembershipListCommand>,
  store: Store,
  number_map: HashMap<u16, Member>,
  machine_num: u16,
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
            Commands::Get { key, filename } => {
              handle_get(&key, &filename, &config, &ring, &membership_sender).await
            }
            Commands::Ls { key } => handle_ls(&key, &config, &ring).await,
            Commands::Liststore => {
              handle_liststore(&store, &config, &number_map, machine_num).await
            }
            Commands::Getfromreplica {
              vm,
              port,
              key,
              filename,
            } => handle_getfromreplica(vm, key, filename, port, &config).await,
            Commands::ListMemIds => handle_listmemids(&membership_sender, &ring).await,
            Commands::Multiput { key, vms } => {
              handle_multiput(vms, key, &number_map, &config).await
            }
            Commands::ConsistencyMode { mode } => {
              handle_consistency_mode(&membership_sender, mode, &config).await
            }
            Commands::Exit => break,
          },
          Err(e) => Ok(format!("Command not recognized: {e}")),
        };

        let _ = match res {
          Ok(val) => writeln!(stdout, "{val}"),
          Err(e) => writeln!(stdout, "{e}"),
        };
      }
      Ok(ReadlineEvent::Eof) | Ok(ReadlineEvent::Interrupted) => break,
      Err(e) => {
        let _ = writeln!(stdout, "Error reading command line: {e}");
      }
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
