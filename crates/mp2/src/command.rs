use CustomError::StringError;
use std::{
  fmt, process,
  sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
  },
};

use atomic_float::AtomicF32;
use chrono::{DateTime, Utc};
use clap::Subcommand;
use tokio::{
  sync::{mpsc::Sender, oneshot},
  task::JoinSet,
};
use tracing::info;

use crate::{ControlRequest, MembershipListCommand, Opt, SusList, types::Member};

pub struct Context {
  pub tx: Sender<MembershipListCommand>,
  pub me: Member,
  pub suspicion_enabled: Arc<AtomicBool>,
  pub drop_rate: Arc<AtomicF32>,
  pub sus_members: Arc<SusList>,
}

#[derive(Debug)]
enum CustomError {
  StringError(String),
}

impl fmt::Display for CustomError {
  fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
    match self {
      CustomError::StringError(s) => write!(f, "String Error: {}", s),
    }
  }
}

impl std::error::Error for CustomError {}

type ReplReturn = Result<Option<String>, CustomError>;

async fn list_mem(context: &Context) -> ReplReturn {
  let (sender, receive) = oneshot::channel();
  if let Err(e) = context
    .tx
    .send(MembershipListCommand::AliveList {
      sender,
      increment: false,
    })
    .await
  {
    tracing::error!("failed to call alive list with error: {}", e.to_string());
    return Err(CustomError::StringError(
      "could not get alive list".to_string(),
    ));
  }
  let alive = match receive.await {
    Ok(list) => list,
    Err(e) => {
      tracing::error!("failed to get alive list with error: {}", e.to_string());
      return Err(CustomError::StringError(
        "could not get alive list".to_string(),
      ));
    }
  };
  //todo format better maybe
  Ok(Some(format!("Living nodes: {:?}", alive.nodes)))
}

fn list_self(context: &Context) -> ReplReturn {
  Ok(Some(format!(
    "{}:{} joined at {}",
    context.me.ip,
    context.me.port,
    Into::<DateTime<Utc>>::into(context.me.timestamp).format("%Y-%m-%d %H:%M:%S")
  )))
}

fn join(context: &Context) -> ReplReturn {
  Ok(Some(format!(
    "Nodes implicitly call join on start up.  This node started at {}",
    Into::<DateTime<Utc>>::into(context.me.timestamp).format("%Y-%m-%d %H:%M:%S")
  )))
}

fn leave(context: &Context) -> ReplReturn {
  info!(
    "node at {}:{} joined at {} left",
    context.me.ip,
    context.me.port,
    Into::<DateTime<Utc>>::into(context.me.timestamp)
      .format("%Y-%m-%d %H:%M:%S")
      .to_string()
  );
  process::exit(0);
}

// List all processes Pi ever suspected along with the time at which Pi suspected the process (since Pi launched)
fn display_suspects(context: &Context) -> ReplReturn {
  Ok(Some(format!("{}", context.sus_members)))
}

async fn switch(sus: bool, context: &Context) -> ReplReturn {
  context
    .tx
    .send(MembershipListCommand::Switch(sus))
    .await
    .map_err(|_| CustomError::StringError("send failure".to_string()))?;
  config(context, Opt::SuspicionEnabled(sus)).await
}

fn display_protocol(context: &Context) -> ReplReturn {
  Ok(Some(format!(
    "SUSPICION_ENABLED={}",
    context.suspicion_enabled.load(Ordering::Relaxed)
  )))
}

async fn set_drop_rate(rate: f32, context: &Context) -> ReplReturn {
  context.drop_rate.store(rate, Ordering::Relaxed);
  config(context, Opt::DropRate(rate)).await
}

async fn config(context: &Context, operation: Opt) -> ReplReturn {
  let (sender, rx) = oneshot::channel();
  context
    .tx
    .send(MembershipListCommand::ConfigList(sender))
    .await
    .map_err(|_| StringError("send failure".into()))?;
  let conns = rx.await.map_err(|_| StringError("send failure".into()))?;
  let conn_amt = conns.len();
  let mut handles = conns
    .into_iter()
    .map(|mut conn| async move {
      conn
        .control(tonic::Request::new(ControlRequest {
          opt: Some(operation),
        }))
        .await
    })
    .collect::<JoinSet<_>>();
  let mut yes = 0;
  while let Some(val) = handles.join_next().await {
    match val {
      Ok(Ok(summ)) => {
        if summ.into_inner().ack {
          yes += 1;
        }
      }
      Ok(Err(e)) => tracing::error!("config setting failed {}", e.to_string()),
      Err(e) => tracing::error!("join error??: {}", e.to_string()),
    }
  }
  match operation {
    Opt::SuspicionEnabled(val) => Ok(Some(format!(
      "SUSPICION_ENABLED={} FOR {} NODES OUT OF {}",
      val,
      yes + 1,
      conn_amt + 1
    ))),
    Opt::DropRate(val) => Ok(Some(format!(
      "DROP_RATE={} FOR {} NODES OUT OF {}",
      val,
      yes + 1,
      conn_amt + 1
    ))),
  }
}

#[derive(Debug, Subcommand)]
#[command(rename_all = "snake_case")]
pub enum Commands {
  ListSelf,
  ListMem,
  Join,
  Leave,
  DisplaySuspects,
  Switch {
    #[arg(action = clap::ArgAction::Set)]
    enabled: bool,
  },
  DisplayProtocol,
  SetDropRate {
    rate: f32,
  },
}

impl dshared::repl::Handler for Context {
  type Cmd = Commands;

  async fn handle(&self, cmd: Commands) -> anyhow::Result<String> {
    let res = match cmd {
      Commands::ListSelf => list_self(self),
      Commands::ListMem => list_mem(self).await,
      Commands::Join => join(self),
      Commands::Leave => leave(self),
      Commands::DisplaySuspects => display_suspects(self),
      Commands::Switch { enabled } => switch(enabled, self).await,
      Commands::DisplayProtocol => display_protocol(self),
      Commands::SetDropRate { rate } => set_drop_rate(rate, self).await,
    };
    Ok(res?.unwrap_or_default())
  }
}
