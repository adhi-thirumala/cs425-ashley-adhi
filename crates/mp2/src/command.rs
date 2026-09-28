use std::{
  fmt, process,
  sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
  },
};

use atomic_float::AtomicF32;
use chrono::{DateTime, Utc};
use clap::Command;
use reedline_repl_rs::{
  Repl,
  clap::{Arg, ArgMatches},
};
use tokio::{
  sync::{mpsc::Sender, oneshot},
  task::JoinSet,
};
use tracing::info;

use crate::{
  command::CustomError::StringError,
  membership::MembershipListCommand,
  types::{
    Member, SusList,
    health::{ControlRequest, control_request::Opt},
  },
};

struct Context {
  tx: Sender<MembershipListCommand>,
  me: Member,
  suspicion_enabled: Arc<AtomicBool>,
  drop_rate: Arc<AtomicF32>,
  sus_members: Arc<SusList>,
}

#[derive(Debug)]
enum CustomError {
  ReplError(reedline_repl_rs::Error),
  StringError(String),
}

impl From<reedline_repl_rs::Error> for CustomError {
  fn from(e: reedline_repl_rs::Error) -> Self {
    CustomError::ReplError(e)
  }
}

impl fmt::Display for CustomError {
  fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
    match self {
      CustomError::ReplError(e) => write!(f, "REPL Error: {}", e),
      CustomError::StringError(s) => write!(f, "String Error: {}", s),
    }
  }
}

impl fmt::Display for SusList {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    writeln!(f, "Suspicious Nodes:")?;
    self.list.iter().try_for_each(|value| {
      Ok(writeln!(
        f,
        "{}:{} at {}",
        value.0.ip,
        value.0.port,
        Into::<DateTime<Utc>>::into(value.1)
          .format("%Y-%m-%d %H:%M:%S")
          .to_string()
      )?)
    })?;
    Ok(())
  }
}

impl std::error::Error for CustomError {}

type ReplReturn = Result<Option<String>, CustomError>;

async fn list_mem(_args: ArgMatches, context: &mut Context) -> ReplReturn {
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

fn list_self(_args: ArgMatches, context: &mut Context) -> ReplReturn {
  Ok(Some(format!(
    "{}:{} joined at {}",
    context.me.ip,
    context.me.port,
    Into::<DateTime<Utc>>::into(context.me.timestamp)
      .format("%Y-%m-%d %H:%M:%S")
      .to_string()
  )))
}

fn join(_args: ArgMatches, context: &mut Context) -> ReplReturn {
  Ok(Some(format!(
    "Nodes implicitly call join on start up.  This node started at {}",
    Into::<DateTime<Utc>>::into(context.me.timestamp)
      .format("%Y-%m-%d %H:%M:%S")
      .to_string()
  )))
}

fn leave(_args: ArgMatches, context: &mut Context) -> ReplReturn {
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
fn display_suspects(_args: ArgMatches, context: &mut Context) -> ReplReturn {
  Ok(Some(format!("{}", context.sus_members)))
}

async fn switch(args: ArgMatches, context: &mut Context) -> ReplReturn {
  let sus = args
    .get_one::<String>("bool")
    .ok_or_else(|| CustomError::StringError("enter a bool".to_string()))?
    .parse()
    .map_err(|_| CustomError::StringError("could not parse to bool".to_string()))?;
  context.suspicion_enabled.store(sus, Ordering::Relaxed);
  config(context, Opt::SuspicionEnabled(sus)).await
}

fn display_protocol(_args: ArgMatches, context: &mut Context) -> ReplReturn {
  Ok(Some(format!(
    "SUSPICION_ENABLED={}",
    context.suspicion_enabled.load(Ordering::Relaxed)
  )))
}

async fn set_drop_rate(args: ArgMatches, context: &mut Context) -> ReplReturn {
  // also need to send a message
  let rate = args
    .get_one::<String>("rate")
    .ok_or_else(|| CustomError::StringError("enter a rate".to_string()))?
    .parse()
    .map_err(|_| CustomError::StringError("could not parse string to float".to_string()))?;
  context.drop_rate.store(rate, Ordering::Relaxed);
  config(context, Opt::DropRate(rate)).await
}

async fn config(context: &mut Context, operation: Opt) -> ReplReturn {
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
        if summ.into_inner().ack == true {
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

pub async fn repl(
  tx: Sender<MembershipListCommand>,
  me: Member,
  suspicion_enabled: Arc<AtomicBool>,
  drop_rate: Arc<AtomicF32>,
  sus_members: Arc<SusList>,
) -> Result<(), reedline_repl_rs::Error> {
  let context = Context {
    tx,
    me,
    suspicion_enabled,
    drop_rate,
    sus_members,
  };
  let mut repl = Repl::new(context)
    .with_name("dgroup")
    .with_description("a distributed membership protocol for CS 425")
    .with_prompt("dgroup> ")
    .with_command(Command::new("list_self"), list_self)
    .with_command_async(Command::new("list_mem"), |args, context| {
      Box::pin(list_mem(args, context))
    }) // what in the world is this
    .with_command(Command::new("join"), join)
    .with_command(Command::new("leave"), leave)
    .with_command(Command::new("display_suspects"), display_suspects)
    .with_command_async(
      Command::new("switch").arg(Arg::new("bool").required(true)),
      |args, context| Box::pin(switch(args, context)),
    )
    .with_command(Command::new("display_protocol"), display_protocol)
    .with_command_async(
      Command::new("set_drop_rate").arg(Arg::new("bool").required(true)),
      |args, context| Box::pin(set_drop_rate(args, context)),
    );

  repl.run_async().await
}
