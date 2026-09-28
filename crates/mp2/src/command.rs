use std::{
  fmt, process,
  sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
  },
};

use atomic_float::AtomicF32;
use clap::Command;
use reedline_repl_rs::{
  Repl,
  clap::{Arg, ArgMatches},
};
use tokio::sync::{mpsc::Sender, oneshot};

use crate::{membership::MembershipListCommand, types::Member};

struct Context {
  tx: Sender<MembershipListCommand>,
  me: Member,
  suspicion_enabled: Arc<AtomicBool>,
  drop_rate: Arc<AtomicF32>,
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

impl std::error::Error for CustomError {}

type ReplReturn = Result<Option<String>, CustomError>;

async fn list_mem(_args: ArgMatches, context: &mut Context) -> ReplReturn {
  let (chan, receive) = oneshot::channel();
  if let Err(e) = context
    .tx
    .send(MembershipListCommand::AliveList(chan))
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

  Ok(Some(format!("Living nodes: {:?}", alive.nodes)))
}

fn list_self(_args: ArgMatches, context: &mut Context) -> ReplReturn {
  Ok(Some(format!("ip: {}, port: {}, timestamp: {:?}", context.me.ip, context.me.port, context.me.timestamp)))
}

fn join(_args: ArgMatches, context: &mut Context) -> ReplReturn {
  Ok(Some(format!(
    "Nodes implicitly call join on start up.  This node started at {:?}",
    context.me.timestamp
  )))
}

fn leave(_args: ArgMatches, _context: &mut Context) -> ReplReturn {
  process::exit(0);
}

// TODO: wtf
// List all processes Pi ever suspected along with the time at which Pi suspected the process (since Pi launched)
fn display_suspects(_args: ArgMatches, _context: &mut Context) -> ReplReturn {
  Ok(Some(format!("PID: {}", process::id())))
}

fn switch(args: ArgMatches, context: &mut Context) -> ReplReturn {
  // also need to send a message
  context.suspicion_enabled.store(
    args
      .get_one::<String>("bool")
      .ok_or_else(|| CustomError::StringError("enter a bool".to_string()))?
      .parse()
      .map_err(|_| CustomError::StringError("could not parse to bool".to_string()))?,
    Ordering::Relaxed,
  );
  Ok(Some(format!(
    "SUSPICION_ENABLED={}",
    context.suspicion_enabled.load(Ordering::Relaxed)
  )))
}

fn display_protocol(_args: ArgMatches, context: &mut Context) -> ReplReturn {
  Ok(Some(format!(
    "SUSPICION_ENABLED={}",
    context.suspicion_enabled.load(Ordering::Relaxed)
  )))
}

fn set_drop_rate(args: ArgMatches, context: &mut Context) -> ReplReturn {
  // also need to send a message
  let rate = args
    .get_one::<String>("rate")
    .ok_or_else(|| CustomError::StringError("enter a rate".to_string()))?
    .parse()
    .map_err(|_| CustomError::StringError("could not parse string to float".to_string()))?;
  context.drop_rate.store(rate, Ordering::Relaxed);
  Ok(Some(format!(
    "Drop rate set to: {}",
    context.drop_rate.load(Ordering::Relaxed)
  )))
}

// ??
async fn update_prompt<T>(_context: &mut T) -> ReplReturn {
  Ok(Some("updated".to_string()))
}

pub async fn repl(
  tx: Sender<MembershipListCommand>,
  me: Member,
  suspicion_enabled: Arc<AtomicBool>,
  drop_rate: Arc<AtomicF32>,
) -> Result<(), reedline_repl_rs::Error> {
  let context = Context {
    tx,
    me,
    suspicion_enabled,
    drop_rate,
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
    .with_command(
      Command::new("switch").arg(Arg::new("bool").required(true)),
      switch,
    )
    .with_command(Command::new("display_protocol"), display_protocol)
    .with_command(
      Command::new("set_drop_rate").arg(Arg::new("rate").required(true)),
      set_drop_rate,
    );

  repl.run_async().await
}
