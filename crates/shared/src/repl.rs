use std::{future::Future, io::Write};

use clap::{Command, FromArgMatches, Subcommand};
use rustyline_async::{Readline, ReadlineEvent};

/// A set of REPL commands (`Cmd`) and the state needed to execute them.
pub trait Handler {
  type Cmd: Subcommand;
  fn handle(&self, cmd: Self::Cmd) -> impl Future<Output = anyhow::Result<String>> + Send;
}

/// Parses `argv` (a command and its arguments) into `H::Cmd` and runs it; the result or error,
/// rendered for the console.
pub async fn run_once<H: Handler>(cli: &mut Command, handler: &H, argv: Vec<String>) -> String {
  match cli
    .try_get_matches_from_mut(argv)
    .and_then(|m| H::Cmd::from_arg_matches(&m))
  {
    Ok(cmd) => handler.handle(cmd).await.unwrap_or_else(|e| e.to_string()),
    Err(e) => e.render().to_string(),
  }
}

/// The command parser `repl` and `run_once` use.
pub fn command<H: Handler>() -> Command {
  H::Cmd::augment_subcommands(Command::new("repl").multicall(true))
}

/// Reads lines until `exit`, EOF, or Ctrl-C; each line is shell-split and parsed into `H::Cmd`.
pub async fn repl<H: Handler>(prompt: &str, handler: H) -> anyhow::Result<()> {
  let (mut rl, mut stdout) = Readline::new(prompt.into())?;
  let mut cli = command::<H>();

  loop {
    match rl.readline().await {
      Ok(ReadlineEvent::Line(line)) => {
        let line = line.trim();
        if line.is_empty() {
          continue;
        }
        rl.add_history_entry(line.into());
        if line == "exit" {
          break;
        }
        let res = match shlex::split(line) {
          None => "unbalanced quotes".to_string(),
          Some(argv) => run_once(&mut cli, &handler, argv).await,
        };
        let _ = writeln!(stdout, "{res}");
      }
      Ok(ReadlineEvent::Eof) | Ok(ReadlineEvent::Interrupted) => break,
      Err(e) => {
        let _ = writeln!(stdout, "Error reading command line: {e}");
      }
    }
  }

  rl.flush()?;
  Ok(())
}
