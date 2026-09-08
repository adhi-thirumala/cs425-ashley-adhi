use anyhow::bail;
use futures::{StreamExt, future::try_join_all, stream::FuturesUnordered};
use hickory_resolver::Resolver;
use query::QueryRequest;
use query::query_client::QueryClient;
use rustyline_async::{Readline, ReadlineEvent, SharedWriter};
use serde::Deserialize;
use std::{error::Error, io::Write, path::PathBuf};
use toml::from_str;
use tonic::transport::Channel;

mod query {
  tonic::include_proto!("dgrep");
}
#[derive(Deserialize)]
struct Config {
  machines: Vec<Machine>,
}
#[derive(Deserialize)]
struct Machine {
  hostname: String,
  port: u16,
}

pub async fn client(config: PathBuf) -> Result<(), anyhow::Error> {
  let machines: Config = from_str(&tokio::fs::read_to_string(&config).await?)?;
  let resolver = Resolver::builder_tokio()?.build()?;

  // resolve IPs
  let connections = try_join_all(machines.machines.into_iter().map(|machine| {
    let res = resolver.clone();
    async move {
      let lookup_ip = res.lookup_ip(&machine.hostname).await?;
      let ip = match lookup_ip.iter().next() {
        Some(ip) => {
          tracing::info!("{} resolved to {}", machine.hostname, ip.to_string());
          ip
        }
        None => panic!("cannot find IP for machine"),
      };
      let uri = format!("http://{}:{}", ip.to_string(), machine.port);
      tracing::error!("trying to connect to {}", uri);
      let connection = match QueryClient::connect(uri).await {
        Ok(conn) => conn,
        Err(e) => {
          let mut source = e.source();
          while let Some(src) = source {
            tracing::error!("caused by {}", src);
            source = src.source();
          }
          bail!(e.to_string())
        }
      };
      tracing::info!("made connection to {}", machine.hostname);
      Ok::<_, anyhow::Error>(connection)
    }
  }))
  .await?;

  let (mut rl, mut stdout) = Readline::new("> dgrep ".into())?;

  rl.should_print_line_on(true, true);

  loop {
    match rl.readline().await {
      Ok(ReadlineEvent::Line(line)) => {
        request(line, &mut connections.clone(), &mut rl, stdout.clone()).await;
      }
      Ok(ReadlineEvent::Eof) => {
        writeln!(stdout, "Exiting...")?;
        break;
      }
      Ok(ReadlineEvent::Interrupted) => writeln!(stdout, "^C")?,
      Err(err) => tracing::error!("Received err: {}", err),
    };
  }

  rl.flush()?;
  Ok(())
}

async fn request(
  command: String,
  connections: &mut Vec<QueryClient<Channel>>,
  rl: &mut Readline,
  mut stdout: SharedWriter,
) {
  let mut futures = connections
    .into_iter()
    .map(|server| {
      server.query(tonic::Request::new(QueryRequest {
        expression: command.clone(),
      }))
    })
    .collect::<FuturesUnordered<_>>();

  while let Some(resp) = futures.next().await {
    match resp {
      Ok(r) => {
        let result = r.into_inner();
        let _ = writeln!(
          stdout,
          "Output from Machine #{} \n{}",
          result.machine_number, result.result
        );
        let _ = rl.flush();
      }
      Err(e) => {
        let _ = writeln!(stdout, "request failed with error {} ", e.to_string());
      }
    };
  }
  tracing::info!("finished processing request");
}
