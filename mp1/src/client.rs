use anyhow::bail;
use futures::{StreamExt, future::try_join_all, stream::FuturesUnordered};
use hickory_resolver::Resolver;
use query::QueryRequest;
use query::query_client::QueryClient;
use serde::Deserialize;
use std::{
  error::Error,
  io::{Write, stdout},
  path::PathBuf,
  time::Duration,
}; //io::Write, path::PathBuf};
use tokio::time::Instant;
use toml::from_str;
use tonic::transport::{Channel, Endpoint};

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

pub async fn client(config: PathBuf, query: String) -> Result<(), anyhow::Error> {
  tracing::debug!("running grep query {}", query);
  let machines: Config = from_str(&tokio::fs::read_to_string(&config).await?)?;
  let resolver = Resolver::builder_tokio()?.build()?;

  // async make connections at once
  let mut connections = try_join_all(machines.machines.into_iter().map(|machine| {
    let res = resolver.clone();
    async move {
      let lookup_ip = res.lookup_ip(&machine.hostname).await?;
      let ip = match lookup_ip.iter().next() {
        Some(ip) => {
          tracing::debug!("{} resolved to {}", machine.hostname, ip.to_string());
          ip
        }
        //this feels stupid but not sure how to add a dummy connection in?
        None => bail!("cannot find IP for machine"),
      };
      let uri = format!("http://{}:{}", ip.to_string(), machine.port);
      tracing::debug!("trying to connect to {}", uri);

      let connection = match Endpoint::from_shared(uri)?
        .http2_keep_alive_interval(Duration::from_secs(30))
        .keep_alive_timeout(Duration::from_secs(5))
        .keep_alive_while_idle(true)
        .connect()
        .await
      {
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
      tracing::debug!("made connection to {}", machine.hostname);
      Ok::<_, anyhow::Error>(
        QueryClient::new(connection)
          .max_decoding_message_size(crate::HUNDREDMB)
          .max_encoding_message_size(crate::HUNDREDMB),
      )
    }
  }))
  .await?;

  let start = Instant::now();
  request(query, &mut connections).await;
  tracing::debug!("query took {:?}", start.elapsed());
  Ok(())
}

async fn request(command: String, connections: &mut Vec<QueryClient<Channel>>) {
  let mut futures = connections
    .into_iter()
    .map(|server| {
      server.query(tonic::Request::new(QueryRequest {
        expression: command.clone(),
      }))
    })
    .collect::<FuturesUnordered<_>>();
  let mut summary = Vec::new();
  while let Some(resp) = futures.next().await {
    match resp {
      Ok(r) => {
        let result = r.into_inner();
        let line_count = result.result.iter().filter(|&&b| b == b'\n').count();
        summary.push((
          result.machine_number,
          line_count,
        ));
        let _ = println!("machine.{}.log: {}", result.machine_number, line_count);
        let _ = stdout().write_all(&result.result);
        let _ = stdout().flush();
      }
      Err(e) => {
        tracing::error!("request failed with error {} ", e.to_string());
      }
    };
  }
  summary.iter().for_each(|(machine_number, line_count)| {
    println!(
      "machine.{}.log: {}",
      machine_number, line_count
    );
  });
  println!(
    "Total: {}",
    summary
      .into_iter()
      .fold((0, 0), |acc, x| (0, acc.1 + x.1))
      .1
  );
  tracing::debug!("finished processing request");
}
