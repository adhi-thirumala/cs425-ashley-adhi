use anyhow::bail;
use append_only_vec::AppendOnlyVec;
use hickory_resolver::{Resolver, net::runtime::TokioRuntimeProvider};
use query::QueryRequest;
use query::query_client::QueryClient;
use serde::Deserialize;
use std::sync::Arc;
use std::{
  error::Error,
  io::{Stdout, Write, stdout},
  path::PathBuf,
  time::Duration,
};
use tokio::{
  sync::Mutex,
  task::{JoinSet, spawn_blocking},
  time::Instant,
};
use toml::from_str;
use tonic::transport::Endpoint;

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

struct Summary {
  machine_number: u32,
  line_count: usize,
}

pub async fn client(config: PathBuf, query: String) -> Result<(), anyhow::Error> {
  tracing::debug!("running grep query {}", query);
  let machines: Config = from_str(&tokio::fs::read_to_string(&config).await?)?;
  let resolver = Resolver::builder_tokio()?.build()?;
  let stdout = Arc::new(Mutex::new(stdout()));
  let start = Arc::new(Instant::now());
  let times = Arc::new(AppendOnlyVec::<Duration>::new());
  // async make connections
  let mut handles = machines
    .machines
    .into_iter()
    .map(|machine| {
      let query = query.clone();
      let stdout = stdout.clone();
      let resolver = resolver.clone();
      let start = start.clone();
      let times = times.clone();
      async move { process(query, stdout, machine, resolver, start, times).await }
    })
    .collect::<JoinSet<_>>();

  //try join all doesn't exist so lets roll it ourselves ig.
  let mut summaries = Vec::new();
  while let Some(val) = handles.join_next().await {
    match val {
      Ok(Ok(summ)) => summaries.push(summ),
      Ok(Err(e)) => tracing::error!("{}", e.to_string()),
      Err(e) => tracing::error!("join error??: {}", e.to_string()),
    }
  }
  println!("Summary:");
  summaries.sort_unstable_by(|a, b| a.machine_number.cmp(&b.machine_number));
  summaries.iter().for_each(
    |Summary {
       machine_number,
       line_count,
     }| {
      //we dont care abt the println lock since we know that every task has finished by here
      println!("machine.{}.log: {}", machine_number, line_count);
    },
  );
  println!(
    "Total: {}\nElapsed time: {:?}",
    summaries.into_iter().fold(0, |acc, x| acc + x.line_count),
    times.iter().max(), //biggest time is the last one to happen
  );

  Ok(())
}

/// process the grep command. stdout lock necessary to prevent interleaving
async fn process(
  command: String,
  stdout: Arc<Mutex<Stdout>>,
  machine: Machine,
  resolver: Resolver<TokioRuntimeProvider>,
  start_time: Arc<Instant>,
  times: Arc<AppendOnlyVec<Duration>>,
) -> anyhow::Result<Summary> {
  let lookup_ip = match resolver.lookup_ip(&machine.hostname).await {
    Ok(li) => li,
    Err(e) => {
      bail!(
        "failed to resolve IP for hostname {} with error {}",
        machine.hostname,
        e.to_string()
      );
    }
  };

  let ip = match lookup_ip.iter().next() {
    Some(ip) => {
      tracing::debug!("{} resolved to {}", machine.hostname, ip.to_string());
      ip
    }
    None => {
      bail!("no dns records found for {}", machine.hostname);
    }
  };

  let uri = format!("http://{}:{}", ip.to_string(), machine.port);
  tracing::debug!("trying to connect to {}", uri);

  let mut connection = match Endpoint::from_shared(uri)?
    .http2_keep_alive_interval(Duration::from_secs(30))
    .keep_alive_timeout(Duration::from_secs(5))
    .keep_alive_while_idle(true)
    .connect()
    .await
  {
    Ok(conn) => QueryClient::new(conn)
      .max_decoding_message_size(crate::HUNDREDMB)
      .max_encoding_message_size(crate::HUNDREDMB),
    Err(e) => {
      let mut source = e.source();
      while let Some(src) = source {
        tracing::error!("caused by {}", src);
        source = src.source();
      }
      bail!(
        "failed to make connection to {} with error {}",
        machine.hostname,
        e.to_string()
      );
    }
  };
  tracing::debug!("made connection to {}", machine.hostname);

  let resp = match connection
    .query(tonic::Request::new(QueryRequest {
      expression: command.clone(),
    }))
    .await
  {
    Ok(val) => val.into_inner(),
    Err(e) => {
      bail!(
        "failed to make query to {} with error {}",
        machine.hostname,
        e.to_string()
      );
    }
  };

  //push all times of finishing since they all take the same start point as the beginning - the ones
  //who fail don't push so we can just take the max of the ones that make it here.
  times.push(start_time.elapsed());

  //cheap clone bc bytes::Bytes is reference counted internally
  let result = resp.result.clone();

  let line_count =
    match spawn_blocking(move || result.iter().filter(|&&b| b == b'\n').count()).await {
      Ok(lc) => lc,
      Err(e) => {
        bail!(
          "somehow spawn blocking task failed for {} with error {}",
          machine.hostname,
          e.to_string()
        );
      }
    };
  //critical section of writing to stdout to prevent interleaving
  {
    let mut lock = stdout.lock().await;
    writeln!(lock, "machine.{}.log: {}", resp.machine_number, line_count)?;
    lock.write_all(&resp.result)?;
    lock.flush()?;
  }

  Ok(Summary {
    machine_number: resp.machine_number,
    line_count,
  })
}
