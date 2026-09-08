use futures::{StreamExt, future::try_join_all, stream::FuturesUnordered};
use hickory_resolver::Resolver;
use query::QueryRequest;
use query::query_client::QueryClient;
use rustyline_async::{Readline, ReadlineEvent, SharedWriter};
use std::{io::Write, net::IpAddr, sync::Arc};
use tonic::transport::Channel;

pub mod query {
  tonic::include_proto!("dgrep");
}

async fn client(hostnames: Vec<String>, port: u8) -> Result<(), anyhow::Error> {
  let resolver = Resolver::builder_tokio()?.build()?;

  // resolve IPs
  let ips: Vec<IpAddr> = try_join_all(
    hostnames
      .into_iter()
      .map(|hostname| resolver.lookup_ip(hostname)),
  )
  .await?
  .into_iter() // and just take the first IP
  .map(|records| match records.iter().next() {
    Some(ip) => ip,
    None => panic!("cannot find IP for machine"),
  })
  .collect();

  let connections: Vec<QueryClient<Channel>> = try_join_all(
    ips
      .into_iter()
      .map(|ip| QueryClient::connect(format!("{}:{}", ip.to_string(), port))),
  )
  .await?;

  let (mut rl, mut stdout) = Readline::new("> dgrep ".into())?;

  rl.should_print_line_on(true, true);

  loop {
    match rl.readline().await {
      Ok(ReadlineEvent::Line(line)) => {
        request(line, &mut connections.clone(), &mut rl, stdout.clone()).await;
      }
      Ok(ReadlineEvent::Eof) => {
        writeln!(stdout, "Exiting...");
        break;
      }
      Ok(ReadlineEvent::Interrupted) => writeln!(stdout, "^C")?,
      Err(err) => writeln!(stdout, "Received err: {}", err)?,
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
        writeln!(
          stdout,
          "Output from Machine #{} \n{}",
          result.machine_number, result.result
        );
        rl.flush();
      }
      Err(e) => {
        writeln!(stdout, "request failed with error {} ", e.to_string());
      }
    };
  }
}
