use futures::{future::try_join_all, stream::FuturesUnordered};
use hickory_resolver::Resolver;
use query::QueryRequest;
use query::query_client::QueryClient;
use rustyline_async::{Readline, ReadlineEvent};
use std::{net::IpAddr, sync::Arc};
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
    None => panic!("cannot find IP for a machine"),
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
        // something to hold all the results
        let mut connections_clone = connections.clone();
        let handle = request(line, &mut connections_clone).await;

        // write all to output
      }
      Ok(ReadlineEvent::Eof) => {
        println!("Exiting...");
        break;
      }
      Ok(ReadlineEvent::Interrupted) => println!("^C"),
      Err(err) => println!("Received err: {}", err),
    };
  }

  rl.flush()?;
  Ok(())
}

async fn request(
  command: String,
  connections: &mut Vec<QueryClient<Channel>>,
) -> Result<(), anyhow::Error> {
  let req = Arc::new(tonic::Request::new(QueryRequest {
    expression: command,
  }));

  // get a futures of each server's connection
  let futures = connections.into_iter().map(|server| {
    let r = *(req.clone());
    server.query(r)
  }).collect::<FuturesUnordered<_>>();

  while let Some(result) = futures.iter_pin_ref().next().await? {

  }
  // let response = client.query(request).await?;

  // println!("RESPONSE={:?}", response);
  Ok(())
}
