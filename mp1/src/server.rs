use crate::CLI_OPTS;
use query::query_server::{Query, QueryServer};
use query::{QueryRequest, QueryResponse};
use std::net::SocketAddr;
use std::net::SocketAddr::V4;
use std::net::{Ipv4Addr, SocketAddrV4};
use std::sync::Arc;
use tokio::io::AsyncReadExt;
use tokio::process::Command;
use tonic::{Request, Response, Status, transport::Server};
pub mod query {
  tonic::include_proto!("dgrep");
}

#[derive(Debug, Default)]
pub struct MyQuery {
  directory: Arc<String>,
}

#[tonic::async_trait]
impl Query for MyQuery {
  async fn query(&self, request: Request<QueryRequest>) -> Result<Response<QueryResponse>, Status> {
    // probably parse out the request
    // there should probably be more parsing around dgrep and the args and expression
    let expression = request.into_inner().expression;

    // do something with the request
    let mut rg_child = Command::new("grep")
      .arg(expression)
      .arg(&*self.directory.clone())
      .spawn()?;

    let mut rg_out = match rg_child.stdout.take() {
      Some(handle) => handle,
      None => {
        // this should be a different status
        return Err(tonic::Status::cancelled("could not take stdout"));
      }
    };

    let read_stdout = tokio::spawn(async move {
      let mut buf = Vec::new();
      let _ = rg_out.read_to_end(&mut buf).await;
      buf
    });

    rg_child.wait().await?;
    let vec = match read_stdout.await {
      Ok(vec) => String::from_utf8(vec),
      Err(_) => return Err(tonic::Status::cancelled("could not await stdout")),
    };

    let s = match vec {
      Ok(string) => string,
      Err(_) => return Err(tonic::Status::cancelled("could not stringify stdout")),
    };
    let reply = QueryResponse {
      result: s,
      machine_number: CLI_OPTS.machine_number,
    };

    // return reply
    Ok(Response::new(reply))
  }
}

pub async fn serve() -> Result<(), Box<dyn std::error::Error>> {
  let addr: SocketAddr = V4(SocketAddrV4::new(Ipv4Addr::new(0, 0, 0, 0), CLI_OPTS.port));
  let query = MyQuery::default();

  Server::builder()
    .add_service(QueryServer::new(query))
    .serve(addr)
    .await?;

  Ok(())
}
