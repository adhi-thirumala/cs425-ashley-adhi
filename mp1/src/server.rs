use query::query_server::{Query, QueryServer};
use query::{QueryRequest, QueryResponse};
use std::net::SocketAddr::V4;
use std::net::{Ipv4Addr, SocketAddrV4};
use std::process::Stdio;
use std::sync::OnceLock;
use tokio::process::Command;
use tonic::transport::Error;
use tonic::{Request, Response, Status, transport::Server};
use tracing::info_span;
pub mod query {
  tonic::include_proto!("dgrep");
}

static FILENAME: OnceLock<String> = OnceLock::new();

#[derive(Debug, Default)]
pub struct MyQuery {
  machine_number: u32,
}

#[tonic::async_trait]
impl Query for MyQuery {
  async fn query(&self, request: Request<QueryRequest>) -> Result<Response<QueryResponse>, Status> {
    let expression = request.into_inner().expression;
    let rg_child = Command::new("grep")
      .arg(expression)
      .arg(FILENAME.get_or_init(|| format!("machine.{}.log", self.machine_number)))
      .stdout(Stdio::piped())
      .spawn()?;

    let result = String::from_utf8(rg_child.wait_with_output().await?.stdout)
      .map_err(|_| tonic::Status::internal("utf8 parsing failed"))?;

    tracing::info!("returning value {}", result);

    Ok(Response::new(QueryResponse {
      result,
      machine_number: self.machine_number,
    }))
  }
}

pub async fn serve(port: u16, machine_number: u32) -> Result<(), Error> {
  Server::builder()
    .trace_fn(|request| {
      info_span!(
         "grpc_request",
        method = %request.uri().path(),
      )
    })
    .add_service(QueryServer::new(MyQuery { machine_number }))
    .serve(V4(SocketAddrV4::new(Ipv4Addr::new(0, 0, 0, 0), port)))
    .await
}
