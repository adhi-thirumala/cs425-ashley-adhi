use crate::query::query_server::{Query, QueryServer};
use crate::query::{QueryRequest, QueryResponse};
use anyhow::{Result, anyhow};
use bytes::Bytes;
use dshared::MAX_MESSAGE_SIZE;
use std::net::SocketAddr::V4;
use std::net::{Ipv4Addr, SocketAddrV4};
use std::sync::OnceLock;
use tokio::process::Command;
use tonic::{Request, Response, Status, transport::Server};

static FILENAME: OnceLock<String> = OnceLock::new();

#[derive(Debug)]
pub struct MyQuery {
  machine_number: u32,
}

#[tonic::async_trait]
impl Query for MyQuery {
  async fn query(&self, request: Request<QueryRequest>) -> Result<Response<QueryResponse>, Status> {
    let expression = request.into_inner().expression;

    let mut command = Command::new("grep");
    command
      .args(shlex::split(&expression).ok_or_else(|| Status::internal("invalid grep command"))?)
      .arg(FILENAME.get_or_init(|| format!("machine.{}.log", self.machine_number)));
    tracing::debug!("running grep command {:?}", command.as_std());
    let result = Bytes::from(
      command
        .output()
        .await
        .map_err(|e| {
          tonic::Status::internal(format!("failed to run grep. error: {}", e.to_string()))
        })?
        .stdout,
    );

    tracing::debug!("returning value {:#?}", result);

    Ok(Response::new(QueryResponse {
      result,
      machine_number: self.machine_number,
    }))
  }
}

pub async fn serve(port: u16, machine_number: u32) -> Result<()> {
  Server::builder()
    .add_service(
      QueryServer::new(MyQuery { machine_number })
        .max_decoding_message_size(MAX_MESSAGE_SIZE)
        .max_encoding_message_size(MAX_MESSAGE_SIZE),
    )
    .serve(V4(SocketAddrV4::new(Ipv4Addr::new(0, 0, 0, 0), port)))
    .await
    .map_err(|e| anyhow!(e.to_string()))
}
