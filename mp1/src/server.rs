use anyhow::anyhow;
use moka::future::Cache;
use query::query_server::{Query, QueryServer};
use query::{QueryRequest, QueryResponse};
use std::net::SocketAddr::V4;
use std::net::{Ipv4Addr, SocketAddrV4};
use std::sync::{Arc, OnceLock};
use tokio::process::Command;
use tonic::transport::Error;
use tonic::{Request, Response, Status, transport::Server};
pub mod query {
  tonic::include_proto!("dgrep");
}

static FILENAME: OnceLock<String> = OnceLock::new();

#[derive(Debug)]
pub struct MyQuery {
  machine_number: u32,
  cache: Cache<String, Arc<String>>,
}

#[tonic::async_trait]
impl Query for MyQuery {
  async fn query(&self, request: Request<QueryRequest>) -> Result<Response<QueryResponse>, Status> {
    let expression = request.into_inner().expression;

    let result = self
      .cache
      .try_get_with(expression.clone(), async move {
        Ok(Arc::new(
          String::from_utf8(
            Command::new("grep")
              .arg(expression)
              .arg(FILENAME.get_or_init(|| format!("machine.{}.log", self.machine_number)))
              .output()
              .await
              .map_err(|e| anyhow!(format!("failed to run grep. error: {}", e.to_string())))?
              .stdout,
          )
          .map_err(|e| {
            anyhow!(format!(
              "failed to convert output to utf8 with error {}",
              e.to_string()
            ))
          })?,
        ))
      })
      .await
      .map_err(|e: std::sync::Arc<anyhow::Error>| Status::internal(e.to_string()))?;

    tracing::debug!("returning value {}", result);

    Ok(Response::new(QueryResponse {
      result: result.to_string(),
      machine_number: self.machine_number,
    }))
  }
}

pub async fn serve(port: u16, machine_number: u32) -> Result<(), Error> {
  let cache = Cache::new(150);
  Server::builder()
    .add_service(
      QueryServer::new(MyQuery {
        machine_number,
        cache: cache.clone(),
      })
      .max_decoding_message_size(crate::HUNDREDMB)
      .max_encoding_message_size(crate::HUNDREDMB),
    )
    .serve(V4(SocketAddrV4::new(Ipv4Addr::new(0, 0, 0, 0), port)))
    .await
}
