use tonic::{transport::Server, Request, Response, Status};

use query::query_server::{Query, QueryServer};
use query::{QueryRequest, QueryResponse};

pub mod query {
  tonic::include_proto!("dgrep");
}

#[derive(Debug, Default)]
pub struct MyQuery {}

#[tonic::async_trait]
impl Query for MyQuery {
  async fn query(
    &self,
    request: Request<QueryRequest>,
  ) -> Result<Response<QueryResponse>, Status> {
    // probably parse out the request

    // do something with the request
    let reply = QueryResponse {
      result: "Hello".to_string(),
    };

    // return reply 
    Ok(Response::new(reply))
  }
  
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
  let addr = "[::1]:50051".parse()?;  // will change
  let query = MyQuery::default();

  Server::builder()
    .add_service(QueryServer::new(query))
    .serve(addr)
    .await?;

  Ok(())
}
