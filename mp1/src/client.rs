use query::query_client::QueryClient;
use query::QueryRequest;

pub mod query {
  tonic::include_proto!("dgrep");
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
  let mut client = QueryClient::connect("http://[::1]:50051").await?;

  let request = tonic::Request::new(QueryRequest { expression: "[ERROR]".to_string() });

  let response = client.query(request).await?;

  println!("RESPONSE={:?}", response);

  Ok(())
}