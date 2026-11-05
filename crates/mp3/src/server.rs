use crate::{
  db::Store,
  types::kv::{GetRequest, GetResponse, PutRequest, PutResponse, dkv_service_server::DkvService},
};

pub(crate) struct DkvServer {
  store: Store,
}

impl DkvServer {
  async fn new(file_name: &str) -> Self {
    return Self {
      store: Store::new(file_name).await,
    };
  }
}

#[tonic::async_trait]
impl DkvService for DkvServer {
  async fn get(
    &self,
    request: tonic::Request<GetRequest>,
  ) -> Result<tonic::Response<GetResponse>, tonic::Status> {
    let request = request.into_inner();
    tracing::info!("received get request key {}", request.key);
    let resp = if request.value {
      self
        .store
        .get(&request.key, true)
        .await
        .map_err(|e| tonic::Status::internal(e.to_string()))?
    } else {
      self
        .store
        .get(&request.key, false)
        .await
        .map_err(|e| tonic::Status::internal(e.to_string()))?
    };
    tracing::info!("responded get key {} with value {:#?}", request.key, resp);
    Ok(resp.into())
  }

  async fn put(
    &self,
    request: tonic::Request<PutRequest>,
  ) -> Result<tonic::Response<PutResponse>, tonic::Status> {
    let request = request.into_inner();
    tracing::info!("received put request key {}", request.key);
    let entry = request
      .entry
      .ok_or_else(|| tonic::Status::invalid_argument("failed to pass entry"))?;
    self
      .store
      .put(&request.key, &entry)
      .await
      .map_err(|e| tonic::Status::internal(e.to_string()))?;
    tracing::info!("responded get key {} with key {:#?}", request.key, entry);
    Ok(PutResponse { ack: true }.into())
  }
}
