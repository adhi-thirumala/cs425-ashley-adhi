use arc_swap::ArcSwap;
use dgroup_member::MembershipListCommand;
use tokio::sync::{mpsc::Sender, oneshot};

use crate::{
  db::Store,
  query::put,
  types::{
    Config, Consistency, Ring,
    kv::{
      GetRequest, GetResponse, Mode, ModeRequest, ModeResponse, MultiPutRequest, MultiPutResponse,
      PutRequest, PutResponse, dkv_service_server::DkvService,
    },
  },
};

pub(crate) struct DkvServer {
  pub(crate) store: Store,
  pub(crate) config: ArcSwap<Config>,
  pub(crate) ring: Ring,
  pub(crate) membership_list: Sender<MembershipListCommand>,
}

impl DkvServer {
  async fn new(
    file_name: &str,
    config: ArcSwap<Config>,
    ring: Ring,
    membership_list: Sender<MembershipListCommand>,
  ) -> Self {
    return Self {
      store: Store::new(file_name).await,
      config,
      ring,
      membership_list,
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
    let resp = self
      .store
      .get(&request.key, request.value)
      .await
      .map_err(|e| tonic::Status::internal(e.to_string()))?;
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
  async fn multi_put(
    &self,
    request: tonic::Request<MultiPutRequest>,
  ) -> Result<tonic::Response<MultiPutResponse>, tonic::Status> {
    let (sender, receiver) = oneshot::channel();
    self
      .membership_list
      .send(MembershipListCommand::AliveListMembers { sender })
      .await
      .map_err(|e| {
        tonic::Status::internal(format!("failed to get membership list with error {}", e))
      })?;
    let request = request.into_inner();
    put(
      request.key,
      rand::random_iter::<u8>().take(1024).collect(),
      &self.config.load_full(),
      &receiver.await.map_err(|e| {
        tonic::Status::internal(format!("failed to get membership list with error {}", e))
      })?,
      &self.ring,
    )
    .await
    .map_err(|e| tonic::Status::internal(e.to_string()))?;
    Ok(MultiPutResponse { ack: true }.into())
  }

  async fn mode(
    &self,
    request: tonic::Request<ModeRequest>,
  ) -> Result<tonic::Response<ModeResponse>, tonic::Status> {
    let mut config = (**self.config.load()).clone();
    config.consistency = match request.into_inner().mode() {
      Mode::Unspecified => panic!("if we are stupid enough to do this crash everything"),
      Mode::Strong => Consistency::Strong.into(),
      Mode::Eventual => Consistency::Eventual { read_repair: false },
      Mode::EventualRr => Consistency::Eventual { read_repair: true },
    };
    self.config.store(config.into());
    self
      .store
      .clear()
      .await
      .map_err(|e| tonic::Status::internal(e.to_string()))?;
    Ok(ModeResponse { ack: true }.into())
  }
}
