use std::{process::Stdio, sync::Arc};

use anyhow::Result;
use capnp::capability::Rc;
use tokio::{
  io::AsyncReadExt,
  // net::{TcpListener, TcpStream},
  process::Command,
};

use crate::query_capnp::query::{self, QueryParams, QueryResults};
// there's supposed to be capnproto somewhere in here

// https://github.com/capnproto/capnproto-rust/blob/master/capnp-rpc/examples/hello-world/server.rs
// :-)

struct QueryServer {
  directory: Arc<String>,
}

impl query::Server for QueryServer {
  async fn query(
    self: Rc<Self>,
    params: QueryParams,
    mut results: QueryResults,
  ) -> Result<(), capnp::Error> {
    let expression = params.get()?.get_params()?.get_exp()?.to_string()?;
    let mut rg_child = Command::new("rg")
      .arg("--no-heading")
      .arg("--color=never")
      .arg("--with-filename")
      .arg("--no-ignore")
      .arg("--hidden")
      .arg(expression)
      .arg(&*self.directory.clone())
      .stdout(Stdio::piped())
      .spawn()?;

    let mut stdout = match rg_child.stdout.take() {
      Some(handle) => handle,
      None => {
        return Err(capnp::Error::failed(
          "failed to get stdout for rg process".to_string(),
        ));
      }
    };

    let read_stdout = tokio::spawn(async move {
      let mut buf = Vec::new();
      stdout.read_to_end(&mut buf).await;
      String::from_utf8(buf)
    });

    rg_child.wait().await?;

    let response = match read_stdout.await {
      Ok(o) => o?,
      Err(e) => {
        return Err(capnp::Error::failed(format!(
          "failed to join task with error: {}",
          e.to_string()
        )));
      }
    };

    results.get().init_result().set_response(response);

    Ok(())
  }
}

// pub async fn serve() -> Result<()> {}
