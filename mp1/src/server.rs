use std::sync::Arc;

use anyhow::Result;
use capnp::capability::Rc;
use tokio::{
  io::AsyncReadExt,
  net::{TcpListener, TcpStream},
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
      buf
    });

    Ok(())
  }
}

// #[tokio::main]
// async fn main() {
//     // i will hardcode the ip and port from which this machine is listening on
//     let listener = TcpListener::bind("127.0.0.1:6379").await.expect("creating localhost listener should work");

//     loop {
//         let (socket, _) = listener.accept().await.expect("accepting localhost listener should work");

//         tokio::spawn(async move {
//             process(socket).await;
//         });
//     }
// }

// async fn process(socket: TcpStream) {
//     // using this socket, read input from it

//     // parse the input
//         // if it is the grep command we expect, run it and return the result

//         // otherwise, panic!

//     // return the result to the client
// }
//
pub async fn serve() -> Result<()> {}
