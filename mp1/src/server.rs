use capnp::capability::Rc;
use tokio::net::{TcpListener, TcpStream};

use crate::query_capnp::query::{self, QueryParams, QueryResults};
// there's supposed to be capnproto somewhere in here

// https://github.com/capnproto/capnproto-rust/blob/master/capnp-rpc/examples/hello-world/server.rs
// :-)

struct QueryImpl;

impl query::Server for QueryImpl {
  async fn query(
    self: Rc<Self>,
    params: QueryParams,
    mut results: QueryResults,
  ) -> Result<(), capnp::Error> {
    Ok(())
  }
}

#[tokio::main]
async fn main() {}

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
