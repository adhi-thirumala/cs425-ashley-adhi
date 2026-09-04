use tokio::{
    fs::File,
    io::{self, BufReader, AsyncBufReadExt},
    net::TcpStream
};

#[derive(Debug)]
enum Command {
    GET {
        machine: u8,
        expression: String,
    },
    POST {
        result: String, // likely bad
    },
}

#[tokio::main]
async fn main() -> io::Result<()> {
    // connect to all the servers we would like to query
    let file = File::open("ips.config").await?;
    let reader = BufReader::new(file);
    let mut lines = reader.lines();

    // get sockets, all of them
    let sockets: [TcpStream; 10];
    let mut index = 0; // bad
    while let Some(line) = lines.next_line().await? {
        sockets[index] = TcpStream::connect(line).await?;
        index += 1;
    }

    // grep - capnproto?

    // concatenate

    // done
    Ok(())
}