// background gossip process
// some bullshit

use anyhow::{Result, anyhow};
use std::net::{Ipv4Addr, SocketAddrV4, SocketAddr::V4};
use tonic::transport::Server;
use crate::types::{MyNode, health::membership_service_server::MembershipServiceServer};
use std::time::SystemTime;
use crate::types::NodeID;

// hello!!!!! how to handle global variables?  i.e., storing, accessing, and updating the membership list

// something something scalability
// in rust we trust

pub async fn detect_membership(port: u16) -> Result<()> {
  // let membership_list = vec![];

  // arg parsing

  // spawn background task to gossip (client)

  // spawn command line

  // run grpc server (spawn?)
  
  // tokio select so when one goes down they all go down

  let node_service = MyNode {};

  Server::builder()
      .add_service(MembershipServiceServer::new(node_service))
      .serve(V4(SocketAddrV4::new(Ipv4Addr::new(0, 0, 0, 0), port)))
      .await
    .map_err(|e| anyhow!(e.to_string()))
}

// parameters are just shoddy for now
pub fn gossip(membership_list: &Vec<NodeID>) {
  for entry in membership_list {
    // i mean send it

    // i think only send ip, port, heartbeat to stay in line with gossip

    // i think suspicion piggybacks to send ip, port, heartbeat, is/is not suspicious
  }
}

pub fn merge_lists(new_list: &Vec<NodeID>, current_list: Vec<NodeID>) {
  // bad way for now since i don't know a fancy rust way that i suspect exists
  // we got some real bullshit over here

  // hash map is tempting

  // for each matching entry in our current list and the list that has been gossiped to us
  // if the heartbeat is greater
  // update the heartbeat and the last_updated time

  // this doesn't handle new nodes being added to the membership list
  for mut current_entry in current_list {
    for new_entry in new_list {
      if new_entry.ip == current_entry.ip
        && new_entry.port == current_entry.port
        && new_entry.heartbeat > current_entry.heartbeat
      {
        current_entry.heartbeat = new_entry.heartbeat;
        current_entry.last_updated = SystemTime::now();
        // i think failure isn't communicated here, and a node self determines this

        // under suspicion, compare incarnation numbers to set failure/suspicion

        // if itself is suspected (and, inevitably, alive), refute with incremented incarnation number
      }
    }
  }
}
