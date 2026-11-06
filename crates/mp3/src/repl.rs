use std::sync::mpsc;

use arc_swap::ArcSwap;
use dgroup_member::MembershipListCommand;

use crate::{
  db::Store,
  types::{Config, Ring},
};

pub(crate) async fn repl(
  config: ArcSwap<Config>,
  ring: Ring,
  membership_sender: mpsc::Sender<MembershipListCommand>,
  store: Store,
) -> anyhow::Result<()> {
  // put key filename
  // get key filename
  // ls key
  // liststore
  // getfromreplica VM[n] key filename
  // list_mem_ids
  // multiput key vm1 ... vmn
  // consistency_mode strong, eventual-noRR, eventual-RR
  // ashley just make this into a clap struct somehow - maybe make with clanker
  Ok(())
}
