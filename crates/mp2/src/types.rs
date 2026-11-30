use anyhow::{Context, Result, anyhow};
use append_only_vec::AppendOnlyVec;
use chrono::{DateTime, Utc};
use local_ip_address::local_ip;
use std::{
  fmt,
  net::{IpAddr, SocketAddr},
  time::SystemTime,
};

pub(crate) mod health {
  tonic::include_proto!("health.v1");
}

#[derive(PartialEq, Eq, Hash, Clone, Copy, Debug)]
pub struct Member {
  pub addr: SocketAddr,
  pub timestamp: SystemTime,
}

#[derive(Clone, Copy)]
pub struct Health {
  pub sus: Status,
  pub counter: u64,
}

#[derive(PartialEq, Eq, Hash, Clone, Copy)]
pub enum Status {
  Alive,
  Suspicious,
  Failed,
}

pub struct SusList {
  pub list: AppendOnlyVec<(Member, SystemTime)>,
}

impl Member {
  pub fn me(port: u16) -> Self {
    Self {
      addr: SocketAddr::new(
        local_ip().expect("don't have a non-loopback network interface"),
        port,
      ),
      timestamp: SystemTime::now(),
    }
  }
}

impl health::Node {
  /// The wire format splits the address into `addr` and `port`; rejoin them on decode.
  pub(crate) fn socket_addr(&self) -> Result<SocketAddr> {
    let ip = IpAddr::try_from(self.addr.clone().context("no address")?)?;
    let port = u16::try_from(self.port).map_err(|_| anyhow!("port {} out of range", self.port))?;
    Ok(SocketAddr::new(ip, port))
  }
}

impl From<health::Status> for Status {
  fn from(value: health::Status) -> Self {
    match value {
      health::Status::Unspecified => panic!("if we send this intentionally just nuke everything"),
      health::Status::Alive => Self::Alive,
      health::Status::Sus => Self::Suspicious,
      health::Status::Failed => Self::Failed,
    }
  }
}

impl From<Status> for health::Status {
  fn from(value: Status) -> Self {
    match value {
      Status::Alive => health::Status::Alive,
      Status::Suspicious => health::Status::Sus,
      Status::Failed => health::Status::Failed,
    }
  }
}

impl From<IpAddr> for health::node::Addr {
  fn from(value: IpAddr) -> Self {
    match value {
      IpAddr::V4(ipv4_addr) => health::node::Addr::V4(ipv4_addr.to_bits()),
      IpAddr::V6(ipv6_addr) => health::node::Addr::V6(ipv6_addr.octets().to_vec()),
    }
  }
}

impl TryFrom<health::node::Addr> for IpAddr {
  type Error = anyhow::Error;
  fn try_from(value: health::node::Addr) -> Result<Self, Self::Error> {
    match value {
      health::node::Addr::V4(num) => Ok(IpAddr::V4(num.into())),
      health::node::Addr::V6(items) => {
        let nums: [u8; 16] = items
          .try_into()
          .map_err(|_| anyhow!("malformed v6 array"))?;
        Ok(IpAddr::V6(nums.into()))
      }
    }
  }
}

impl fmt::Display for SusList {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    writeln!(f, "Suspicious Nodes:")?;
    self.list.iter().try_for_each(|value| {
      Ok(writeln!(
        f,
        "{} at {}",
        value.0.addr,
        Into::<DateTime<Utc>>::into(value.1).format("%Y-%m-%d %H:%M:%S")
      )?)
    })?;
    Ok(())
  }
}

impl From<Member> for SocketAddr {
  fn from(member: Member) -> Self {
    member.addr
  }
}

impl fmt::Display for Member {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(f, "{}", self.addr)
  }
}
