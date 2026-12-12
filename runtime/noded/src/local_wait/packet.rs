//! What the node sees of a relay flow: IPv4 and TCP headers, never payloads
//! (`local_wait.py` `RelayPacket`, `parse_packet`), backed by `ipnet` and `etherparse`.

use std::fmt;
use std::net::Ipv4Addr;

use etherparse::{IpNumber, Ipv4HeaderSlice, TcpHeaderSlice};

/// Strict IPv4 network (no host bits set, matching Python `ipaddress.IPv4Network(strict=True)`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Ipv4Net(ipnet::Ipv4Net);

/// `direct_network.NETWORK_CIDR`: every sandbox's guest and host address.
pub const NETWORK_CIDR: Ipv4Net = Ipv4Net(match ipnet::Ipv4Net::new(Ipv4Addr::new(100, 96, 0, 0), 16) {
    Ok(net) => net,
    Err(_) => unreachable!(),
});

impl Ipv4Net {
    pub fn new(address: Ipv4Addr, prefix: u8) -> Option<Ipv4Net> {
        let net = ipnet::Ipv4Net::new(address, prefix).ok()?;
        (net.addr() == net.network()).then_some(Ipv4Net(net))
    }

    /// `a.b.c.d/p`.
    pub fn parse(text: &str) -> Option<Ipv4Net> {
        let net: ipnet::Ipv4Net = text.parse().ok()?;
        (net.addr() == net.network()).then_some(Ipv4Net(net))
    }

    pub fn address(&self) -> Ipv4Addr {
        self.0.addr()
    }

    pub fn contains(&self, address: Ipv4Addr) -> bool {
        self.0.contains(&address)
    }
}

impl fmt::Display for Ipv4Net {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

/// One logged relay packet.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RelayPacket {
    pub guest: Ipv4Addr,
    /// Sandbox to relay.
    pub outbound: bool,
    pub payload: usize,
    /// The TCP flags byte.
    pub flags: u8,
}

impl RelayPacket {
    /// An answer's data, FIN or RST: a bare ACK need not thaw anyone.
    pub fn wakes(&self) -> bool {
        !self.outbound && (self.payload > 0 || self.flags & 0x05 != 0)
    }
}

/// A logged IPv4/TCP header as a `RelayPacket`, or `None`.
pub fn parse_packet(packet: &[u8], network: Ipv4Net) -> Option<RelayPacket> {
    let ip = Ipv4HeaderSlice::from_slice(packet).ok()?;
    if ip.protocol() != IpNumber::TCP {
        return None;
    }
    let ihl = ip.slice().len();
    let tcp = TcpHeaderSlice::from_slice(packet.get(ihl..)?).ok()?;
    let total = usize::from(ip.total_len());
    let payload = total.saturating_sub(ihl + usize::from(tcp.data_offset()) * 4);
    let flags = tcp.slice()[13];
    let source = ip.source_addr();
    let destination = ip.destination_addr();
    if network.contains(source) {
        Some(RelayPacket { guest: source, outbound: true, payload, flags })
    } else if network.contains(destination) {
        Some(RelayPacket { guest: destination, outbound: false, payload, flags })
    } else {
        None
    }
}
