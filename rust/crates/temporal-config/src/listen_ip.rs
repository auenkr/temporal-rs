use std::io;
use std::net::IpAddr;

use nix::ifaddrs::getifaddrs;
use nix::net::if_::{InterfaceFlags, if_nametoindex};

/// The address to listen on when none is configured: the one most likely to be reachable from
/// other machines, preferring IPv4 and the first of equally good ones.
pub fn listen_ip() -> io::Result<IpAddr> {
    let mut addresses: Vec<_> = getifaddrs()?
        .filter_map(|interface| {
            let address = interface.address?;
            let ip = if let Some(v4) = address.as_sockaddr_in() {
                IpAddr::V4(v4.ip())
            } else {
                IpAddr::V6(address.as_sockaddr_in6()?.ip())
            };
            let index = if_nametoindex(interface.interface_name.as_str()).unwrap_or(u32::MAX);
            Some((index, score(interface.flags, ip), ip))
        })
        .collect();
    // Go lists addresses by interface.
    addresses.sort_by_key(|(index, ..)| *index);
    let mut best: Option<(u32, IpAddr)> = None;
    for (_, score, ip) in addresses {
        if best.is_none_or(|(best, _)| score > best) {
            best = Some((score, ip));
        }
    }
    best.map(|(_, ip)| ip)
        .ok_or_else(|| io::Error::other("no addresses to listen on"))
}

fn score(flags: InterfaceFlags, ip: IpAddr) -> u32 {
    let v4 = match ip {
        IpAddr::V4(_) => true,
        IpAddr::V6(v6) => v6.to_ipv4_mapped().is_some(),
    };
    let mut score = if v4 { 300 } else { 0 };
    if !flags.contains(InterfaceFlags::IFF_LOOPBACK) && !ip.to_canonical().is_loopback() {
        score += 100;
        if flags.contains(InterfaceFlags::IFF_UP) {
            score += 100;
        }
    }
    score
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn prefers_reachable_ipv4() {
        let up = InterfaceFlags::IFF_UP;
        let loopback = up | InterfaceFlags::IFF_LOOPBACK;
        let ip = |s: &str| s.parse().unwrap();
        assert_eq!(score(up, ip("10.0.0.1")), 500);
        assert_eq!(score(InterfaceFlags::empty(), ip("10.0.0.1")), 400);
        assert_eq!(score(loopback, ip("127.0.0.1")), 300);
        assert_eq!(score(up, ip("fe80::1")), 200);
        assert_eq!(score(loopback, ip("::1")), 0);
        assert!(listen_ip().is_ok());
    }
}
