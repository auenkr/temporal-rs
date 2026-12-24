//! The consistent hash ring of ringpop-go.

use std::collections::HashSet;

use temporal_common::farm::fingerprint32;

/// An immutable ring of servers, each owning a number of points.
#[derive(Clone, Debug, Default)]
pub struct HashRing {
    /// Sorted and without duplicates.
    servers: Vec<Server>,
    /// Sorted by hash, then server, then replica.
    points: Vec<Point>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Server {
    pub address: String,
    /// What the server's points are derived from, usually its address.
    pub identity: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct Point {
    hash: u32,
    server: u32,
    replica: u32,
}

impl HashRing {
    pub fn new(addresses: impl IntoIterator<Item = String>, replica_points: u32) -> Self {
        let servers = addresses.into_iter().map(|address| Server {
            identity: address.clone(),
            address,
        });
        Self::with_identities(servers, replica_points)
    }

    pub fn with_identities(servers: impl IntoIterator<Item = Server>, replica_points: u32) -> Self {
        let mut servers: Vec<_> = servers.into_iter().collect();
        servers.sort_by(|a, b| a.address.cmp(&b.address));
        servers.dedup_by(|a, b| a.address == b.address);
        let mut points = Vec::with_capacity(servers.len() * replica_points as usize);
        for (index, server) in (0..).zip(&servers) {
            // Without a separator `h:1` + `11` and `h:11` + `1` collide. The order of addresses decides.
            let separator = if server.identity == server.address {
                ""
            } else {
                "#"
            };
            points.extend((0..replica_points).map(|replica| Point {
                hash: fingerprint32(format!("{}{separator}{replica}", server.identity).as_bytes()),
                server: index,
                replica,
            }));
        }
        points.sort_unstable();
        Self { servers, points }
    }

    pub fn servers(&self) -> &[Server] {
        &self.servers
    }

    /// Returns the owner of a key.
    pub fn lookup(&self, key: &str) -> Option<&str> {
        self.lookup_n(key, 1, |_| true).first().copied()
    }

    /// Returns up to `n` different servers, starting with the owner and continuing around the ring. Servers
    /// for which `include` is false are passed over, as if they were not in the ring. It is called for every
    /// point that is visited before the lookup ends.
    pub fn lookup_n(
        &self,
        key: &str,
        n: usize,
        mut include: impl FnMut(&str) -> bool,
    ) -> Vec<&str> {
        let mut found = Vec::new();
        if n == 0 {
            return found;
        }
        let hash = fingerprint32(key.as_bytes());
        let start = self.points.partition_point(|point| point.hash < hash);
        let (before, after) = self.points.split_at(start);
        let mut seen = HashSet::new();
        for point in after.iter().chain(before) {
            let address = self.servers[point.server as usize].address.as_str();
            if include(address) && seen.insert(point.server) {
                found.push(address);
                if found.len() == n {
                    break;
                }
            }
        }
        found
    }

    /// Checksum over the servers' identities.
    pub fn checksum(&self) -> u32 {
        let mut identities: Vec<_> = self.servers.iter().map(|s| s.identity.as_str()).collect();
        identities.sort_unstable();
        identities.dedup();
        fingerprint32(identities.join(";").as_bytes())
    }

    /// Checksum over the position of every point.
    pub fn replica_checksum(&self) -> u32 {
        let mut text = String::new();
        for point in &self.points {
            let server = &self.servers[point.server as usize];
            text += &format!("{}-{};", point.hash, server.address);
        }
        fingerprint32(text.as_bytes())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ring(addresses: &[&str]) -> HashRing {
        HashRing::new(addresses.iter().map(|a| (*a).to_owned()), 100)
    }

    #[test]
    fn empty_ring_owns_nothing() {
        assert_eq!(ring(&[]).lookup("key"), None);
    }

    #[test]
    fn lookup_n_extends_lookup_and_stops_at_the_number_of_servers() {
        let ring = ring(&["b:1", "a:1", "c:1", "a:1"]);
        assert_eq!(ring.servers().len(), 3);
        for key in 0..1000 {
            let key = key.to_string();
            let all = ring.lookup_n(&key, 9, |_| true);
            assert_eq!(all.len(), 3);
            assert_eq!(ring.lookup(&key), Some(all[0]));
            assert_eq!(ring.lookup_n(&key, 2, |_| true), all[..2]);
        }
    }

    #[test]
    fn filtering_equals_a_ring_without_the_server() {
        let (all, some) = (ring(&["a:1", "b:1", "c:1"]), ring(&["a:1", "c:1"]));
        for key in 0..1000 {
            let key = key.to_string();
            assert_eq!(
                all.lookup_n(&key, 3, |address| address != "b:1"),
                some.lookup_n(&key, 3, |_| true)
            );
        }
    }
}
