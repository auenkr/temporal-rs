//! Compares with what the Go implementation computed. `interop/vectors.go.txt` generates the vectors.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde_json::Value;
use temporal_common::farm::{fingerprint32, fingerprint64};

use crate::{
    HostInfo,
    gradual::{Nanos, SECOND, filter_by_time},
    hashring::{HashRing, Server},
    host_info::labels_checksum,
    monitor::next_aligned,
    resolver::{View, unix_nanos},
    swim::{Labels, Member, Status, membership_checksum},
};

/// Runs a check on every vector of a kind and makes sure that there are as many as expected.
fn each(kind: &str, count: usize, mut check: impl FnMut(&Value)) {
    let lines = include_str!("../testdata/vectors.jsonl").lines();
    let vectors = lines.map(|line| serde_json::from_str::<Value>(line).unwrap());
    let checked = vectors.filter(|v| v["kind"] == kind).map(|v| check(&v));
    assert_eq!(checked.count(), count);
}

fn text(value: &Value) -> &str {
    value.as_str().unwrap()
}

fn uint(value: &Value) -> u64 {
    value.as_u64().unwrap()
}

fn nanos(value: &Value) -> Nanos {
    value.as_i64().unwrap().into()
}

fn list(value: &Value) -> &Vec<Value> {
    value.as_array().unwrap()
}

fn texts(value: &Value) -> Vec<&str> {
    list(value).iter().map(text).collect()
}

fn labels(value: &Value) -> Labels {
    let labels = value.as_object().into_iter().flatten();
    labels.map(|(k, v)| (k.clone(), text(v).into())).collect()
}

fn time(nanos: Nanos) -> SystemTime {
    UNIX_EPOCH + Duration::from_nanos(nanos.try_into().unwrap())
}

#[test]
fn hashes() {
    each("hash", 532, |v| {
        let input = text(&v["input"]);
        assert_eq!(
            u64::from(fingerprint32(input.as_bytes())),
            uint(&v["fp32"]),
            "{input}"
        );
        assert_eq!(
            fingerprint64(input.as_bytes()).to_string(),
            v["fp64"],
            "{input}"
        );
    });
}

#[test]
fn rings() {
    let mut keys = Vec::new();
    each("keys", 1, |v| {
        keys = texts(&v["keys"]).into_iter().map(str::to_owned).collect();
    });
    assert_eq!(keys.len(), 2024);
    each("ring", 11, |v| {
        let servers = list(&v["servers"]);
        let points = uint(&v["replicaPoints"]);
        let ring = HashRing::with_identities(
            servers.iter().map(|server| Server {
                address: text(&server["address"]).into(),
                identity: text(&server["identity"]).into(),
            }),
            points.try_into().unwrap(),
        );
        // Go reports 0 for a ring that never had a server.
        if !servers.is_empty() {
            assert_eq!(u64::from(ring.checksum()), uint(&v["checksum"]));
            let checksum = u64::from(ring.replica_checksum());
            assert_eq!(checksum, uint(&v["replicaChecksum"]));
        }
        let owners = list(&v["owners"]);
        assert_eq!(owners.len(), keys.len());
        for (key, owners) in keys.iter().zip(owners) {
            let owners = list(owners).iter();
            let expected: Vec<_> = owners
                .map(|i| text(&servers[uint(i) as usize]["address"]))
                .collect();
            assert_eq!(ring.lookup_n(key, 3, |_| true), expected, "{key}");
            assert_eq!(ring.lookup(key), expected.first().copied(), "{key}");
        }
    });
}

#[test]
fn membership_checksums() {
    each("membership", 40, |v| {
        let members = list(&v["members"]).iter().map(|m| Member {
            address: text(&m["address"]).into(),
            status: Status::from(text(&m["status"]).to_owned()),
            incarnation: m["incarnationNumber"].as_i64().unwrap(),
            labels: labels(&m["labels"]),
        });
        let members: Vec<_> = members.collect();
        let checksum = membership_checksum(members.iter());
        assert_eq!(u64::from(checksum), uint(&v["checksum"]));
    });
}

#[test]
fn label_checksums() {
    each("labels", 10, |v| {
        let checksum = labels_checksum(&labels(&v["labels"]));
        assert_eq!(checksum.to_string(), v["checksum"]);
    });
}

#[test]
fn schedules() {
    let mut changes = 0;
    each("schedule", 60, |v| {
        let hosts = list(&v["hosts"]).iter();
        let hosts = hosts.map(|h| HostInfo::new(text(&h["address"]), labels(&h["labels"])));
        let (kept, next) = filter_by_time(hosts.collect(), nanos(&v["now"]));
        let mut addresses: Vec<_> = kept.iter().map(|(host, _)| host.address()).collect();
        addresses.sort_unstable();
        assert_eq!(addresses, texts(&v["kept"]), "{v}");
        assert_eq!(next.unwrap_or(0), nanos(&v["next"]) * SECOND, "{v}");

        let view = View::new(kept, 100, &View::default());
        for lookup in list(&v["lookups"]) {
            let (key, n) = (text(&lookup["key"]), uint(&lookup["n"]) as usize);
            let at = nanos(&lookup["at"]);
            let owners = view.lookup_n(key, n, at);
            let owners: Vec<_> = owners.iter().map(HostInfo::address).collect();
            assert_eq!(owners, texts(&lookup["owners"]), "{lookup}");
            let change = view.next_lookup_change(key, n, at);
            assert_eq!(change.unwrap_or(0), nanos(&lookup["change"]), "{lookup}");
            changes += usize::from(change.is_some());
        }
    });
    assert!(changes > 500, "{changes}");
}

#[test]
fn alignments() {
    each("align", 50, |v| {
        let align = Duration::from_nanos(uint(&v["align"]));
        let next = next_aligned(time(nanos(&v["now"])), align);
        assert_eq!(unix_nanos(next), nanos(&v["next"]));
    });
}
