//! The workers that polled a queue recently. Port of `poller_history.go`.

use std::collections::{BTreeMap, HashMap};
use std::time::Duration;

use crate::clock::duration_nanos;

const MAX_POLLERS: usize = 1000;

/// Remembers, per poller identity, the last poll. Times are unix nanoseconds.
#[derive(Debug)]
pub struct PollerHistory<T> {
    ttl: i64,
    /// Identity to sequence number.
    pollers: HashMap<String, u64>,
    /// In the order of the last poll.
    entries: BTreeMap<u64, Entry<T>>,
    next: u64,
}

#[derive(Debug)]
struct Entry<T> {
    identity: String,
    time: i64,
    info: T,
}

impl<T> PollerHistory<T> {
    pub fn new(ttl: Duration) -> Self {
        Self {
            ttl: duration_nanos(ttl),
            pollers: HashMap::new(),
            entries: BTreeMap::new(),
            next: 0,
        }
    }

    pub fn update(&mut self, now: i64, identity: &str, info: T) {
        self.remove(identity);
        if self.entries.len() >= MAX_POLLERS
            && let Some((_, oldest)) = self.entries.pop_first()
        {
            self.pollers.remove(&oldest.identity);
        }
        self.pollers.insert(identity.to_owned(), self.next);
        let identity = identity.to_owned();
        let entry = Entry {
            identity,
            time: now,
            info,
        };
        self.entries.insert(self.next, entry);
        self.next += 1;
    }

    /// The number of pollers, with those that were not seen for too long until somebody asks for the
    /// others.
    pub fn count(&self) -> usize {
        self.entries.len()
    }

    pub fn remove(&mut self, identity: &str) {
        if let Some(sequence) = self.pollers.remove(identity) {
            self.entries.remove(&sequence);
        }
    }

    /// The pollers seen after `earliest`, latest first, with the time of their last poll.
    pub fn pollers(&mut self, now: i64, earliest: i64) -> impl Iterator<Item = (&str, i64, &T)> {
        while let Some(oldest) = self.entries.first_entry()
            && self.ttl > 0
            && now - oldest.get().time > self.ttl
        {
            self.pollers.remove(&oldest.remove().identity);
        }
        self.entries
            .values()
            .rev()
            .filter(move |e| e.time > earliest)
            .map(|e| (e.identity.as_str(), e.time, &e.info))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const TTL: Duration = Duration::from_nanos(100);

    fn identities<T>(history: &mut PollerHistory<T>, now: i64, earliest: i64) -> Vec<String> {
        let pollers = history.pollers(now, earliest);
        pollers
            .map(|(identity, _, _)| identity.to_owned())
            .collect()
    }

    #[test]
    fn removes_pollers() {
        let mut h = PollerHistory::new(TTL);
        h.update(1, "worker-1@host", ());
        h.update(2, "worker-2@host", ());
        assert_eq!(identities(&mut h, 2, 0), ["worker-2@host", "worker-1@host"]);
        h.remove("worker-1@host");
        h.remove("worker-1@host");
        assert_eq!(identities(&mut h, 2, 0), ["worker-2@host"]);
    }

    #[test]
    fn keeps_the_last_poll() {
        let mut h = PollerHistory::new(TTL);
        h.update(1, "a", 1);
        h.update(2, "b", 2);
        h.update(3, "a", 3);
        assert_eq!(
            h.pollers(3, 0).collect::<Vec<_>>(),
            [("a", 3, &3), ("b", 2, &2)]
        );
        assert_eq!(identities(&mut h, 3, 2), ["a"]);
    }

    #[test]
    fn expires_and_evicts() {
        let mut h = PollerHistory::new(TTL);
        h.update(1, "a", ());
        h.update(50, "b", ());
        assert_eq!(identities(&mut h, 101, 0), ["b", "a"]);
        assert_eq!(identities(&mut h, 102, 0), ["b"]);
        for i in 0..MAX_POLLERS {
            h.update(60, &format!("p{i}"), ());
        }
        let left = identities(&mut h, 60, 0);
        assert_eq!(left.len(), MAX_POLLERS);
        assert!(!left.contains(&"b".to_owned()));
        assert_eq!(h.pollers.len(), MAX_POLLERS);
    }
}
