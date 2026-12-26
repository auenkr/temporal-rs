//! Polls that can be canceled by a key.

use std::collections::HashMap;
use std::sync::Mutex;

use tokio_util::sync::CancellationToken;

use crate::lock;

#[derive(Default)]
struct State {
    /// By key and a number of the poll.
    polls: HashMap<String, HashMap<u64, CancellationToken>>,
    next: u64,
}

/// Several polls can have the same key: a worker has many polls, and a poll that this node forwards
/// to itself keeps its poller ID.
#[derive(Default)]
pub struct OutstandingPolls(Mutex<State>);

/// An outstanding poll, until it is dropped.
pub struct OutstandingPoll<'a> {
    polls: &'a OutstandingPolls,
    key: &'a str,
    id: u64,
}

impl OutstandingPolls {
    pub fn register<'a>(&'a self, key: &'a str, cancel: &CancellationToken) -> OutstandingPoll<'a> {
        self.track(key, cancel, false)
    }

    pub fn register_latest<'a>(
        &'a self,
        key: &'a str,
        cancel: &CancellationToken,
    ) -> OutstandingPoll<'a> {
        self.track(key, cancel, true)
    }

    fn track<'a>(
        &'a self,
        key: &'a str,
        cancel: &CancellationToken,
        replace: bool,
    ) -> OutstandingPoll<'a> {
        let mut state = lock(&self.0);
        let id = state.next;
        state.next += 1;
        let polls = state.polls.entry(key.to_owned()).or_default();
        if replace {
            polls.clear();
        }
        polls.insert(id, cancel.clone());
        OutstandingPoll {
            polls: self,
            key,
            id,
        }
    }

    /// Returns how many polls were canceled.
    pub fn cancel(&self, key: &str) -> usize {
        let polls = lock(&self.0).polls.remove(key).unwrap_or_default();
        for cancel in polls.values() {
            cancel.cancel();
        }
        polls.len()
    }

    #[cfg(test)]
    pub(crate) fn is_empty(&self) -> bool {
        lock(&self.0).polls.is_empty()
    }
}

impl Drop for OutstandingPoll<'_> {
    fn drop(&mut self) {
        let mut state = lock(&self.polls.0);
        if let Some(polls) = state.polls.get_mut(self.key) {
            polls.remove(&self.id);
            if polls.is_empty() {
                state.polls.remove(self.key);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_reused_poller_id_only_cancels_the_latest_poll() {
        let polls = OutstandingPolls::default();
        let workers = OutstandingPolls::default();
        let first = CancellationToken::new();
        let second = CancellationToken::new();
        let _first = polls.register_latest("poll", &first);
        let _worker = workers.register("worker", &first);
        let _second = polls.register_latest("poll", &second);
        assert_eq!(polls.cancel("poll"), 1);
        assert_eq!(polls.cancel("poll"), 0);
        assert!(second.is_cancelled());
        assert!(!first.is_cancelled());
        assert_eq!(workers.cancel("worker"), 1);
        assert!(first.is_cancelled());
    }

    #[test]
    fn polls_can_share_a_key() {
        let polls = OutstandingPolls::default();
        let tokens: [_; 4] = std::array::from_fn(|_| CancellationToken::new());
        let outer = polls.register("a", &tokens[0]);
        // A poll that ends does not take the others with it.
        drop(polls.register("a", &tokens[1]));
        let inner = polls.register("a", &tokens[2]);
        let other = polls.register("b", &tokens[3]);
        assert_eq!(polls.cancel("a"), 2);
        let canceled = tokens.each_ref().map(CancellationToken::is_cancelled);
        assert_eq!(canceled, [true, false, true, false]);
        assert_eq!(polls.cancel("a"), 0);
        drop((outer, inner, other));
        assert!(polls.is_empty());
    }
}
