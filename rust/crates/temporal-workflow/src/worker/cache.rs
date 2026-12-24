//! Workflow runs that wait for their next workflow task.

use std::{
    collections::{BTreeMap, HashMap},
    fmt,
    sync::{Arc, Mutex},
};

use crate::{Run, env::lock};

/// A run belongs to the worker that made it, which has its own activities and task queue.
type Key = (u64, String);

#[derive(Default)]
struct Runs {
    /// Goes up with each run that is put in.
    clock: u64,
    workers: u64,
    by_id: HashMap<Key, (u64, Run)>,
    by_age: BTreeMap<u64, Key>,
}

impl Runs {
    fn remove(&mut self, key: &Key) -> Option<Run> {
        let (age, run) = self.by_id.remove(key)?;
        self.by_age.remove(&age);
        Some(run)
    }
}

/// Keeps workflow runs in memory, so that the next workflow task does not replay them. All workers
/// that get the same cache share its limit, like all workers of a process in the Go SDK.
pub struct WorkflowCache {
    limit: usize,
    runs: Mutex<Runs>,
}

impl fmt::Debug for WorkflowCache {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut f = f.debug_struct("WorkflowCache");
        f.field("limit", &self.limit).finish_non_exhaustive()
    }
}

impl WorkflowCache {
    /// With a limit of 0 each workflow task replays its workflow.
    pub fn new(limit: usize) -> Arc<Self> {
        Arc::new(Self {
            limit,
            runs: Mutex::default(),
        })
    }

    pub(super) fn is_enabled(&self) -> bool {
        self.limit > 0
    }
}

/// The part of the cache that belongs to one worker, which goes with it.
pub(super) struct CachedRuns {
    cache: Arc<WorkflowCache>,
    worker: u64,
}

impl CachedRuns {
    pub fn new(cache: Arc<WorkflowCache>) -> Self {
        let worker = {
            let mut runs = lock(&cache.runs);
            runs.workers += 1;
            runs.workers
        };
        Self { cache, worker }
    }

    pub fn take(&self, run_id: &str) -> Option<Run> {
        lock(&self.cache.runs).remove(&(self.worker, run_id.to_owned()))
    }

    /// Forgets the run that has waited longest if there are too many.
    pub fn put(&self, run_id: String, run: Run) {
        if !self.cache.is_enabled() {
            return;
        }
        let key = (self.worker, run_id);
        let mut runs = lock(&self.cache.runs);
        let replaced = runs.remove(&key);
        runs.clock += 1;
        let clock = runs.clock;
        runs.by_age.insert(clock, key.clone());
        runs.by_id.insert(key, (clock, run));
        let evicted = if runs.by_id.len() > self.cache.limit {
            let oldest = runs.by_age.first_key_value().map(|(_, key)| key.clone());
            oldest.and_then(|key| runs.remove(&key))
        } else {
            None
        };
        // Dropping a run ends its workflow code, which should not happen under the lock.
        drop(runs);
        drop((replaced, evicted));
    }
}

impl Drop for CachedRuns {
    fn drop(&mut self) {
        let mut runs = lock(&self.cache.runs);
        let keys: Vec<Key> = runs
            .by_id
            .keys()
            .filter(|(worker, _)| *worker == self.worker)
            .cloned()
            .collect();
        let left: Vec<_> = keys.iter().filter_map(|key| runs.remove(key)).collect();
        drop(runs);
        drop(left);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn run() -> Run {
        Run::new(Default::default(), Default::default())
    }

    #[test]
    fn the_oldest_run_goes_first() {
        let cache = CachedRuns::new(WorkflowCache::new(2));
        cache.put("a".to_owned(), run());
        cache.put("b".to_owned(), run());
        let a = cache.take("a").unwrap();
        cache.put("a".to_owned(), a);
        cache.put("c".to_owned(), run());
        assert!(cache.take("b").is_none());
        assert!(cache.take("a").is_some());
        assert!(cache.take("a").is_none());
        assert!(cache.take("c").is_some());

        let none = CachedRuns::new(WorkflowCache::new(0));
        none.put("a".to_owned(), run());
        assert!(none.take("a").is_none());
    }

    #[test]
    fn workers_share_the_limit_but_not_the_runs() {
        let cache = WorkflowCache::new(2);
        let first = CachedRuns::new(cache.clone());
        let second = CachedRuns::new(cache.clone());
        first.put("a".to_owned(), run());
        second.put("a".to_owned(), run());
        assert!(first.take("a").is_some());
        assert!(second.take("a").is_some());

        first.put("a".to_owned(), run());
        first.put("b".to_owned(), run());
        second.put("c".to_owned(), run());
        assert!(first.take("a").is_none());

        drop(first);
        let runs = lock(&cache.runs);
        assert_eq!((runs.by_id.len(), runs.by_age.len()), (1, 1));
        drop(runs);
        assert!(second.take("c").is_some());
    }
}
