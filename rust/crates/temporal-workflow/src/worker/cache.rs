//! Workflow runs that wait for their next workflow task.

use std::{collections::HashMap, sync::Mutex};

use crate::{Run, env::lock};

#[derive(Default)]
struct Runs {
    /// Goes up with each run that is put in.
    clock: u64,
    by_id: HashMap<String, (u64, Run)>,
}

pub(super) struct Cache {
    limit: usize,
    runs: Mutex<Runs>,
}

impl Cache {
    pub fn new(limit: usize) -> Self {
        Self {
            limit,
            runs: Mutex::default(),
        }
    }

    pub fn take(&self, run_id: &str) -> Option<Run> {
        lock(&self.runs).by_id.remove(run_id).map(|(_, run)| run)
    }

    /// Forgets the run that has waited longest if there are too many.
    pub fn put(&self, run_id: String, run: Run) {
        if self.limit == 0 {
            return;
        }
        let mut runs = lock(&self.runs);
        runs.clock += 1;
        let clock = runs.clock;
        let replaced = runs.by_id.insert(run_id, (clock, run));
        let evicted = if runs.by_id.len() > self.limit {
            let oldest = runs.by_id.iter().min_by_key(|(_, (clock, _))| *clock);
            let oldest = oldest.map(|(id, _)| id.clone());
            oldest.and_then(|id| runs.by_id.remove(&id))
        } else {
            None
        };
        // Dropping a run ends its workflow code, which should not happen under the lock.
        drop(runs);
        drop((replaced, evicted));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_oldest_run_goes_first() {
        let cache = Cache::new(2);
        let run = || Run::new(Default::default(), Default::default());
        cache.put("a".to_owned(), run());
        cache.put("b".to_owned(), run());
        let a = cache.take("a").unwrap();
        cache.put("a".to_owned(), a);
        cache.put("c".to_owned(), run());
        assert!(cache.take("b").is_none());
        assert!(cache.take("a").is_some());
        assert!(cache.take("a").is_none());
        assert!(cache.take("c").is_some());

        let none = Cache::new(0);
        none.put("a".to_owned(), run());
        assert!(none.take("a").is_none());
    }
}
