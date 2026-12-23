//! Removes limiters from the cache that would be created again in the same state.
//!
//! The work is limited by credits. Each new limiter gives credits for some examinations, and now
//! and then there are enough for a look at all idle limiters.

use std::sync::{Arc, Mutex};

use temporal_common::go::Duration;
use temporal_dynamicconfig::Collection;
use temporal_dynamicconfig::keys::{CleanupOptions, matching_flow_control};
use tokio::task::JoinHandle;

use super::readiness::{KindState, Readiness};
use crate::lock;

/// The background task.
#[derive(Default)]
pub(super) struct Cleanup(Mutex<Option<JoinHandle<()>>>);

impl Cleanup {
    pub(super) fn start(&self, readiness: &Arc<Readiness>) {
        let readiness = readiness.clone();
        let task = tokio::spawn(async move {
            let mut state = State::default();
            let mut interval = readiness.cleanup_options().idle_interval;
            loop {
                tokio::time::sleep(interval.to_std()).await;
                interval = readiness.cleanup_pass(&mut state);
            }
        });
        *lock(&self.0) = Some(task);
    }

    pub(super) async fn stop(&self) {
        let task = lock(&self.0).take();
        if let Some(task) = task {
            task.abort();
            // Always "cancelled".
            let _ = task.await;
        }
    }
}

#[derive(Debug, Default)]
pub(super) struct State {
    pub(super) credits: usize,
    pub(super) next_shard: usize,
    /// Unix nanoseconds.
    pub(super) next_sweep: i64,
}

fn is_valid(options: &CleanupOptions) -> bool {
    options.batch_size > 0
        && options.scans_per_creation >= 0
        && options.busy_interval > Duration::ZERO
        && options.idle_interval >= options.busy_interval
        && options.sweep_interval >= options.idle_interval
}

impl Readiness {
    /// The configured options, or the defaults if those are invalid.
    pub(super) fn cleanup_options(&self) -> CleanupOptions {
        let options = self.config.cleanup.get();
        if is_valid(&options) {
            options
        } else {
            matching_flow_control::READINESS_CLEANUP_OPTIONS
                .get(&Collection::noop())
                .get()
        }
    }

    /// Looks at some idle limiters and returns when to continue.
    pub(super) fn cleanup_pass(&self, state: &mut State) -> Duration {
        let options = self.cleanup_options();
        let batch_size = options.batch_size as usize;
        let scans_per_creation = options.scans_per_creation as usize;
        let (mut created, mut idle) = (0, 0);
        for shard in &self.shards {
            let mut shard = lock(shard);
            created += std::mem::take(&mut shard.created);
            idle += shard.idle.len();
        }

        // Even after creating many limiters, there is no use in looking at one twice.
        let most = idle.max(batch_size);
        state.credits = state
            .credits
            .saturating_add(created.saturating_mul(scans_per_creation))
            .min(most);
        let now = self.now();
        if now >= state.next_sweep {
            state.credits = state.credits.max(idle);
            state.next_sweep = now.saturating_add(options.sweep_interval.as_nanos());
        }

        let retention = self.config.concurrency_retention.get();
        let is_droppable = |kind: &KindState| match kind {
            KindState::Concurrency(limiter) => limiter.is_droppable(now, retention),
            KindState::Local(limiter) => limiter.is_droppable(now),
        };
        let budget = state.credits.min(batch_size);
        let mut scanned = 0;
        for _ in 0..self.shards.len() {
            if scanned >= budget {
                break;
            }
            let shard = &self.shards[state.next_shard];
            state.next_shard = (state.next_shard + 1) % self.shards.len();
            scanned += lock(shard).cleanup(budget - scanned, is_droppable);
        }
        state.credits -= scanned;
        if state.credits > 0 && scanned > 0 {
            options.busy_interval
        } else {
            options.idle_interval
        }
    }
}
