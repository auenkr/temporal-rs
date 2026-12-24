//! Loads the tasks of a subqueue in the order of their fair levels. Port of `fair_task_reader.go`.
//!
//! New tasks can go before ones that were read already. So the reader keeps the lowest tasks in
//! memory, and takes others out of the matcher when lower ones are written.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};

use temporal_common::backoff::{Exponential, Retrier, Throttled};
use temporal_common::go::Duration;
use temporal_common::metrics::defs;
use temporal_proto::temporal::server::api::persistence::v1::AllocatedTaskInfo;
use tokio::sync::Semaphore;

use super::core::Core;
use super::feeder::{CONCURRENT_RETRIES, Feeder, Loaded, add_all, create_time};
use super::store::{Result, StoreError};
use crate::backlog_age::BacklogAgeTracker;
use crate::clock::unix_nanos;
use crate::fair_level::FairLevel;
use crate::lock;
use crate::task::DropReason;
use crate::validator::is_expired;

const READ_RETRY: Exponential = Exponential::new(Duration::from_millis(50))
    .maximum(Duration::from_secs(10))
    .expiration(Duration::ZERO);
const THROTTLED_READ_RETRY: Exponential = Exponential::new(Duration::from_secs(2))
    .maximum(Duration::from_secs(30))
    .expiration(Duration::ZERO);

/// How many completed tasks to remember after they were dropped from memory.
const MAX_EVICTED_ACKS: usize = 256;

type Tasks = Vec<Arc<AllocatedTaskInfo>>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum MergeMode {
    /// The tasks are what follows the read level, and there may be more.
    ReadMiddle,
    /// The tasks are all that follow the read level.
    ReadToEnd,
    /// The tasks were just written.
    Write,
}

pub(super) struct FairReader {
    core: Arc<Core>,
    subqueue: usize,
    retries: Arc<Semaphore>,
    state: Mutex<State>,
}

struct State {
    is_reading: bool,
    is_backing_off: bool,
    retrier: Retrier<Exponential>,
    throttled_retrier: Retrier<Exponential>,
    age: BacklogAgeTracker,
    /// The tasks above the ack level that are in memory, `None` if they are completed.
    outstanding: BTreeMap<FairLevel, Option<Loaded>>,
    /// How many of them are not completed.
    loaded: i64,
    /// The highest level in `outstanding`. If that is empty, where to go on reading.
    read_level: FairLevel,
    /// All tasks up to this level are completed.
    ack_level: FairLevel,
    /// Whether `outstanding` has the whole backlog.
    at_end: bool,
    /// Completed tasks that the backlog count does not have any more, because it was reset. The
    /// next ones that the ack level passes are not subtracted again.
    excluded_acks: i64,
    /// Completed tasks that were dropped from memory before the ack level got there, so that they
    /// are not dispatched again when they are read again.
    evicted_acks: BTreeSet<FairLevel>,
    /// Tasks that were written during a read. They are merged after it.
    written: Tasks,
    /// Tasks are being written, whose levels depend on the ack level. If it moved, they could be
    /// deleted at once.
    is_pinned: bool,
    is_deleting: bool,
    /// About how many tasks can be deleted.
    deletable: i64,
    last_deletion: i64,
}

impl State {
    fn is_ack_level_pinned(&self) -> bool {
        self.is_pinned || !self.written.is_empty()
    }

    /// The size of the backlog, if it is known. The caller has to store it.
    fn known_count(&mut self) -> Option<i64> {
        // The count includes tasks that are being written, which are not known here.
        if !self.at_end || self.is_ack_level_pinned() {
            return None;
        }
        let in_memory = self.outstanding.len() as i64 - self.loaded;
        self.excluded_acks = in_memory + self.evicted_acks.len() as i64;
        Some(self.loaded)
    }
}

impl FairReader {
    pub fn new(core: Arc<Core>, subqueue: usize, ack_level: FairLevel) -> Arc<Self> {
        let state = State {
            is_reading: false,
            is_backing_off: false,
            retrier: Retrier::new(READ_RETRY, core.time.clone()),
            throttled_retrier: Retrier::new(THROTTLED_READ_RETRY, core.time.clone()),
            age: BacklogAgeTracker::default(),
            outstanding: BTreeMap::new(),
            loaded: 0,
            read_level: ack_level,
            ack_level,
            at_end: false,
            excluded_acks: 0,
            evicted_acks: BTreeSet::new(),
            written: Vec::new(),
            is_pinned: false,
            is_deleting: false,
            deletable: 0,
            last_deletion: unix_nanos(&*core.time),
        };
        Arc::new(Self {
            core,
            subqueue,
            retries: Arc::new(Semaphore::new(CONCURRENT_RETRIES)),
            state: Mutex::new(state),
        })
    }

    pub fn start(self: &Arc<Self>) {
        self.maybe_read(&mut lock(&self.state));
    }

    fn batch_size(&self) -> i64 {
        self.core.config.get_tasks_batch_size().max(1)
    }

    /// Starts to read if there is a reason to. A read that is in progress checks that itself before
    /// it ends.
    fn maybe_read(self: &Arc<Self>, state: &mut State) {
        if state.is_reading
            || state.is_backing_off
            || !self.should_read(state)
            || self.core.stop.is_cancelled()
        {
            return;
        }
        state.is_reading = true;
        let this = self.clone();
        self.core.spawn(async move { this.read_tasks().await });
    }

    fn should_read(&self, state: &State) -> bool {
        // Without room for another task a read would change nothing.
        let reload_at = self.core.config.get_tasks_reload_at();
        !state.at_end && state.loaded <= reload_at.min(self.batch_size() - 1)
    }

    async fn read_tasks(self: Arc<Self>) {
        let mut has_failed = false;
        let new = loop {
            let (read_level, size) = {
                let mut state = lock(&self.state);
                if has_failed || !self.should_read(&state) {
                    break self.end_read(&mut state);
                }
                (state.read_level, self.batch_size() - state.loaded)
            };
            has_failed = self.read_batch(read_level, size).await.is_err();
        };
        add_all(&self, new).await;
    }

    /// Merges what was written in the meantime.
    fn end_read(self: &Arc<Self>, state: &mut State) -> Vec<Loaded> {
        state.is_reading = false;
        let mut new = Vec::new();
        if !state.written.is_empty() {
            let written = std::mem::take(&mut state.written);
            new = self.merge_locked(state, written, MergeMode::Write);
        }
        // The time to back off may have passed before the read ended.
        self.maybe_read(state);
        new
    }

    async fn read_batch(self: &Arc<Self>, read_level: FairLevel, size: i64) -> Result<()> {
        let from = read_level.max(FairLevel::new(1, 0)).next();
        let reading = self.core.db.get_fair_tasks(self.subqueue, from, size);
        let tasks = match self.core.until_stopped(reading).await {
            Ok(tasks) => tasks,
            Err(error) => {
                if !self.core.signal_if_fatal(&error) && !error.is_canceled() {
                    self.read_later(&error);
                }
                return Err(error);
            }
        };
        {
            let mut state = lock(&self.state);
            state.retrier.reset();
            state.throttled_retrier.reset();
        }
        let mode = if (tasks.len() as i64) < size {
            MergeMode::ReadToEnd
        } else {
            MergeMode::ReadMiddle
        };
        self.merge(tasks.into_iter().map(Arc::new).collect(), mode)
            .await;
        Ok(())
    }

    fn read_later(self: &Arc<Self>, error: &StoreError) {
        let mut state = lock(&self.state);
        let retrier = if error.is_throttled() {
            &mut state.throttled_retrier
        } else {
            &mut state.retrier
        };
        let delay = retrier.next_delay(error).unwrap_or(Duration::SECOND);
        if std::mem::replace(&mut state.is_backing_off, true) {
            return;
        }
        let this = self.clone();
        self.core.spawn(async move {
            let sleep = this.core.time.sleep(delay);
            this.core.stop.run_until_cancelled(sleep).await;
            let mut state = lock(&this.state);
            state.is_backing_off = false;
            this.maybe_read(&mut state);
        });
    }

    /// Takes tasks that were read or written.
    pub async fn merge(self: &Arc<Self>, tasks: Tasks, mode: MergeMode) {
        let new = {
            let mut state = lock(&self.state);
            if mode == MergeMode::Write && state.is_reading {
                state.written.extend(tasks);
                return;
            }
            let new = self.merge_locked(&mut state, tasks, mode);
            let is_stuck = mode == MergeMode::Write
                && !state.at_end
                && state.loaded == 0
                && !state.is_reading
                && !state.is_backing_off
                && !self.core.stop.is_cancelled();
            if is_stuck {
                // Must not happen: written tasks are ignored while the end is not known, so
                // without a read nothing would ever be loaded.
                tracing::error!("fair reader stuck");
                defs::FAIR_READER_STUCK_DETECTED
                    .with(&self.core.metrics)
                    .record(1);
                self.maybe_read(&mut state);
            }
            new
        };
        add_all(self, new).await;
    }

    /// Returns the tasks to add to the matcher.
    fn merge_locked(
        self: &Arc<Self>,
        state: &mut State,
        tasks: Tasks,
        mode: MergeMode,
    ) -> Vec<Loaded> {
        let mut new = Vec::new();
        for task in tasks {
            let level = FairLevel::of_task(&task);
            let is_beyond_known =
                mode == MergeMode::Write && !state.at_end && level > state.read_level;
            if level <= state.ack_level
                || is_beyond_known
                || state.outstanding.contains_key(&level)
            {
                continue;
            }
            let entry = if state.evicted_acks.remove(&level) {
                None
            } else if is_expired(&task, &*self.core.time) {
                self.core.record_dropped(DropReason::ExpiredRead);
                None
            } else {
                let task = Loaded::new(task);
                new.push(task.clone());
                Some(task)
            };
            state.outstanding.insert(level, entry);
        }

        // Keep the lowest tasks. Completed ones do not count.
        let batch_size = usize::try_from(self.batch_size()).unwrap_or(usize::MAX);
        let mut loaded = state.outstanding.iter().filter(|(_, task)| task.is_some());
        let cut = loaded.nth(batch_size).map(|(level, _)| *level);
        if let Some(cut) = cut {
            new.retain(|task| {
                let is_kept = task.level() < cut;
                if !is_kept {
                    state.outstanding.remove(&task.level());
                }
                is_kept
            });
        }
        for task in &new {
            state.loaded += 1;
            state.age.record(create_time(&task.info), 1);
        }
        if let Some(cut) = cut {
            for (level, task) in state.outstanding.split_off(&cut) {
                if let Some(task) = task {
                    state.age.record(create_time(&task.info), -1);
                    state.loaded -= 1;
                    task.evict();
                } else {
                    state.evicted_acks.insert(level);
                }
            }
            while state.evicted_acks.len() > MAX_EVICTED_ACKS {
                state.evicted_acks.pop_last();
            }
        }

        if let Some((level, _)) = state.outstanding.last_key_value() {
            state.read_level = *level;
        }
        if cut.is_some() || mode == MergeMode::ReadMiddle {
            state.at_end = false;
        } else if mode == MergeMode::ReadToEnd {
            state.at_end = true;
        }
        self.advance_ack_level(state);
        self.maybe_reset_count(state);
        new
    }

    /// Moves the ack level over completed tasks, unless it is pinned.
    fn advance_ack_level(self: &Arc<Self>, state: &mut State) {
        if state.is_ack_level_pinned() {
            return;
        }
        let mut passed = 0;
        while let Some(first) = state.outstanding.first_entry()
            && first.get().is_none()
        {
            state.ack_level = first.remove_entry().0;
            passed += 1;
        }
        if passed == 0 {
            return;
        }
        state.deletable += passed;
        self.maybe_delete(state);
        let excluded = passed.min(state.excluded_acks);
        state.excluded_acks -= excluded;
        let count = state.known_count();
        self.core.db.update_fair_ack_level(
            self.subqueue,
            state.ack_level,
            excluded - passed,
            count,
            state.age.oldest(),
        );
    }

    fn maybe_reset_count(&self, state: &mut State) {
        if let Some(count) = state.known_count() {
            self.core.db.set_known_count(self.subqueue, count);
        }
    }

    /// Returns the ack level, which stays until [`Self::unpin_ack_level`].
    pub fn pin_ack_level(&self) -> FairLevel {
        let mut state = lock(&self.state);
        if std::mem::replace(&mut state.is_pinned, true) {
            tracing::error!("ack level already pinned");
        }
        state.ack_level
    }

    pub fn unpin_ack_level(self: &Arc<Self>, has_write_failed: bool) {
        let mut state = lock(&self.state);
        if has_write_failed {
            // The tasks may have been written, so it is not known any more where the end is.
            state.at_end = false;
            self.maybe_read(&mut state);
        }
        if !std::mem::replace(&mut state.is_pinned, false) {
            tracing::error!("ack level wasn't pinned");
        }
        self.advance_ack_level(&mut state);
        self.maybe_reset_count(&mut state);
    }

    pub fn loaded(&self) -> i64 {
        lock(&self.state).loaded
    }

    pub fn oldest_time(&self) -> Option<i64> {
        lock(&self.state).age.oldest()
    }

    /// The read level and the ack level.
    pub fn levels(&self) -> (FairLevel, FairLevel) {
        let state = lock(&self.state);
        (state.read_level, state.ack_level)
    }

    /// Whether all tasks have been read and completed.
    pub fn is_drained(&self) -> bool {
        let state = lock(&self.state);
        state.at_end && state.loaded == 0
    }

    fn maybe_delete(self: &Arc<Self>, state: &mut State) {
        if state.is_deleting || state.deletable == 0 {
            return;
        }
        let config = &self.core.config;
        let now = unix_nanos(&*self.core.time);
        let interval = config.task_delete_interval().as_nanos();
        if state.deletable < config.max_task_delete_batch_size()
            && now - state.last_deletion <= interval
        {
            return;
        }
        state.is_deleting = true;
        state.last_deletion = now;
        let (this, level) = (self.clone(), state.ack_level);
        self.core.spawn(async move {
            let deleted = this.delete(level).await;
            let mut state = lock(&this.state);
            state.is_deleting = false;
            match deleted {
                Ok(Some(deleted)) => state.deletable = (state.deletable - deleted).max(0),
                Ok(None) => state.deletable = 0,
                Err(_) => {}
            }
        });
    }

    async fn delete(&self, level: FairLevel) -> Result<Option<i64>> {
        let limit = self.core.config.max_task_delete_batch_size();
        let deletion = self.core.db.complete_tasks(self.subqueue, level, limit);
        let result = self.core.until_stopped(deletion).await;
        if let Err(error) = &result {
            tracing::warn!(%error, "failed to delete completed tasks");
            self.core.signal_if_fatal(error);
        }
        result
    }

    pub async fn final_deletion(&self) {
        let level = self.levels().1;
        if level.pass != 0 {
            // Errors are logged, and the tasks are left behind.
            let _ = self.delete(level).await;
        }
    }
}

impl Feeder for FairReader {
    fn core(&self) -> &Arc<Core> {
        &self.core
    }

    fn retries(&self) -> &Arc<Semaphore> {
        &self.retries
    }

    /// Not if the task was dropped from memory after it was matched. It is read again, and history
    /// finds out that it is a duplicate.
    fn is_waiting_for(&self, task: &Loaded) -> bool {
        let is_waiting = matches!(
            lock(&self.state).outstanding.get(&task.level()),
            Some(Some(_))
        );
        if !is_waiting {
            defs::TASK_COMPLETED_MISSING
                .with(&self.core.metrics)
                .record(1);
        }
        is_waiting
    }

    fn ack(self: &Arc<Self>, task: &Loaded) {
        if !self.is_waiting_for(task) {
            return;
        }
        let mut state = lock(&self.state);
        match state.outstanding.get_mut(&task.level()) {
            Some(entry) if entry.is_some() => *entry = None,
            _ => return,
        }
        state.age.record(create_time(&task.info), -1);
        state.loaded -= 1;
        self.advance_ack_level(&mut state);
        self.maybe_read(&mut state);
    }
}

#[cfg(test)]
impl FairReader {
    /// How many tasks are loaded, and whether they are the whole backlog.
    pub fn progress(&self) -> (i64, bool) {
        let state = lock(&self.state);
        (state.loaded, state.at_end)
    }

    /// Pretends that a read is in progress.
    pub fn set_reading(&self) {
        lock(&self.state).is_reading = true;
    }

    /// Ends it.
    pub async fn finish_reading(self: &Arc<Self>) {
        let new = self.end_read(&mut lock(&self.state));
        add_all(self, new).await;
    }
}
