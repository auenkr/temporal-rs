//! Loads the tasks of a subqueue in the order of their IDs. Port of `pri_task_reader.go`.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use temporal_common::backoff::{Exponential, Retrier, Throttled};
use temporal_common::go::Duration;
use temporal_proto::temporal::server::api::persistence::v1::AllocatedTaskInfo;
use tokio::sync::{Notify, Semaphore};

use super::core::Core;
use super::db::Created;
use super::feeder::{CONCURRENT_RETRIES, Feeder, Loaded, add_all, create_time};
use super::store::Result;
use crate::backlog_age::BacklogAgeTracker;
use crate::clock::unix_nanos;
use crate::fair_level::FairLevel;
use crate::lock;
use crate::task::DropReason;
use crate::validator::is_expired;

const READ_RETRY: Exponential = Exponential::new(Duration::from_millis(50))
    .maximum(Duration::SECOND)
    .expiration(Duration::ZERO);
const THROTTLED_RETRY_DELAY: Duration = Duration::from_secs(3);

/// How many ranges without tasks to read before looking whether the queue goes on.
const MAX_EMPTY_READS: usize = 10;

pub(super) struct FifoReader {
    core: Arc<Core>,
    subqueue: usize,
    /// Wakes up the reading job.
    signal: Notify,
    retries: Arc<Semaphore>,
    state: Mutex<State>,
}

struct State {
    is_backing_off: bool,
    age: BacklogAgeTracker,
    /// The tasks above the ack level that were loaded, and whether they are completed.
    outstanding: BTreeMap<i64, bool>,
    /// How many of them are not completed.
    loaded: i64,
    /// All tasks up to this one have been loaded.
    read_level: i64,
    /// All tasks up to this one are completed.
    ack_level: i64,
    is_deleting: bool,
    /// Completed tasks up to this one are deleted.
    deleted_level: i64,
    last_deletion: i64,
}

impl State {
    fn load(&mut self, tasks: impl IntoIterator<Item = Arc<AllocatedTaskInfo>>) -> Vec<Loaded> {
        let tasks = tasks.into_iter().map(|task| {
            self.outstanding.insert(task.task_id, false);
            self.loaded += 1;
            self.age.record(create_time(&task), 1);
            Loaded::new(task)
        });
        tasks.collect()
    }
}

/// What a read has found.
pub(super) enum Batch {
    Tasks(Vec<AllocatedTaskInfo>),
    /// There are no tasks up to this level.
    Empty {
        read_level: i64,
        is_done: bool,
    },
}

impl FifoReader {
    pub fn new(core: Arc<Core>, subqueue: usize, ack_level: i64) -> Arc<Self> {
        let state = State {
            is_backing_off: false,
            age: BacklogAgeTracker::default(),
            outstanding: BTreeMap::new(),
            loaded: 0,
            read_level: ack_level,
            ack_level,
            is_deleting: false,
            deleted_level: 0,
            last_deletion: unix_nanos(&*core.time),
        };
        Arc::new(Self {
            core,
            subqueue,
            signal: Notify::new(),
            retries: Arc::new(Semaphore::new(CONCURRENT_RETRIES)),
            state: Mutex::new(state),
        })
    }

    pub fn start(self: &Arc<Self>) {
        let this = self.clone();
        self.core.spawn(async move { this.read_tasks().await });
    }

    async fn read_tasks(self: Arc<Self>) {
        let core = &self.core;
        let mut retrier = Retrier::new(READ_RETRY, core.time.clone());
        self.signal.notify_one();
        loop {
            let signaled = core.stop.run_until_cancelled(self.signal.notified()).await;
            if signaled.is_none() {
                return;
            }
            if self.loaded() > core.config.get_tasks_reload_at() {
                // There will be another signal when enough of them are completed.
                continue;
            }
            match core.until_stopped(self.read_batch()).await {
                Ok(batch) => {
                    retrier.reset();
                    self.process(batch).await;
                }
                Err(error) => {
                    core.signal_if_fatal(&error);
                    let delay = if error.is_throttled() {
                        THROTTLED_RETRY_DELAY
                    } else {
                        retrier.next_delay(&error).unwrap_or(Duration::SECOND)
                    };
                    self.signal_after(delay);
                }
            }
        }
    }

    pub async fn read_batch(&self) -> Result<Batch> {
        let config = &self.core.config;
        let mut read_level = lock(&self.state).read_level;
        let max_read_level = self.core.db.max_read_level(self.subqueue);
        for _ in 0..MAX_EMPTY_READS {
            if read_level >= max_read_level {
                break;
            }
            let last = max_read_level.min(read_level + config.range_size);
            let size = config.get_tasks_batch_size();
            let db = &self.core.db;
            let tasks = db
                .get_tasks(self.subqueue, read_level + 1, last, size)
                .await?;
            if !tasks.is_empty() {
                return Ok(Batch::Tasks(tasks));
            }
            read_level = last;
        }
        Ok(Batch::Empty {
            read_level,
            is_done: read_level == max_read_level,
        })
    }

    async fn process(self: &Arc<Self>, batch: Batch) {
        match batch {
            Batch::Tasks(tasks) => {
                self.process_tasks(tasks).await;
                self.signal.notify_one();
            }
            Batch::Empty {
                read_level,
                is_done,
            } => {
                self.skip_to(read_level);
                if !is_done {
                    self.signal.notify_one();
                }
            }
        }
    }

    pub async fn process_tasks(self: &Arc<Self>, tasks: Vec<AllocatedTaskInfo>) {
        let loaded = {
            let mut state = lock(&self.state);
            let mut new = Vec::new();
            for task in tasks {
                state.read_level = state.read_level.max(task.task_id);
                if is_expired(&task, &*self.core.time) {
                    self.core.record_dropped(DropReason::ExpiredRead);
                } else if task.task_id > state.ack_level
                    && !state.outstanding.contains_key(&task.task_id)
                {
                    // Otherwise the writer has given us the task while we read it. By now it may
                    // even be completed.
                    new.push(Arc::new(task));
                }
            }
            state.load(new)
        };
        add_all(self, loaded).await;
    }

    /// Takes tasks that were just written, if they are the next ones and there is room.
    pub async fn on_created(self: &Arc<Self>, created: Created) {
        let loaded = {
            let mut state = lock(&self.state);
            // All tasks before these ones must have been read, since they are skipped otherwise.
            let count = state.loaded + created.tasks.len() as i64;
            let is_next = state.read_level == created.max_read_level_before
                && count <= self.core.config.get_tasks_batch_size();
            is_next.then(|| {
                state.read_level = created.max_read_level_after;
                state.load(created.tasks)
            })
        };
        match loaded {
            Some(loaded) => add_all(self, loaded).await,
            None => self.signal.notify_one(),
        }
    }

    fn signal_after(self: &Arc<Self>, delay: Duration) {
        if std::mem::replace(&mut lock(&self.state).is_backing_off, true) {
            return;
        }
        let this = self.clone();
        self.core.spawn(async move {
            let sleep = this.core.time.sleep(delay);
            this.core.stop.run_until_cancelled(sleep).await;
            lock(&this.state).is_backing_off = false;
            this.signal.notify_one();
        });
    }

    /// There are no tasks between the read level and `level`.
    pub fn skip_to(&self, level: i64) {
        let mut state = lock(&self.state);
        if level < state.read_level {
            // Tasks were written and loaded in the meantime, so what the read has seen is outdated.
            self.signal.notify_one();
            return;
        }
        state.read_level = level;
        if state.outstanding.is_empty() {
            // Written now, since it could take long until another task is completed.
            state.ack_level = level;
            let oldest = state.age.oldest();
            self.core
                .db
                .update_ack_level(self.subqueue, level, 0, oldest);
        }
    }

    pub fn loaded(&self) -> i64 {
        lock(&self.state).loaded
    }

    pub fn oldest_time(&self) -> Option<i64> {
        lock(&self.state).age.oldest()
    }

    /// The read level and the ack level.
    pub fn levels(&self) -> (i64, i64) {
        let state = lock(&self.state);
        (state.read_level, state.ack_level)
    }

    /// Whether all tasks have been read and completed.
    pub fn is_drained(&self) -> bool {
        self.has_drained(&lock(&self.state))
    }

    fn has_drained(&self, state: &State) -> bool {
        state.outstanding.is_empty()
            && state.read_level >= self.core.db.max_read_level(self.subqueue)
    }

    /// Returns how many tasks the ack level has passed.
    fn ack_in_memory(&self, state: &mut State, id: i64) -> i64 {
        match state.outstanding.get_mut(&id) {
            Some(acked) if !*acked => *acked = true,
            other => {
                let is_acked = other.is_some();
                tracing::error!(id, is_acked, "completed task is not outstanding");
                return 0;
            }
        }
        state.loaded -= 1;
        let mut passed = 0;
        while let Some(first) = state.outstanding.first_entry()
            && *first.get()
        {
            state.ack_level = first.remove_entry().0;
            passed += 1;
        }
        if self.has_drained(state) {
            state.ack_level = state.read_level;
        }
        passed
    }

    fn maybe_delete(self: &Arc<Self>, state: &mut State) {
        let count = state.ack_level - state.deleted_level;
        if state.is_deleting || count == 0 {
            return;
        }
        let config = &self.core.config;
        let now = unix_nanos(&*self.core.time);
        let interval = config.task_delete_interval().as_nanos();
        if count < config.max_task_delete_batch_size() && now - state.last_deletion <= interval {
            return;
        }
        state.is_deleting = true;
        state.last_deletion = now;
        let (this, level) = (self.clone(), state.ack_level);
        self.core.spawn(async move {
            let is_complete = this.delete(level).await;
            let mut state = lock(&this.state);
            state.is_deleting = false;
            if is_complete {
                state.deleted_level = level;
            }
        });
    }

    /// Deletes a batch of tasks. Returns whether there are no more of them.
    async fn delete(&self, level: i64) -> bool {
        let limit = self.core.config.max_task_delete_batch_size();
        let level = FairLevel::new(0, level);
        let deletion = self.core.db.complete_tasks(self.subqueue, level, limit);
        match self.core.until_stopped(deletion).await {
            Ok(deleted) => deleted.is_none_or(|deleted| deleted < limit),
            Err(error) => {
                tracing::warn!(%error, "failed to delete completed tasks");
                false
            }
        }
    }

    pub async fn final_deletion(&self) {
        let level = self.levels().1;
        if level != 0 {
            self.delete(level).await;
        }
    }
}

impl Feeder for FifoReader {
    fn core(&self) -> &Arc<Core> {
        &self.core
    }

    fn retries(&self) -> &Arc<Semaphore> {
        &self.retries
    }

    fn is_waiting_for(&self, _: &Loaded) -> bool {
        true
    }

    fn ack(self: &Arc<Self>, task: &Loaded) {
        let mut state = lock(&self.state);
        state.age.record(create_time(&task.info), -1);
        let passed = self.ack_in_memory(&mut state, task.info.task_id);
        self.maybe_delete(&mut state);
        // Only when the number is reached, so that there is one signal.
        if state.loaded == self.core.config.get_tasks_reload_at() {
            self.signal.notify_one();
        }
        let (level, oldest) = (state.ack_level, state.age.oldest());
        let db = &self.core.db;
        db.update_ack_level(self.subqueue, level, passed, oldest);
    }
}

#[cfg(test)]
impl FifoReader {
    /// Makes the reading job look for tasks.
    pub fn wake(&self) {
        self.signal.notify_one();
    }

    /// Whether it was told to look for tasks. Resets that.
    pub fn take_signal(&self) -> bool {
        use futures_util::FutureExt;
        self.signal.notified().now_or_never().is_some()
    }
}
