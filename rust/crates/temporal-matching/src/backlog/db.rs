//! The persistent state of a physical queue. Port of `taskQueueDB` in `db.go`.
//!
//! Go does everything under one lock, also writes to the database. Here readers and status requests
//! never wait for the database: `state` is what is in memory, and conditional writes take turns with
//! the `writes` lock. A write stores a snapshot of the state. What needs the lease changes in memory
//! only after the write has succeeded.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use prost_types::Timestamp;
use temporal_common::go::Duration;
use temporal_common::metrics::{Handler, defs, tags};
use temporal_persistence::Stored;
use temporal_proto::temporal::server::api::persistence::v1::{
    AllocatedTaskInfo, ExclusiveWorkerAssignment, FairnessKeyCount, PartitionScaleState,
    SubqueueInfo, SubqueueKey, TaskQueueInfo,
};
use tokio::time::timeout;

use super::store::{
    CompleteTasks, GetTasks, NewTask, QueueId, Result, StoreError, StoredQueue, TaskStore,
};
use crate::backlog_age::min_time;
use crate::clock::{NANOS_PER_SECOND, TimeSource, unix_nanos};
use crate::config::QueueConfig;
use crate::counter::TopKEntry;
use crate::error::Error;
use crate::fair_level::FairLevel;
use crate::lock;
use crate::queue_key::QueueKey;

const INITIAL_RANGE_ID: i64 = 1;

/// The scavenger deletes queues whose metadata was not updated for 48 hours.
const MAX_TTL: Duration = Duration::from_hours(24);

/// Limits background requests to the database.
pub(super) const IO_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5);

/// The task IDs that belong to a lease, both inclusive.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct TaskIdBlock {
    pub start: i64,
    pub end: i64,
}

impl TaskIdBlock {
    pub fn of_range(range_id: i64, size: i64) -> Self {
        Self {
            start: (range_id - 1) * size + 1,
            end: range_id * size,
        }
    }

    pub fn is_empty(self) -> bool {
        self.start > self.end
    }
}

/// What a queue knows after it got the lease.
#[derive(Debug, Clone)]
pub(super) struct Lease {
    pub range_id: i64,
    pub subqueues: Vec<SubqueueInfo>,
    /// Whether the tables with, or without, fairness may have tasks to drain.
    pub other_has_tasks: bool,
    pub scale_state: Option<PartitionScaleState>,
}

/// Tasks that were written to a subqueue.
#[derive(Debug)]
pub(super) struct Created {
    pub tasks: Vec<Arc<AllocatedTaskInfo>>,
    pub max_read_level_before: i64,
    pub max_read_level_after: i64,
}

/// What is known about a subqueue besides its metadata.
#[derive(Debug, Clone, Copy)]
struct Extra {
    /// The highest task ID that may have been written. Not used with fairness.
    max_read_level: i64,
    oldest_time: Option<i64>,
    /// Tasks that are being written. They are part of the backlog count, but readers do not know
    /// them yet.
    in_flight: i64,
}

#[derive(Debug, Default)]
struct State {
    /// 0 without a lease.
    range_id: i64,
    info: Stored<TaskQueueInfo>,
    /// As many as there are subqueues.
    extras: Vec<Extra>,
    /// Counts changes in memory.
    changes: u64,
    /// The value of `changes` that the database has.
    written: u64,
    last_write: i64,
}

impl State {
    /// Adds what is missing for new subqueues.
    fn extend(&mut self) {
        for subqueue in &self.info.subqueues[self.extras.len()..] {
            self.extras.push(Extra {
                max_read_level: subqueue.ack_level,
                oldest_time: None,
                in_flight: 0,
            });
        }
    }

    fn set_count(&mut self, subqueue: usize, count: i64, oldest_time: Option<i64>) {
        self.info.subqueues[subqueue].approximate_backlog_count = count;
        self.extras[subqueue].oldest_time = oldest_time;
        self.changes += 1;
    }

    fn add_to_count(&mut self, subqueue: usize, delta: i64, oldest_time: Option<i64>) {
        let count = self.info.subqueues[subqueue].approximate_backlog_count + delta;
        let least = self.extras[subqueue].in_flight;
        if count < least {
            tracing::info!(subqueue, "the approximate backlog count was too low");
        }
        self.set_count(subqueue, count.max(least), oldest_time);
    }
}

pub(super) struct Db {
    config: Arc<QueueConfig>,
    queue: QueueKey,
    id: QueueId,
    is_draining: bool,
    pub is_fair: bool,
    store: Arc<dyn TaskStore>,
    metrics: Handler,
    time: Arc<dyn TimeSource>,
    /// Conditional writes to the same Cassandra partition must not overlap.
    writes: tokio::sync::Mutex<()>,
    state: Mutex<State>,
}

impl Db {
    pub fn new(
        config: Arc<QueueConfig>,
        queue: QueueKey,
        is_draining: bool,
        is_fair: bool,
        store: Arc<dyn TaskStore>,
        metrics: Handler,
        time: Arc<dyn TimeSource>,
    ) -> Self {
        let id = QueueId {
            namespace_id: queue.partition.namespace_id().to_owned(),
            name: queue.persistence_name(),
            task_type: queue.partition.task_type(),
        };
        Self {
            config,
            queue,
            id,
            is_draining,
            is_fair,
            store,
            metrics,
            time,
            writes: tokio::sync::Mutex::default(),
            state: Mutex::default(),
        }
    }

    pub fn queue(&self) -> &QueueKey {
        &self.queue
    }

    fn now(&self) -> i64 {
        unix_nanos(&*self.time)
    }

    fn timestamp(&self, after: Duration) -> Timestamp {
        let nanos = self.now().saturating_add(after.as_nanos());
        Timestamp {
            seconds: nanos.div_euclid(NANOS_PER_SECOND),
            nanos: nanos.rem_euclid(NANOS_PER_SECOND) as i32,
        }
    }

    pub fn block(&self) -> TaskIdBlock {
        TaskIdBlock::of_range(lock(&self.state).range_id, self.config.range_size)
    }

    /// Completes the metadata before it is written.
    fn prepare(&self, mut info: Stored<TaskQueueInfo>) -> Stored<TaskQueueInfo> {
        let ttl = self.queue.partition.persistence_ttl();
        info.namespace_id.clone_from(&self.id.namespace_id);
        info.name.clone_from(&self.id.name);
        info.task_type = self.id.task_type;
        info.kind = self.queue.partition.kind().into();
        info.last_update_time = Some(self.timestamp(Duration::ZERO));
        // The metadata of an exclusive worker stays, so that it does not get another workflow after
        // a reload.
        let expires = info.exclusive_worker_assignment.is_none() && !ttl.is_zero();
        info.expiry_time = expires.then(|| self.timestamp(ttl));
        // For nodes that do not know subqueues.
        let fields = &mut *info;
        if let Some(first) = fields.subqueues.first() {
            fields.ack_level = first.ack_level;
            fields.approximate_backlog_count = first.approximate_backlog_count;
        }
        info
    }

    fn new_subqueue(&self, range_id: i64, priority: i32) -> SubqueueInfo {
        SubqueueInfo {
            key: Some(SubqueueKey { priority }),
            ack_level: TaskIdBlock::of_range(range_id, self.config.range_size).start - 1,
            ..Default::default()
        }
    }

    fn ensure_default_subqueue(&self, info: &mut TaskQueueInfo, range_id: i64) {
        let priority = self.config.default_priority_key();
        let key = Some(SubqueueKey { priority });
        if info.subqueues.iter().any(|subqueue| subqueue.key == key) {
            return;
        }
        let mut subqueue = self.new_subqueue(range_id, priority);
        if info.subqueues.is_empty() {
            // Written by a node that does not know subqueues.
            subqueue.ack_level = info.ack_level;
            subqueue.approximate_backlog_count = info.approximate_backlog_count;
        }
        info.subqueues.push(subqueue);
    }

    /// Gets the lease, from another node if necessary, or the next one.
    pub async fn renew_lease(&self) -> Result<Lease> {
        let _writes = self.writes.lock().await;
        if lock(&self.state).range_id == 0 {
            self.take_over().await?;
        } else {
            self.write(true, |_| {}).await?;
        }
        let state = lock(&self.state);
        Ok(Lease {
            range_id: state.range_id,
            subqueues: state.info.subqueues.clone(),
            other_has_tasks: !self.is_draining && state.info.other_has_tasks,
            scale_state: state.info.partition_scale_state.clone(),
        })
    }

    async fn take_over(&self) -> Result<()> {
        let size = self.config.range_size;
        let (mut queue, prev_range_id) = match self.store.get_task_queue(&self.id).await? {
            Some(mut stored) => {
                let prev_range_id = stored.range_id;
                // Someone who drains assumes that the other tables have tasks, so that it is safe
                // to migrate back.
                stored.info.other_has_tasks |= self.is_draining;
                self.ensure_default_subqueue(&mut stored.info, prev_range_id);
                stored.range_id += 1;
                (stored, Some(prev_range_id))
            }
            None => {
                let mut info = TaskQueueInfo {
                    // Fairness may just have been turned on or off.
                    other_has_tasks: self.is_draining || self.queue.partition.supports_fairness(),
                    ..Default::default()
                };
                self.ensure_default_subqueue(&mut info, INITIAL_RANGE_ID);
                let queue = StoredQueue {
                    range_id: INITIAL_RANGE_ID,
                    info: info.into(),
                };
                (queue, None)
            }
        };
        queue.info = self.prepare(queue.info);
        match prev_range_id {
            Some(prev) => self.store.update_task_queue(&queue, prev).await?,
            None => self.store.create_task_queue(&queue).await?,
        }

        // It is not known what the previous owner wrote, but all of it is below the new block.
        let extra = Extra {
            max_read_level: TaskIdBlock::of_range(queue.range_id, size).start - 1,
            oldest_time: None,
            in_flight: 0,
        };
        *lock(&self.state) = State {
            range_id: queue.range_id,
            extras: vec![extra; queue.info.subqueues.len()],
            info: queue.info,
            changes: 0,
            written: 0,
            last_write: self.now(),
        };
        Ok(())
    }

    /// Writes the metadata with `change`, which is applied in memory once it is written. The caller
    /// holds `writes`.
    async fn write(&self, next_range: bool, change: impl Fn(&mut TaskQueueInfo)) -> Result<()> {
        let (prev_range_id, mut info, changes) = {
            let state = lock(&self.state);
            (state.range_id, state.info.clone(), state.changes)
        };
        change(&mut info);
        let queue = StoredQueue {
            range_id: prev_range_id + i64::from(next_range),
            info: self.prepare(info),
        };
        self.store.update_task_queue(&queue, prev_range_id).await?;

        let mut state = lock(&self.state);
        change(&mut state.info);
        state.extend();
        state.range_id = queue.range_id;
        state.written = changes;
        state.last_write = self.now();
        Ok(())
    }

    /// Writes the metadata if it has changed or gets old, and otherwise checks that the queue still
    /// has the lease.
    pub async fn sync_state(&self) -> Result<()> {
        let sync = async {
            let _writes = self.writes.lock().await;
            let ttl = self.queue.partition.persistence_ttl();
            let ttl = if ttl.is_zero() {
                MAX_TTL
            } else {
                ttl.min(MAX_TTL)
            };
            let (range_id, needs_write) = {
                let state = lock(&self.state);
                let is_old = self.now() - state.last_write > ttl.as_nanos() / 2;
                (state.range_id, state.changes != state.written || is_old)
            };
            if needs_write {
                return self.write(false, |_| {}).await;
            }
            // Another node may have had the lease for a moment, since nodes learn about changes of
            // the membership at different times.
            match self.store.get_task_queue(&self.id).await? {
                None => Err(Error::not_found("task queue not found").into()),
                Some(stored) if stored.range_id != range_id => {
                    Err(StoreError::ConditionFailed(format!(
                        "task queue ownership lost: stored rangeID {}, in-memory rangeID {range_id}",
                        stored.range_id,
                    )))
                }
                Some(_) => Ok(()),
            }
        };
        let result = timeout(IO_TIMEOUT, sync).await;
        self.emit_gauges(false);
        result.unwrap_or_else(|_| Err(Error::deadline_exceeded("context deadline exceeded").into()))
    }

    /// The workflow whose session the worker of this queue has, or empty.
    pub fn exclusive_worker_workflow_id(&self) -> String {
        let state = lock(&self.state);
        let assignment = state.info.exclusive_worker_assignment.as_ref();
        assignment.map_or_else(String::new, |assignment| assignment.workflow_id.clone())
    }

    /// Assigns the workflow for good. The first one wins. Keeps the lease, so that the writer can go
    /// on with its task IDs.
    pub async fn assign_exclusive_worker(&self, workflow_id: &str) -> Result<()> {
        let _writes = self.writes.lock().await;
        if let Some(assignment) = &lock(&self.state).info.exclusive_worker_assignment {
            if assignment.workflow_id == workflow_id {
                return Ok(());
            }
            let message = "task queue is already assigned to another workflow";
            return Err(Error::failed_precondition(message).into());
        }
        self.write(false, |info| {
            info.exclusive_worker_assignment = Some(ExclusiveWorkerAssignment {
                workflow_id: workflow_id.to_owned(),
            });
        })
        .await
    }

    /// Adds a subqueue and returns all. If it fails the subqueue may be in the database, where the
    /// next owner finds it.
    pub async fn allocate_subqueue(&self, priority: i32) -> Result<Vec<SubqueueInfo>> {
        let _writes = self.writes.lock().await;
        let range_id = lock(&self.state).range_id;
        let new = self.new_subqueue(range_id, priority);
        self.write(false, |info| info.subqueues.push(new.clone()))
            .await?;
        Ok(lock(&self.state).info.subqueues.clone())
    }

    /// Changes the flag in memory in any case, and tries to write it.
    pub async fn set_other_has_tasks(&self, value: bool) -> Result<()> {
        {
            let mut state = lock(&self.state);
            if state.info.other_has_tasks == value {
                return Ok(());
            }
            state.info.other_has_tasks = value;
            state.changes += 1;
        }
        let _writes = self.writes.lock().await;
        self.write(false, |_| {}).await
    }

    pub fn scale_state(&self) -> Option<PartitionScaleState> {
        lock(&self.state).info.partition_scale_state.clone()
    }

    /// Changes the state in memory. It is written with the next update.
    pub fn set_scale_state(&self, scale_state: Option<PartitionScaleState>) {
        let mut state = lock(&self.state);
        state.info.partition_scale_state = scale_state;
        state.changes += 1;
    }

    /// Changes the state in memory in any case, and tries to write it.
    pub async fn update_scale_state(&self, scale_state: Option<PartitionScaleState>) -> Result<()> {
        self.set_scale_state(scale_state);
        let _writes = self.writes.lock().await;
        self.write(false, |_| {}).await
    }

    pub fn max_read_level(&self, subqueue: usize) -> i64 {
        lock(&self.state).extras[subqueue].max_read_level
    }

    pub fn fair_max_read_level(&self, subqueue: usize) -> FairLevel {
        let state = lock(&self.state);
        FairLevel::from_proto(state.info.subqueues[subqueue].fair_max_read_level.as_ref())
    }

    /// Only for queues without fairness. `acked` tasks have been completed since the last call.
    pub fn update_ack_level(
        &self,
        subqueue: usize,
        level: i64,
        acked: i64,
        oldest_time: Option<i64>,
    ) {
        let mut state = lock(&self.state);
        let current = state.info.subqueues[subqueue].ack_level;
        if level < current {
            tracing::error!(subqueue, current, level, "the ack level must not go back");
        }
        let level = level.max(current);
        if level != current {
            state.info.subqueues[subqueue].ack_level = level;
            state.changes += 1;
        }
        if level == state.extras[subqueue].max_read_level {
            // Everything is done except for what is being written, so the count is known.
            let extra = state.extras[subqueue];
            let count = state.info.subqueues[subqueue].approximate_backlog_count;
            if count != extra.in_flight || extra.oldest_time != oldest_time {
                state.set_count(subqueue, extra.in_flight, oldest_time);
            }
        } else if acked != 0 {
            state.add_to_count(subqueue, -acked, oldest_time);
        }
    }

    /// Only for queues with fairness. `count` is the size of the backlog if it is known, which it
    /// is not while tasks are being written. Otherwise it changes by `delta`.
    pub fn update_fair_ack_level(
        &self,
        subqueue: usize,
        level: FairLevel,
        delta: i64,
        count: Option<i64>,
        oldest_time: Option<i64>,
    ) {
        let mut state = lock(&self.state);
        let info = &mut state.info.subqueues[subqueue];
        let current = FairLevel::from_proto(info.fair_ack_level.as_ref());
        if level < current {
            tracing::error!(subqueue, %current, %level, "the ack level must not go back");
        }
        info.fair_ack_level = level.to_proto();
        state.changes += 1;
        if let Some(count) = count {
            state.set_count(subqueue, count, oldest_time);
        } else if delta != 0 {
            state.add_to_count(subqueue, delta, oldest_time);
        }
    }

    /// Corrects the count once the size of the backlog is known.
    pub fn set_known_count(&self, subqueue: usize, count: i64) {
        let mut state = lock(&self.state);
        if state.info.subqueues[subqueue].approximate_backlog_count != count {
            let oldest_time = state.extras[subqueue].oldest_time.filter(|_| count != 0);
            state.set_count(subqueue, count, oldest_time);
        }
    }

    pub fn set_top_keys(&self, subqueue: usize, entries: Vec<TopKEntry>) {
        let counts = entries.into_iter().map(|entry| FairnessKeyCount {
            key: entry.key,
            count: entry.count,
        });
        let mut state = lock(&self.state);
        state.info.subqueues[subqueue].top_k_fairness_counts = counts.collect();
        state.changes += 1;
    }

    pub fn top_keys(&self, subqueue: usize) -> Vec<TopKEntry> {
        let state = lock(&self.state);
        let Some(info) = state.info.subqueues.get(subqueue) else {
            return Vec::new();
        };
        let entries = info.top_k_fairness_counts.iter().map(|entry| TopKEntry {
            key: entry.key.clone(),
            count: entry.count,
        });
        entries.collect()
    }

    /// The approximate number of tasks of each subqueue.
    pub fn counts(&self) -> Vec<i64> {
        let state = lock(&self.state);
        let subqueues = state.info.subqueues.iter();
        subqueues.map(|s| s.approximate_backlog_count).collect()
    }

    /// Writes tasks, whose IDs belong to the current lease and are in order.
    pub async fn create_tasks(&self, tasks: Vec<NewTask>) -> Result<BTreeMap<usize, Created>> {
        if self.is_draining {
            tracing::error!("tasks written to a queue that is only drained");
            let message = "CreateTasks can't be used in draining mode";
            return Err(Error::internal(message).into());
        }
        if tasks.is_empty() {
            return Ok(BTreeMap::new());
        }
        let _writes = self.writes.lock().await;

        let mut created = BTreeMap::new();
        let (queue, changes, update_metadata) = {
            let mut state = lock(&self.state);
            for NewTask { task, subqueue } in &tasks {
                let before = state.extras[*subqueue].max_read_level;
                let created = created.entry(*subqueue).or_insert_with(|| Created {
                    tasks: Vec::new(),
                    max_read_level_before: before,
                    max_read_level_after: before,
                });
                created.tasks.push(task.clone());
                created.max_read_level_after = task.task_id;
                let info = &mut state.info.subqueues[*subqueue];
                info.approximate_backlog_count += 1;
                if self.is_fair {
                    // Nothing depends on this level, so it can be too high if the write fails.
                    let max = FairLevel::from_proto(info.fair_max_read_level.as_ref());
                    info.fair_max_read_level = max.max(FairLevel::of_task(task)).to_proto();
                }
                state.extras[*subqueue].in_flight += 1;
            }
            state.changes += 1;
            // The metadata costs extra, so it is not part of each write.
            let interval = self.config.metadata_update_on_append_interval();
            let age = self.now() - state.last_write;
            let queue = StoredQueue {
                range_id: state.range_id,
                info: self.prepare(state.info.clone()),
            };
            (queue, state.changes, age >= interval.as_nanos())
        };

        let result = self
            .store
            .create_tasks(&queue, &tasks, update_metadata)
            .await;

        let mut state = lock(&self.state);
        for (subqueue, created) in &created {
            let count = created.tasks.len() as i64;
            let extra = &mut state.extras[*subqueue];
            extra.in_flight -= count;
            if !self.is_fair {
                // Readers may only go this far after the tasks are written, and before they are
                // told about them. The IDs are not used again if the write failed.
                extra.max_read_level = created.max_read_level_after;
            }
            // Otherwise the tasks may exist, and the count may be too high.
            if result.as_ref().is_err_and(StoreError::is_definite) {
                state.info.subqueues[*subqueue].approximate_backlog_count -= count;
            }
        }
        if result? {
            state.written = changes;
            state.last_write = self.now();
        }
        Ok(created)
    }

    /// Reads tasks of a queue without fairness, whose IDs are in `min..=max`.
    pub async fn get_tasks(
        &self,
        subqueue: usize,
        min: i64,
        max: i64,
        page_size: i64,
    ) -> Result<Vec<AllocatedTaskInfo>> {
        let request = GetTasks {
            subqueue,
            min: FairLevel::new(0, min),
            exclusive_max_id: max + 1,
            page_size,
            use_limit: false,
        };
        self.store.get_tasks(&self.id, &request).await
    }

    /// Reads tasks of a queue with fairness, starting with `min`.
    pub async fn get_fair_tasks(
        &self,
        subqueue: usize,
        min: FairLevel,
        page_size: i64,
    ) -> Result<Vec<AllocatedTaskInfo>> {
        let request = GetTasks {
            subqueue,
            min,
            exclusive_max_id: i64::MAX,
            page_size,
            use_limit: true,
        };
        self.store.get_tasks(&self.id, &request).await
    }

    /// Deletes tasks up to and including `level`. Returns how many, or `None` if all.
    pub async fn complete_tasks(
        &self,
        subqueue: usize,
        level: FairLevel,
        limit: i64,
    ) -> Result<Option<i64>> {
        // The next owner assigns passes above the ack level that it has read, which may be lower
        // than ours, so deleting without the lease could delete its tasks. Without fairness its task
        // IDs are always higher.
        let _writes = if self.is_fair {
            Some(self.writes.lock().await)
        } else {
            None
        };
        let request = CompleteTasks {
            subqueue,
            max: level.next(),
            limit,
            condition_range_id: self.is_fair.then(|| lock(&self.state).range_id),
        };
        let deletion = self.store.complete_tasks_less_than(&self.id, &request);
        timeout(IO_TIMEOUT, deletion)
            .await
            .unwrap_or_else(|_| Err(Error::deadline_exceeded("context deadline exceeded").into()))
    }

    /// Whether to record gauges that make sense only for a single partition and version.
    pub fn has_own_gauges(&self) -> bool {
        self.config.breakdown_metrics_by_task_queue()
            && self.config.breakdown_metrics_by_partition()
            && (!self.queue.version.is_versioned() || self.config.breakdown_metrics_by_build_id())
    }

    /// Records the size and age of the backlog of each priority. `is_unloaded` sets them to zero, so
    /// that no stale values remain.
    pub fn emit_gauges(&self, is_unloaded: bool) {
        // Then the partition records metrics that attribute the tasks to versions, and only the
        // unversioned queue records its own under another name.
        let is_attributed = self.config.backlog_metrics_emit_interval() > Duration::ZERO;
        if !self.has_own_gauges() || is_attributed && self.queue.version.is_versioned() {
            return;
        }
        let mut lag = 0;
        let mut priorities = BTreeMap::<i32, (i64, Option<i64>)>::new();
        {
            let state = lock(&self.state);
            for (info, extra) in state.info.subqueues.iter().zip(&state.extras) {
                let priority = info.key.as_ref().map_or(0, |key| key.priority);
                let (count, oldest) = priorities.entry(priority).or_default();
                *count += info.approximate_backlog_count;
                *oldest = min_time(*oldest, extra.oldest_time);
                // Only an estimate, since not all IDs are used.
                lag += match (&info.fair_max_read_level, &info.fair_ack_level) {
                    (Some(max), Some(ack)) => max.task_id - ack.task_id,
                    _ => extra.max_read_level - info.ack_level,
                };
            }
        }
        let (count_gauge, age_gauge) = if is_attributed {
            (
                defs::PHYSICAL_APPROXIMATE_BACKLOG_COUNT.with(&self.metrics),
                defs::PHYSICAL_APPROXIMATE_BACKLOG_AGE_SECONDS.with(&self.metrics),
            )
        } else {
            (
                defs::APPROXIMATE_BACKLOG_COUNT.with(&self.metrics),
                defs::APPROXIMATE_BACKLOG_AGE_SECONDS.with(&self.metrics),
            )
        };
        let now = self.now();
        for (priority, (count, oldest)) in priorities {
            let tag = [tags::matching_task_priority(priority)];
            let age = oldest.map_or(0.0, |oldest| (now - oldest) as f64 / 1e9);
            let (count, age) = if is_unloaded {
                (0.0, 0.0)
            } else {
                (count as f64, age)
            };
            count_gauge.record_with(count, &tag);
            age_gauge.record_with(age, &tag);
        }
        let lag = if is_unloaded { 0.0 } else { lag as f64 };
        defs::TASK_LAG_PER_TASK_QUEUE_GAUGE
            .with(&self.metrics)
            .record(lag);
    }
}

#[cfg(test)]
impl Db {
    pub fn range_id(&self) -> i64 {
        lock(&self.state).range_id
    }

    pub fn set_max_read_level(&self, subqueue: usize, level: i64) {
        lock(&self.state).extras[subqueue].max_read_level = level;
    }

    pub fn change_count(&self, delta: i64) {
        lock(&self.state).add_to_count(0, delta, None);
    }

    pub fn ack_level(&self) -> i64 {
        lock(&self.state).info.subqueues[0].ack_level
    }

    pub fn fair_ack_level(&self) -> FairLevel {
        FairLevel::from_proto(lock(&self.state).info.subqueues[0].fair_ack_level.as_ref())
    }

    /// Replaces the subqueues by ones with these priorities, counts and create times.
    pub fn set_subqueues(&self, subqueues: &[(i32, i64, Option<i64>)]) {
        let mut state = lock(&self.state);
        state.info.subqueues.clear();
        state.extras.clear();
        for (priority, count, oldest_time) in subqueues {
            state.info.subqueues.push(SubqueueInfo {
                key: Some(SubqueueKey {
                    priority: *priority,
                }),
                approximate_backlog_count: *count,
                ..Default::default()
            });
            state.extras.push(Extra {
                max_read_level: 0,
                oldest_time: *oldest_time,
                in_flight: 0,
            });
        }
    }
}
