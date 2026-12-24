//! Writes tasks in batches. Port of `pri_task_writer.go` and `fair_task_writer.go`.
//!
//! One job has the task IDs of the lease and writes, so that the IDs get to the database in order.

use std::collections::BTreeMap;
use std::hash::RandomState;
use std::sync::{Arc, Mutex};

use temporal_common::backoff::{Exponential, jitter, retry};
use temporal_common::go::Duration;
use temporal_common::metrics::defs;
use temporal_proto::temporal::api::enums::v1::{ResourceExhaustedCause, ResourceExhaustedScope};
use temporal_proto::temporal::server::api::persistence::v1::{AllocatedTaskInfo, TaskInfo};
use tokio::sync::{mpsc, oneshot};

use super::core::{Core, PERSISTENCE_RETRY};
use super::db::{Lease, TaskIdBlock};
use super::fair_reader::{FairReader, MergeMode};
use super::store::{NewTask, Result, StoreError};
use super::{BacklogManager, CounterFactory, Reader};
use crate::clock::unix_nanos;
use crate::counter::Counter;
use crate::error::Error;
use crate::fairness::{dither_pass, effective_weight, stride};
use crate::lock;

const INITIAL_LEASE_RETRY: Exponential = Exponential::new(Duration::SECOND)
    .maximum(Duration::from_secs(10))
    .expiration(Duration::ZERO);

/// A task to write.
pub(super) struct Append {
    task: TaskInfo,
    subqueue: usize,
    done: oneshot::Sender<Result<()>>,
}

/// What others see of the writer.
pub(super) struct Appends {
    sender: mpsc::Sender<Append>,
    /// The task IDs that are left.
    pub block: Mutex<TaskIdBlock>,
    /// About how many fairness keys each subqueue has.
    pub key_counts: Mutex<BTreeMap<usize, i64>>,
}

impl Appends {
    pub fn new(core: &Core) -> (Self, mpsc::Receiver<Append>) {
        let capacity = core.config.outstanding_task_appends_threshold();
        let (sender, receiver) = mpsc::channel(usize::try_from(capacity).unwrap_or(0).max(1));
        let appends = Self {
            sender,
            block: Mutex::new(TaskIdBlock { start: 1, end: 0 }),
            key_counts: Mutex::default(),
        };
        (appends, receiver)
    }

    /// Returns when the task is written. If the caller gives up it is written all the same.
    pub async fn append(&self, core: &Core, subqueue: usize, task: TaskInfo) -> Result<()> {
        if core.stop.is_cancelled() {
            return Err(StoreError::shutting_down());
        }
        let start = core.time.now();
        let (done, written) = oneshot::channel();
        let append = Append {
            task,
            subqueue,
            done,
        };
        match self.sender.try_send(append) {
            Ok(()) => {}
            Err(mpsc::error::TrySendError::Closed(_)) => return Err(StoreError::shutting_down()),
            Err(mpsc::error::TrySendError::Full(_)) => {
                defs::TASK_WRITE_THROTTLE_PER_TASK_QUEUE_COUNTER
                    .with(&core.metrics)
                    .record(1);
                let error = Error::resource_exhausted(
                    ResourceExhaustedCause::SystemOverloaded,
                    ResourceExhaustedScope::Namespace,
                    "Too many outstanding appends to the task queue",
                );
                return Err(error.into());
            }
        }
        let result = tokio::select! {
            biased;
            result = written => result.unwrap_or_else(|_| Err(StoreError::shutting_down())),
            () = core.stop.cancelled() => return Err(StoreError::shutting_down()),
        };
        defs::TASK_WRITE_LATENCY_PER_TASK_QUEUE
            .with(&core.metrics)
            .record(core.time.since(start));
        result
    }
}

pub(super) struct Writer {
    manager: Arc<BacklogManager>,
    receiver: mpsc::Receiver<Append>,
    /// The task IDs that are left.
    block: TaskIdBlock,
    /// `None` without fairness.
    passes: Option<Passes>,
}

/// Assigns passes.
struct Passes {
    new_counter: CounterFactory,
    /// For each subqueue with tasks that were written.
    counters: BTreeMap<usize, Box<dyn Counter>>,
    dither_seed: RandomState,
    /// When to store the most frequent keys.
    next_update: i64,
    has_key_count: bool,
}

/// Lets the ack levels move again after a write, also if the write is given up.
struct Pinned {
    readers: Vec<Arc<FairReader>>,
    has_failed: bool,
}

impl Drop for Pinned {
    fn drop(&mut self) {
        for reader in &self.readers {
            reader.unpin_ack_level(self.has_failed);
        }
    }
}

impl Writer {
    pub fn new(manager: Arc<BacklogManager>, receiver: mpsc::Receiver<Append>) -> Self {
        let passes = manager.new_counter.clone().map(|new_counter| Passes {
            new_counter,
            counters: BTreeMap::new(),
            dither_seed: RandomState::new(),
            next_update: 0,
            has_key_count: false,
        });
        Self {
            manager,
            receiver,
            block: TaskIdBlock { start: 1, end: 0 },
            passes,
        }
    }

    pub async fn run(mut self) {
        let core = self.manager.core.clone();
        self.manager.wait_for_turn().await;
        let lease = renew_lease(&core, INITIAL_LEASE_RETRY).await;
        let is_initialized = lease.is_ok();
        if let Ok(lease) = &lease {
            self.set_block(TaskIdBlock::of_range(
                lease.range_id,
                core.config.range_size,
            ));
        }
        self.manager.initialize(lease);
        if !is_initialized {
            return;
        }
        if let Some(passes) = &mut self.passes {
            passes.schedule_update(&core);
        }
        while let Some(Some(first)) = core.stop.run_until_cancelled(self.receiver.recv()).await {
            let mut batch = vec![first];
            while (batch.len() as i64) < core.config.max_task_batch_size()
                && let Ok(append) = self.receiver.try_recv()
            {
                batch.push(append);
            }
            let (tasks, done): (Vec<_>, Vec<_>) = batch
                .into_iter()
                .map(|append| ((append.task, append.subqueue), append.done))
                .unzip();
            let result = self.write(tasks).await;
            self.set_block(self.block);
            for done in done {
                // Who waited may have given up.
                let _ = done.send(result.clone());
            }
            if let Some(passes) = &mut self.passes {
                passes.maybe_update(&self.manager);
            }
        }
        if self.passes.is_some_and(|passes| passes.has_key_count) {
            // So that no stale value remains.
            record_key_count(&core, 0);
        }
    }

    fn set_block(&mut self, block: TaskIdBlock) {
        self.block = block;
        *lock(&self.manager.appends.block) = block;
    }

    async fn write(&mut self, tasks: Vec<(TaskInfo, usize)>) -> Result<()> {
        let mut new = Vec::with_capacity(tasks.len());
        for (task, subqueue) in tasks {
            let task = AllocatedTaskInfo {
                data: Some(task),
                task_id: self.next_id().await?,
                ..Default::default()
            };
            new.push((task, subqueue));
        }
        let core = &self.manager.core;
        let result = match &mut self.passes {
            None => write_fifo(&self.manager, new).await,
            Some(passes) => passes.write(&self.manager, new).await,
        };
        if let Err(error) = &result {
            // That is expected when the queue stops during a write.
            if !error.is_canceled() {
                core.log_failure("create-task", error);
            }
            core.signal_if_fatal(error);
        }
        result
    }

    async fn next_id(&mut self) -> Result<i64> {
        if self.block.is_empty() {
            let core = &self.manager.core;
            if core.db.block().end != self.block.end {
                let message = "previous block end is not equal to current block";
                return Err(Error::unknown(message).into());
            }
            let lease = renew_lease(core, PERSISTENCE_RETRY).await;
            let lease = lease.map_err(|error| {
                if core.signal_if_fatal(&error) {
                    StoreError::shutting_down()
                } else {
                    error
                }
            })?;
            self.block = TaskIdBlock::of_range(lease.range_id, core.config.range_size);
        }
        let id = self.block.start;
        self.block.start += 1;
        Ok(id)
    }
}

async fn renew_lease(core: &Core, policy: Exponential) -> Result<Lease> {
    let requests = defs::LEASE_REQUEST_PER_TASK_QUEUE_COUNTER.with(&core.metrics);
    requests.record(1);
    let renewal = retry(policy, StoreError::is_transient, None, || {
        core.db.renew_lease()
    });
    let result = core.until_stopped(renewal).await;
    if result.is_err() {
        defs::LEASE_FAILURE_PER_TASK_QUEUE_COUNTER
            .with(&core.metrics)
            .record(1);
    }
    result
}

fn new_tasks(tasks: Vec<(AllocatedTaskInfo, usize)>) -> Vec<NewTask> {
    let tasks = tasks.into_iter().map(|(task, subqueue)| NewTask {
        task: Arc::new(task),
        subqueue,
    });
    tasks.collect()
}

async fn write_fifo(
    manager: &BacklogManager,
    tasks: Vec<(AllocatedTaskInfo, usize)>,
) -> Result<()> {
    let core = &manager.core;
    let creation = core.db.create_tasks(new_tasks(tasks));
    let created = core.until_stopped(creation).await?;
    let readers = manager.readers();
    for (subqueue, created) in created {
        if let Some(Reader::Fifo(reader)) = readers.get(subqueue) {
            reader.on_created(created).await;
        }
    }
    Ok(())
}

impl Passes {
    async fn write(
        &mut self,
        manager: &BacklogManager,
        mut tasks: Vec<(AllocatedTaskInfo, usize)>,
    ) -> Result<()> {
        let core = &manager.core;
        let readers = manager.readers().into_iter().filter_map(|reader| {
            let Reader::Fair(reader) = reader else {
                return None;
            };
            Some(reader)
        });
        let mut pinned = Pinned {
            readers: readers.collect(),
            // Until the write has succeeded.
            has_failed: true,
        };
        let levels = pinned.readers.iter().map(|reader| reader.pin_ack_level());
        let bases: Vec<i64> = levels.map(|level| level.pass).collect();
        self.assign(core, &bases, &mut tasks);

        let creation = core.db.create_tasks(new_tasks(tasks));
        let created = core.until_stopped(creation).await?;
        for (subqueue, created) in created {
            if let Some(reader) = pinned.readers.get(subqueue) {
                reader.merge(created.tasks, MergeMode::Write).await;
            }
        }
        pinned.has_failed = false;
        Ok(())
    }

    fn assign(&mut self, core: &Core, bases: &[i64], tasks: &mut [(AllocatedTaskInfo, usize)]) {
        let overrides = core.host.fairness_weights();
        let dither = core.config.fairness_pass_dither();
        for (task, subqueue) in tasks {
            let priority = task.data.as_ref().and_then(|data| data.priority.as_ref());
            let key = priority.map_or("", |priority| &priority.fairness_key);
            let inc = stride(effective_weight(&overrides, priority));
            let mut base = bases.get(*subqueue).copied().unwrap_or(0);
            if dither {
                base = dither_pass(&self.dither_seed, key, base, inc);
            }
            let counter = self.counters.entry(*subqueue).or_insert_with(|| {
                let mut counter = (self.new_counter)();
                for entry in core.db.top_keys(*subqueue) {
                    counter.get_pass(&entry.key, entry.count, 0);
                }
                counter
            });
            let pass = counter.get_pass(key, base, inc);
            if pass < base {
                tracing::error!(pass, base, "counter returned pass below base");
            }
            task.task_pass = pass;
        }
    }

    fn schedule_update(&mut self, core: &Core) {
        let interval = jitter(core.config.update_ack_interval(), 0.1);
        self.next_update = unix_nanos(&*core.time).saturating_add(interval.as_nanos());
    }

    /// Now and then stores the most frequent keys, for the next owner, and estimates the number of
    /// keys. The counters change only with writes, so it is enough to call this after them.
    fn maybe_update(&mut self, manager: &BacklogManager) {
        let core = &manager.core;
        if unix_nanos(&*core.time) < self.next_update {
            return;
        }
        let mut counts = BTreeMap::new();
        for (subqueue, counter) in &self.counters {
            core.db.set_top_keys(*subqueue, counter.top_k());
            counts.insert(*subqueue, counter.estimate_distinct_keys() as i64);
        }
        // The subqueues may have the same keys, so this is a lower bound.
        if let Some(count) = counts.values().max() {
            record_key_count(core, *count);
            self.has_key_count = true;
        }
        *lock(&manager.appends.key_counts) = counts;
        self.schedule_update(core);
    }
}

fn record_key_count(core: &Core, count: i64) {
    if core.db.has_own_gauges() {
        defs::FAIRNESS_KEY_COUNT_ESTIMATE
            .with(&core.metrics)
            .record(count as f64);
    }
}
