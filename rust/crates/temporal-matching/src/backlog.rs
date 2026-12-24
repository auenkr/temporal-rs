//! The tasks of a physical queue that wait in the database. Port of `pri_backlog_manager.go` and
//! `fair_backlog_manager.go`.
//!
//! A backlog has a subqueue for each priority. One writer adds tasks, and a reader for each
//! subqueue loads them for the matcher. With fairness the order within a subqueue depends on
//! fairness keys, otherwise it is that of the task IDs.
//!
//! Locks are taken in this order: the list of subqueues, a reader, the slot of a task, the state of
//! the database or of the matcher. None is held during a request, except for the one that lets
//! writes to the database take turns.

mod core;
mod db;
mod fair_reader;
mod feeder;
mod fifo_reader;
pub mod store;
mod writer;

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use temporal_common::backoff::{jitter, retry};
use temporal_common::headers::CallerInfo;
use temporal_common::metrics::Handler;
use temporal_proto::temporal::api::taskqueue::v1::{TaskIdBlock, TaskQueueStats, TaskQueueStatus};
use temporal_proto::temporal::server::api::persistence::v1::{
    AllocatedTaskInfo, PartitionScaleState, SubqueueInfo, TaskInfo,
};
use temporal_proto::temporal::server::api::taskqueue::v1::InternalTaskQueueStatus;
use tokio::sync::{mpsc, watch};
use tokio::time::timeout;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

use self::core::{Core, PERSISTENCE_RETRY};
use self::db::{Db, IO_TIMEOUT, Lease};
use self::fair_reader::FairReader;
use self::fifo_reader::FifoReader;
use self::store::{Result, StoreError, TaskStore};
use self::writer::{Append, Appends, Writer};
use crate::clock::{NANOS_PER_SECOND, TimeSource, unix_nanos};
use crate::config::QueueConfig;
use crate::counter::Counter;
use crate::error::{Error, ErrorKind};
use crate::fair_level::FairLevel;
use crate::fairness::WeightOverrides;
use crate::lease_turns::{LeaseTurn, LeaseTurns};
use crate::lock;
use crate::queue_key::QueueKey;
use crate::task::Task;
use crate::unload::UnloadCause;

/// Makes the counter for a subqueue, which finds the next pass of each fairness key.
pub type CounterFactory = Arc<dyn Fn() -> Box<dyn Counter> + Send + Sync>;

/// The physical queue of a backlog.
#[async_trait]
pub trait BacklogHost: Send + Sync {
    /// Asks to unload the queue. May be called more than once, and must not wait for the backlog.
    fn unload(&self, cause: UnloadCause);

    /// Called for the unversioned queue of a root partition before the backlog is initialized, with
    /// the state that was stored.
    fn start_scale_manager(&self, state: Option<PartitionScaleState>, is_draining: bool);

    /// The tables with, or without, fairness may have tasks, which have to be dispatched first.
    fn set_up_draining(&self);

    /// This backlog, which is only drained, is empty.
    fn finished_draining(&self);

    /// Adds a task to the matcher of this queue, or of the one where it belongs now. After an error
    /// the task is offered again or dropped.
    async fn add_spooled_task(&self, task: Task) -> crate::error::Result<()>;

    /// Asks history to unbind the workflow of a task from the worker of a session.
    async fn unbind_session(&self, task: &AllocatedTaskInfo) -> crate::error::Result<()>;

    /// Replace the weights of fairness keys in tasks.
    fn fairness_weights(&self) -> Arc<WeightOverrides>;
}

/// What a backlog needs.
pub struct BacklogParts {
    pub config: Arc<QueueConfig>,
    pub queue: QueueKey,
    /// Whether to only dispatch the tasks that are there, because new ones go to the other tables.
    pub is_draining: bool,
    /// Set for fairness. The store must be the one for fairness then.
    pub new_counter: Option<CounterFactory>,
    pub store: Arc<dyn TaskStore>,
    pub host: Arc<dyn BacklogHost>,
    /// With the tags of the queue.
    pub metrics: Handler,
    pub time: Arc<dyn TimeSource>,
    /// Of this node.
    pub lease_turns: Arc<LeaseTurns>,
    /// Canceled when the queue closes, after [`BacklogManager::stop`].
    pub stop: CancellationToken,
    /// Runs the background jobs.
    pub tasks: TaskTracker,
    /// Who calls other nodes in background jobs.
    pub caller: CallerInfo,
}

pub struct BacklogManager {
    core: Arc<Core>,
    new_counter: Option<CounterFactory>,
    appends: Appends,
    /// For the writer, until it is started.
    receiver: Mutex<Option<mpsc::Receiver<Append>>>,
    subqueues: Mutex<Subqueues>,
    /// Held while a subqueue is added.
    allocation: tokio::sync::Mutex<()>,
    initialized: watch::Sender<Option<Result<()>>>,
    lease_turns: Arc<LeaseTurns>,
    turn: Mutex<TurnState>,
}

/// Whether this backlog may use the metadata of its queue, see [`LeaseTurns`].
#[derive(Default)]
enum TurnState {
    #[default]
    Waiting,
    /// Until the last update.
    Taken(#[allow(dead_code)] LeaseTurn),
    Stopped,
}

#[derive(Default)]
struct Subqueues {
    readers: Vec<Reader>,
    /// The priority key of each reader.
    priorities: Vec<i32>,
    by_priority: BTreeMap<i32, usize>,
}

#[derive(Clone)]
enum Reader {
    Fifo(Arc<FifoReader>),
    Fair(Arc<FairReader>),
}

impl Reader {
    fn loaded(&self) -> i64 {
        match self {
            Self::Fifo(reader) => reader.loaded(),
            Self::Fair(reader) => reader.loaded(),
        }
    }

    fn oldest_time(&self) -> Option<i64> {
        match self {
            Self::Fifo(reader) => reader.oldest_time(),
            Self::Fair(reader) => reader.oldest_time(),
        }
    }

    fn is_drained(&self) -> bool {
        match self {
            Self::Fifo(reader) => reader.is_drained(),
            Self::Fair(reader) => reader.is_drained(),
        }
    }

    /// The read level and the ack level. Without fairness the pass is 0.
    fn levels(&self) -> (FairLevel, FairLevel) {
        match self {
            Self::Fifo(reader) => {
                let (read, ack) = reader.levels();
                (FairLevel::new(0, read), FairLevel::new(0, ack))
            }
            Self::Fair(reader) => reader.levels(),
        }
    }
}

impl BacklogManager {
    pub fn new(parts: BacklogParts) -> Arc<Self> {
        let db = Db::new(
            parts.config.clone(),
            parts.queue,
            parts.is_draining,
            parts.new_counter.is_some(),
            parts.store,
            parts.metrics.clone(),
            parts.time.clone(),
        );
        Arc::new_cyclic(|manager| {
            let core = Core {
                config: parts.config,
                db,
                host: parts.host,
                metrics: parts.metrics,
                time: parts.time,
                is_draining: parts.is_draining,
                stop: parts.stop,
                tasks: parts.tasks,
                caller: parts.caller,
                skip_final_update: AtomicBool::new(false),
                manager: manager.clone(),
            };
            let (appends, receiver) = Appends::new(&core);
            Self {
                core: Arc::new(core),
                new_counter: parts.new_counter,
                appends,
                receiver: Mutex::new(Some(receiver)),
                subqueues: Mutex::default(),
                allocation: tokio::sync::Mutex::default(),
                initialized: watch::Sender::new(None),
                lease_turns: parts.lease_turns,
                turn: Mutex::default(),
            }
        })
    }

    /// Gets the lease in the background, and then starts to load tasks.
    pub fn start(self: &Arc<Self>) {
        if let Some(receiver) = lock(&self.receiver).take() {
            let writer = Writer::new(self.clone(), receiver);
            self.core.spawn(writer.run());
        }
    }

    /// Writes the metadata a last time, unless another node has the lease or it may be wrong. Has
    /// to be called before the `stop` token is canceled, which ends the background jobs.
    pub async fn stop(&self) {
        self.save().await;
        // From now on this node can load the queue again.
        *lock(&self.turn) = TurnState::Stopped;
    }

    /// Waits until a predecessor on this node has saved its state. Without that the queue still
    /// works, so there is a limit.
    async fn wait_for_turn(&self) {
        let db = &self.core.db;
        let taking = timeout(IO_TIMEOUT, self.lease_turns.take(db.queue(), db.is_fair));
        let turn = match self.core.stop.run_until_cancelled(taking).await {
            None => return,
            Some(Ok(turn)) => turn,
            Some(Err(_)) => {
                let queue = db.queue().persistence_name();
                tracing::warn!(
                    queue,
                    "the queue was loaded before its last owner has stopped"
                );
                return;
            }
        };
        let mut state = lock(&self.turn);
        if matches!(*state, TurnState::Waiting) {
            *state = TurnState::Taken(turn);
        }
    }

    async fn save(&self) {
        let is_initialized = matches!(*self.initialized.borrow(), Some(Ok(())));
        if !is_initialized || self.core.skip_final_update.load(Ordering::SeqCst) {
            return;
        }
        let db = &self.core.db;
        for (subqueue, reader) in self.readers().iter().enumerate() {
            let level = reader.levels().1;
            match reader {
                Reader::Fifo(_) => db.update_ack_level(subqueue, level.id, 0, None),
                Reader::Fair(_) => db.update_fair_ack_level(subqueue, level, 0, None, None),
            }
        }
        if let Err(error) = self.core.until_stopped(db.sync_state()).await {
            tracing::info!(%error, "could not write the state of a task queue that stops");
        }
    }

    /// Sets the gauges of this queue to zero after it has stopped.
    pub fn clear_gauges(&self) {
        self.core.db.emit_gauges(true);
    }

    /// Called by the writer once it has the lease, or cannot get it.
    fn initialize(self: &Arc<Self>, lease: Result<Lease>) {
        let result = lease.map(|lease| {
            let host = &self.core.host;
            let queue = self.core.db.queue();
            let is_default = queue.partition.is_root() && !queue.version.is_versioned();
            // If there is something to drain, that backlog passes on the state, so that both can be
            // merged.
            if is_default && (self.core.is_draining || !lease.other_has_tasks) {
                host.start_scale_manager(lease.scale_state, self.core.is_draining);
            }
            if lease.other_has_tasks {
                host.set_up_draining();
            }
            self.load_subqueues(&lease.subqueues);
            let this = self.clone();
            self.core
                .spawn(async move { this.sync_periodically().await });
        });
        if result.is_err() {
            self.core.abandon(UnloadCause::InitError);
        }
        self.initialized.send_replace(Some(result));
    }

    /// Waits until the queue has the lease. Fails if it cannot get it.
    pub async fn wait_until_initialized(&self) -> Result<()> {
        let mut initialized = self.initialized.subscribe();
        let waiting = async {
            match initialized.wait_for(Option::is_some).await {
                Ok(result) => result.clone().unwrap_or(Ok(())),
                Err(_) => Err(StoreError::shutting_down()),
            }
        };
        self.core.until_stopped(waiting).await
    }

    fn readers(&self) -> Vec<Reader> {
        lock(&self.subqueues).readers.clone()
    }

    /// Starts readers for subqueues that are new. Those that exist never change.
    fn load_subqueues(&self, infos: &[SubqueueInfo]) {
        let mut subqueues = lock(&self.subqueues);
        for (i, info) in infos.iter().enumerate().skip(subqueues.readers.len()) {
            let core = self.core.clone();
            let reader = if core.db.is_fair {
                let level = FairLevel::from_proto(info.fair_ack_level.as_ref());
                let reader = FairReader::new(core, i, level);
                reader.start();
                Reader::Fair(reader)
            } else {
                let reader = FifoReader::new(core, i, info.ack_level);
                reader.start();
                Reader::Fifo(reader)
            };
            let priority = info.key.as_ref().map_or(0, |key| key.priority);
            subqueues.readers.push(reader);
            subqueues.priorities.push(priority);
            subqueues.by_priority.insert(priority, i);
        }
    }

    fn find_subqueue(&self, priority: i32) -> Option<usize> {
        lock(&self.subqueues).by_priority.get(&priority).copied()
    }

    /// The subqueue for a priority, which is added if it does not exist.
    async fn subqueue_for(self: &Arc<Self>, priority: i32) -> usize {
        let priority = self.core.config.clip_priority(priority);
        if let Some(subqueue) = self.find_subqueue(priority) {
            return subqueue;
        }
        // In a job, because the database and the memory would differ if the caller gave up halfway.
        let this = self.clone();
        let job = self
            .core
            .spawn(async move { this.allocate_subqueue(priority).await });
        job.await.unwrap_or(0)
    }

    async fn allocate_subqueue(&self, priority: i32) -> usize {
        let _allocation = self.allocation.lock().await;
        if let Some(subqueue) = self.find_subqueue(priority) {
            return subqueue;
        }
        let allocation = self.core.db.allocate_subqueue(priority);
        match self.core.until_stopped(allocation).await {
            Ok(infos) => self.load_subqueues(&infos),
            Err(error) => {
                // Then the first one is good enough. If the lease is lost, the write fails too.
                self.core.signal_if_fatal(&error);
            }
        }
        self.find_subqueue(priority).unwrap_or(0)
    }

    async fn sync_periodically(&self) {
        let core = &self.core;
        loop {
            let interval = jitter(core.config.update_ack_interval(), 0.1);
            let sleep = core.time.sleep(interval);
            if core.stop.run_until_cancelled(sleep).await.is_none() {
                return;
            }
            if let Err(error) = core.until_stopped(core.db.sync_state()).await {
                core.signal_if_fatal(&error);
            }
            if core.is_draining && self.readers().iter().all(Reader::is_drained) {
                core.host.finished_draining();
                return;
            }
        }
    }

    /// Writes a task. It is written even if the caller stops waiting.
    pub async fn spool_task(self: &Arc<Self>, task: TaskInfo) -> Result<()> {
        let result = self.append(task).await;
        if let Err(error) = &result {
            self.core.signal_if_fatal(error);
        }
        result
    }

    async fn append(self: &Arc<Self>, task: TaskInfo) -> Result<()> {
        if let Err(error) = self.wait_until_initialized().await {
            let has_stopped = self.core.stop.is_cancelled();
            return Err(if has_stopped {
                StoreError::shutting_down()
            } else {
                error
            });
        }
        let priority = task.priority.as_ref().map_or(0, |p| p.priority_key);
        let subqueue = self.subqueue_for(priority).await;
        self.appends.append(&self.core, subqueue, task).await
    }

    /// The workflow whose session the only worker of this queue has, or empty.
    pub fn exclusive_worker_workflow_id(&self) -> String {
        self.core.db.exclusive_worker_workflow_id()
    }

    /// Stores the workflow for good. Fails if there is another one.
    pub async fn assign_exclusive_worker(&self, workflow_id: &str) -> Result<()> {
        // In a job for the same reason as a new subqueue.
        let (core, workflow_id) = (self.core.clone(), workflow_id.to_owned());
        let job = self
            .core
            .spawn(async move { assign_exclusive_worker(&core, &workflow_id).await });
        job.await
            .unwrap_or_else(|_| Err(StoreError::shutting_down()))
    }

    /// Sets whether the other tables may have tasks. It changes even if that cannot be written yet.
    pub async fn set_other_has_tasks(&self, value: bool) -> Result<()> {
        let update = self.core.db.set_other_has_tasks(value);
        self.core.until_stopped(update).await
    }

    pub fn scale_state(&self) -> Option<PartitionScaleState> {
        self.core.db.scale_state()
    }

    /// Changes the state, which is written with the next update.
    pub fn set_scale_state(&self, state: Option<PartitionScaleState>) {
        self.core.db.set_scale_state(state);
    }

    /// Changes and writes the state. It changes even if it cannot be written yet.
    pub async fn update_scale_state(&self, state: Option<PartitionScaleState>) -> Result<()> {
        let update = self.core.db.update_scale_state(state);
        self.core.until_stopped(update).await
    }

    /// The number of tasks in memory.
    pub fn backlog_count_hint(&self) -> i64 {
        self.readers().iter().map(Reader::loaded).sum()
    }

    /// The oldest task in memory of each subqueue, with the priority.
    fn oldest_times(&self) -> Vec<(i32, Option<i64>)> {
        let subqueues = lock(&self.subqueues);
        let priorities = subqueues.priorities.iter().copied();
        let times = subqueues.readers.iter().map(Reader::oldest_time);
        priorities.zip(times).collect()
    }

    /// The size and age of the backlog by priority key.
    pub fn stats_by_priority(&self) -> BTreeMap<i32, TaskQueueStats> {
        let now = unix_nanos(&*self.core.time);
        let subqueues = self.oldest_times().into_iter().zip(self.core.db.counts());
        let mut ages = BTreeMap::<i32, (i64, i64)>::new();
        for ((priority, oldest), subqueue_count) in subqueues {
            let (count, age) = ages.entry(priority).or_default();
            *count += subqueue_count;
            *age = oldest.map_or(*age, |oldest| (now - oldest).max(*age));
        }
        let stats = ages.into_iter().map(|(priority, (count, age))| {
            let stats = TaskQueueStats {
                approximate_backlog_count: count,
                approximate_backlog_age: Some(prost_types::Duration {
                    seconds: age / NANOS_PER_SECOND,
                    nanos: (age % NANOS_PER_SECOND) as i32,
                }),
                ..Default::default()
            };
            (priority, stats)
        });
        stats.collect()
    }

    /// The highest priority with a backlog that is old enough to matter.
    pub fn non_negligible_backlog_priority(&self) -> Option<i32> {
        let negligible = self.core.config.backlog_negligible_age().as_nanos();
        let limit = unix_nanos(&*self.core.time).saturating_sub(negligible);
        let old = self
            .oldest_times()
            .into_iter()
            .filter(|(_, oldest)| oldest.is_some_and(|oldest| oldest <= limit));
        old.map(|(priority, _)| priority).min()
    }

    /// The levels are only those of the first subqueue.
    pub fn status(&self) -> TaskQueueStatus {
        let first = self.readers().first().map(Reader::levels);
        let (read_level, ack_level) = first.unwrap_or_default();
        let block = self.core.db.block();
        TaskQueueStatus {
            read_level: read_level.id,
            ack_level: ack_level.id,
            backlog_count_hint: self.core.db.counts().into_iter().sum(),
            task_id_block: Some(TaskIdBlock {
                start_id: block.start,
                end_id: block.end,
            }),
            ..Default::default()
        }
    }

    /// The state of each subqueue.
    pub fn internal_status(&self) -> Vec<InternalTaskQueueStatus> {
        let block = *lock(&self.appends.block);
        let db = &self.core.db;
        let counts = db.counts();
        let readers = self.readers();
        let statuses = readers.iter().zip(counts).enumerate();
        let statuses = statuses.map(|(subqueue, (reader, count))| {
            let (read_level, ack_level) = reader.levels();
            let status = InternalTaskQueueStatus {
                task_id_block: Some(TaskIdBlock {
                    start_id: block.start,
                    end_id: block.end,
                }),
                loaded_tasks: reader.loaded(),
                approximate_backlog_count: count,
                backlog_drained: reader.is_drained(),
                ..Default::default()
            };
            if db.is_fair {
                let key_counts = lock(&self.appends.key_counts);
                InternalTaskQueueStatus {
                    fair_read_level: read_level.to_proto(),
                    fair_ack_level: ack_level.to_proto(),
                    fair_max_read_level: db.fair_max_read_level(subqueue).to_proto(),
                    fairness_key_count_estimate: key_counts.get(&subqueue).copied().unwrap_or(0),
                    ..status
                }
            } else {
                InternalTaskQueueStatus {
                    read_level: read_level.id,
                    ack_level: ack_level.id,
                    max_read_level: db.max_read_level(subqueue),
                    ..status
                }
            }
        });
        statuses.collect()
    }

    /// Deletes completed tasks a last time, when a backlog that was drained is not loaded again.
    pub async fn final_deletion(&self) {
        if !self.core.is_draining {
            tracing::error!("final deletion of a backlog that is not drained");
            return;
        }
        for reader in self.readers() {
            match reader {
                Reader::Fifo(reader) => reader.final_deletion().await,
                Reader::Fair(reader) => reader.final_deletion().await,
            }
        }
    }
}

async fn assign_exclusive_worker(core: &Core, workflow_id: &str) -> Result<()> {
    let assign = || async {
        let assignment = timeout(IO_TIMEOUT, core.db.assign_exclusive_worker(workflow_id));
        assignment
            .await
            .unwrap_or_else(|_| Err(Error::deadline_exceeded("context deadline exceeded").into()))
    };
    let assignment = retry(PERSISTENCE_RETRY, StoreError::is_transient, None, assign);
    let result = core.until_stopped(assignment).await;
    let Err(error) = &result else {
        return Ok(());
    };
    let is_taken = matches!(
        error,
        StoreError::Other(error) if *error.kind() == ErrorKind::FailedPrecondition
    );
    if !is_taken && !core.signal_if_fatal(error) {
        // It may have been written, so the queue has to be loaded again to find out. The final
        // update would overwrite it.
        core.log_failure("update-task-queue", error);
        core.abandon(UnloadCause::OtherError);
    }
    result
}

#[cfg(test)]
pub(crate) mod tests;
