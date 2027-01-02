//! Shard-owned queue readers. The host owns the shared schedulers and category executors.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration as Interval;

use async_trait::async_trait;
use futures_util::FutureExt;
use temporal_common::backoff::{Exponential, RetryPolicy, jitter};
use temporal_common::headers::{CallerInfo, scope};
use temporal_namespace::{CallbackId, Registry};
use tokio::sync::Notify;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

use super::{Executable, Monitor, Property, Queue, QueueContext, TaskError};
use crate::error::Result;
use crate::scheduler::{self, Priority};
use crate::shard::{Engine, EngineFactory, ShardContext, TaskMap};
use crate::tasks::{Category, Task, TaskKind, TaskState};
use crate::time::{Duration, Time, add, sub};

/// Fresh per category and shard. The rescheduler belongs to this queue alone.
pub struct QueueOptions {
    pub context: Arc<QueueContext>,
    pub monitor: Arc<Monitor>,
    pub batch_size: std::num::NonZeroU16,
    pub max_pending: std::num::NonZeroU32,
    pub poll_interval: Interval,
    pub checkpoint_interval: Property<Duration>,
    /// From 0 to 1.
    pub checkpoint_jitter: Property<f64>,
    /// Larger predicates become universal. Zero means no limit.
    pub max_predicate_size: Property<i64>,
    /// See [`SliceContext::max_pending_keys`](super::SliceContext::max_pending_keys).
    pub max_pending_keys: Property<i64>,
    /// Rows per statement when finished tasks are deleted. Zero means no limit.
    pub range_complete_batch_size: Property<i64>,
    pub range_complete_timeout: Property<Duration>,
    /// Only for scheduled queues: a new owner deletes everything below the stored state.
    pub range_complete_below_persisted_state: Property<bool>,
    /// The form of the stored state. Old servers cannot read the compact one.
    pub compact: Property<bool>,
}

/// Supply only categories with an executor. Replication has a separate processing path. Memory
/// timers never have a reader: their tasks come from [`Engine::notify_new_tasks`].
pub struct QueueEngineFactory<F>(pub F);

struct QueueEngine {
    wakes: BTreeMap<Category, Arc<Notify>>,
    memory: Option<Arc<QueueContext>>,
    stopped: CancellationToken,
    workers: TaskTracker,
    namespaces: Arc<Registry>,
    failover: CallbackId,
}

#[async_trait]
impl<F> EngineFactory for QueueEngineFactory<F>
where
    F: Fn(&Arc<dyn ShardContext>) -> BTreeMap<Category, QueueOptions> + Send + Sync,
{
    async fn create_engine(&self, shard: Arc<dyn ShardContext>) -> Arc<dyn Engine> {
        let queues = (self.0)(&shard);
        let services = shard.services();
        let namespaces = services.namespaces.clone();
        let mut engine = QueueEngine {
            wakes: BTreeMap::new(),
            memory: None,
            stopped: CancellationToken::new(),
            workers: TaskTracker::new(),
            failover: on_failover(&namespaces, &shard, &queues),
            namespaces,
        };
        for (category, options) in queues {
            if category == Category::MEMORY_TIMER {
                engine.memory = Some(options.context);
                continue;
            }
            let wake = Arc::new(Notify::new());
            engine.wakes.insert(category, wake.clone());
            let shard = shard.clone();
            let options = Arc::new(options);
            let stopped = engine.stopped.clone();
            engine.workers.spawn(async move {
                // M3 creates us before acquisition. Only notify_all_queues makes
                // the high watermark safe to read.
                tokio::select! {
                    _ = stopped.cancelled() => return,
                    _ = wake.notified() => {}
                }
                options.context.rescheduler.start();
                let work = process(shard, category, options.clone(), &wake);
                tokio::select! {
                    _ = stopped.cancelled() => {},
                    result = work => if let Err(error) = result {
                        tracing::error!(?category, %error, "Cannot restore history queue");
                    }
                }
                options.context.rescheduler.stop().await;
                options.monitor.close();
            });
        }
        engine.workers.close();
        Arc::new(engine)
    }
}

#[async_trait]
impl Engine for QueueEngine {
    fn notify_new_tasks(&self, tasks: &TaskMap) {
        for (category, tasks) in tasks {
            if *category == Category::MEMORY_TIMER {
                for task in tasks {
                    // The wake-up of all queues after the acquisition has nothing to run here.
                    if !matches!(task.kind, TaskKind::Fake { .. }) {
                        self.wait_in_memory(task.clone());
                    }
                }
            } else if let Some(wake) = self.wakes.get(category) {
                wake.notify_one();
            }
        }
    }

    async fn stop(&self) {
        self.stopped.cancel();
        self.workers.wait().await;
        self.namespaces.unregister_callback(self.failover);
    }
}

/// Tasks that waited for another cluster run at once when their namespace becomes active here
/// (`registerNamespaceStateChangeCallback`).
fn on_failover(
    namespaces: &Registry,
    shard: &Arc<dyn ShardContext>,
    queues: &BTreeMap<Category, QueueOptions>,
) -> CallbackId {
    let clusters = &shard.services().clusters;
    let current_cluster = clusters.current_cluster_name().to_owned();
    let global = clusters.is_global_namespace_enabled();
    let shard = Arc::downgrade(shard);
    let reschedulers: Vec<_> = queues
        .values()
        .map(|options| options.context.rescheduler.clone())
        .collect();
    namespaces.register_callback("history queues", move |namespace, deleted| {
        // Registration replays cached namespaces before acquisition. The
        // shard resolves pending watermarks once its task range is known.
        if global && let Some(shard) = shard.upgrade() {
            shard.update_handover_namespace(namespace, deleted);
        }
        if !deleted && namespace.is_replicated() && namespace.is_active_in(&current_cluster) {
            for rescheduler in &reschedulers {
                rescheduler.reschedule_namespace(namespace.id());
            }
        }
    })
}

impl QueueEngine {
    fn wait_in_memory(&self, task: Task) {
        let Some(ctx) = self.memory.clone() else {
            tracing::error!(task_type = ?task.task_type(), "No queue for a memory timer");
            return;
        };
        let stopped = self.stopped.clone();
        self.workers.spawn(async move {
            let delay = sub(task.visibility_time, ctx.time.now());
            tokio::select! {
                () = stopped.cancelled() => return,
                () = tokio::time::sleep(delay.to_std()) => {}
            }
            let task = MemoryTask::new(task, ctx.clone());
            // There is no second try, like in Go: almost any error drops the workflow from the
            // cache, and its speculative workflow task with it.
            if !task.is_cancelled() && !ctx.scheduler.try_submit(task.clone()) {
                tracing::warn!(
                    task_type = ?task.task.task_type(),
                    "No room for a memory timer, the task is dropped"
                );
            }
        });
    }
}

/// Runs once, whatever the result.
struct MemoryTask {
    task: Task,
    context: Arc<QueueContext>,
    priority: Priority,
    state: Mutex<TaskState>,
    scheduled_time: Mutex<Time>,
}

impl MemoryTask {
    fn new(task: Task, context: Arc<QueueContext>) -> Arc<Self> {
        Arc::new(Self {
            task,
            priority: Priority::High,
            state: Mutex::new(TaskState::Pending),
            scheduled_time: Mutex::new(context.time.now()),
            context,
        })
    }

    /// Cancelled by the workflow, for example because the workflow task completed.
    fn is_cancelled(&self) -> bool {
        match &self.task.kind {
            TaskKind::WorkflowTaskTimeout(timer) => timer.cancel.is_cancelled(),
            TaskKind::ChasmMemoryTimer { cancel, .. } => cancel.is_cancelled(),
            _ => false,
        }
    }

    fn end(&self, state: TaskState) {
        let mut current = lock(&self.state);
        if *current == TaskState::Pending {
            *current = state;
        }
    }
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

#[async_trait]
impl scheduler::Task for MemoryTask {
    type Error = TaskError;

    async fn execute(&self) -> std::result::Result<(), TaskError> {
        if self.is_cancelled() || self.state() != TaskState::Pending {
            return Ok(());
        }
        let namespace_id = &self.task.workflow_key.namespace_id;
        let namespace = self.context.namespaces.by_id(namespace_id).await;
        let name = namespace.as_ref().map_or("", |n| n.name());
        let caller = CallerInfo::background(name, self.priority.caller_type());
        scope::background(caller, self.context.executor.execute(self))
            .await
            .result
    }

    fn handle_error(&self, err: TaskError) -> std::result::Result<(), TaskError> {
        if err.ends_task() { Ok(()) } else { Err(err) }
    }

    fn abort(&self) {
        self.end(TaskState::Aborted);
    }

    fn ack(&self) {
        self.end(TaskState::Acked);
    }

    fn nack(&self, error: TaskError) {
        tracing::error!(
            %error,
            task_type = ?self.task.task_type(),
            "wf-namespace-id" = %self.task.workflow_key.namespace_id,
            "wf-id" = %self.task.workflow_key.workflow_id,
            "wf-run-id" = %self.task.workflow_key.run_id,
            "Memory timer failed, it is not retried"
        );
        self.end(TaskState::Nacked);
    }

    fn reschedule(&self) {
        self.end(TaskState::Aborted);
    }
}

impl Executable for MemoryTask {
    fn task(&self) -> &Task {
        &self.task
    }

    fn state(&self) -> TaskState {
        *lock(&self.state)
    }

    fn cancel(&self) {
        self.end(TaskState::Cancelled);
    }

    fn attempt(&self) -> i64 {
        1
    }

    fn priority(&self) -> Priority {
        self.priority
    }

    fn scheduled_time(&self) -> Time {
        *lock(&self.scheduled_time)
    }

    fn set_scheduled_time(&self, time: Time) {
        *lock(&self.scheduled_time) = time;
    }

    fn set_throttle_admitted(&self, _: bool) {}
}

impl Drop for QueueEngine {
    fn drop(&mut self) {
        self.stopped.cancel();
    }
}

fn submit(ctx: &QueueContext, task: Arc<dyn Executable>) {
    let now = ctx.time.now();
    let fire = add(task.task().key().fire_time, Duration::MILLISECOND);
    if now < fire {
        ctx.rescheduler.add(task, fire, None);
    } else {
        task.set_scheduled_time(now);
        if !ctx.scheduler.try_submit(task.clone()) {
            task.reschedule();
        }
    }
}

// Match queueBase.resetCheckpointTimer, including downward jitter on write failures.
const CHECKPOINT_RETRY: Exponential = Exponential::new(Duration::from_millis(100))
    .maximum(Duration::from_secs(5))
    .expiration(Duration::ZERO);

#[cfg(test)]
mod tests;

async fn process(
    shard: Arc<dyn ShardContext>,
    category: Category,
    options: Arc<QueueOptions>,
    wake: &Notify,
) -> Result<()> {
    let ctx = &options.context;
    let mut queue = Queue::restore(shard.clone(), category, options.clone())?;
    let poll = options.poll_interval.max(Interval::from_millis(1));
    let until_checkpoint = || {
        jitter(
            (options.checkpoint_interval)(),
            (options.checkpoint_jitter)(),
        )
        .to_std()
    };
    let mut last_checkpoint = Instant::now();
    let mut next_checkpoint = last_checkpoint + until_checkpoint();
    let mut failures = 0_u32;
    let mut new_range = true;
    loop {
        if new_range {
            queue.process_new_range(shard.queue_exclusive_high_read_watermark(category));
        }
        let succeeded = queue.read(|task| submit(ctx, task)).await;

        // Finished tasks count as pending until a checkpoint, so a full queue cannot wait for it.
        // In Go an alert of the monitor does this.
        let mut due = next_checkpoint;
        if queue.is_full() {
            due = due.min(last_checkpoint + poll);
        }
        if Instant::now() >= due {
            let result = queue.checkpoint().await;
            last_checkpoint = Instant::now();
            next_checkpoint = last_checkpoint;
            if let Err(error) = result {
                tracing::warn!(?category, %error, "History queue checkpoint failed");
                failures = failures.saturating_add(1);
                next_checkpoint += CHECKPOINT_RETRY
                    .next_delay(Duration::ZERO, failures, &())
                    .expect("checkpoint retries never expire")
                    .to_std();
            } else {
                next_checkpoint += until_checkpoint();
                failures = 0;
            }
        }

        if succeeded && queue.more_tasks() && !queue.is_full() {
            new_range = wake.notified().now_or_never().is_some();
            tokio::task::yield_now().await;
        } else {
            let until = next_checkpoint.min(Instant::now() + poll);
            tokio::select! {
                _ = wake.notified() => {},
                _ = tokio::time::sleep_until(until) => {},
            }
            new_range = true;
        }
    }
}
