//! Shard-owned queue readers. The host owns the shared schedulers and category executors.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration as Interval;

use async_trait::async_trait;
use temporal_common::headers::{CallerInfo, scope};
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

use super::convert::{self, QueueState};
use super::{
    DEFAULT_READER_ID, Executable, Grouper, Monitor, QueueContext, Range, Reader, Scope,
    ShardTaskSource, SliceContext, TaskError,
};
use crate::error::Result;
use crate::scheduler::{self, Priority};
use crate::shard::{Engine, EngineFactory, ShardContext, TaskMap};
use crate::tasks::{Category, Key, Task, TaskKind, TaskState, predicates::Predicate};
use crate::time::{Duration, Time, add, sub};

/// Fresh per category and shard. The rescheduler belongs to this queue alone.
pub struct QueueOptions {
    pub context: Arc<QueueContext>,
    pub monitor: Arc<Monitor>,
    pub batch_size: std::num::NonZeroU16,
    pub max_pending: std::num::NonZeroU32,
    pub poll_interval: Interval,
    pub compact: bool,
}

/// Supply only categories with an executor. Replication has a separate processing path. Memory
/// timers never have a reader: their tasks come from [`Engine::notify_new_tasks`].
pub struct QueueEngineFactory<F>(pub F);

struct QueueEngine {
    wakes: BTreeMap<Category, Arc<Notify>>,
    memory: Option<Arc<QueueContext>>,
    stopped: CancellationToken,
    workers: TaskTracker,
}

#[async_trait]
impl<F> EngineFactory for QueueEngineFactory<F>
where
    F: Fn(&Arc<dyn ShardContext>) -> BTreeMap<Category, QueueOptions> + Send + Sync,
{
    async fn create_engine(&self, shard: Arc<dyn ShardContext>) -> Arc<dyn Engine> {
        let mut engine = QueueEngine {
            wakes: BTreeMap::new(),
            memory: None,
            stopped: CancellationToken::new(),
            workers: TaskTracker::new(),
        };
        for (category, options) in (self.0)(&shard) {
            if category == Category::MEMORY_TIMER {
                engine.memory = Some(options.context);
                continue;
            }
            let wake = Arc::new(Notify::new());
            engine.wakes.insert(category, wake.clone());
            let shard = shard.clone();
            let stopped = engine.stopped.clone();
            engine.workers.spawn(async move {
                // M3 creates us before acquisition. Only notify_all_queues makes
                // the high watermark safe to read.
                tokio::select! {
                    _ = stopped.cancelled() => return,
                    _ = wake.notified() => {}
                }
                options.context.rescheduler.start();
                let work = process(shard, category, &options, &wake);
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
    }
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

async fn process(
    shard: Arc<dyn ShardContext>,
    category: Category,
    options: &QueueOptions,
    wake: &Notify,
) -> Result<()> {
    let ctx = &options.context;
    let batch = options.batch_size.get();
    let slices = Arc::new(SliceContext {
        source: Arc::new(ShardTaskSource {
            shard: shard.clone(),
            category,
            batch_size: i32::from(batch),
        }),
        factory: Arc::new(ctx.clone()),
        monitor: options.monitor.clone(),
        grouper: if category == Category::OUTBOUND {
            Grouper::Outbound
        } else {
            Grouper::Namespace
        },
        max_predicate_size: Arc::new(|| 0),
        max_pending_keys: Arc::new(|| 0),
        metrics: ctx.metrics.clone(),
    });
    let mut high = Key::MIN;
    let mut readers = BTreeMap::new();
    if let Some(saved) = shard.queue_state(category) {
        let (state, _) = convert::from_proto(&saved)?;
        high = state.exclusive_reader_high_watermark;
        for (id, scopes) in state.reader_scopes {
            readers.insert(id, Reader::new(id, slices.clone(), scopes));
        }
    }
    let mut completed = 0;
    let interval = options.poll_interval.max(Interval::from_millis(1));
    loop {
        let next = shard.queue_exclusive_high_read_watermark(category);
        if next > high {
            let scope = Scope::new(Range::new(high, next), Predicate::Universal);
            readers
                .entry(DEFAULT_READER_ID)
                .or_insert_with(|| Reader::new(DEFAULT_READER_ID, slices.clone(), Vec::new()))
                .append(scope);
            high = next;
        }
        let mut more = false;
        for reader in readers.values_mut() {
            match reader
                .read(
                    usize::from(batch),
                    i64::from(options.max_pending.get()),
                    |task| submit(ctx, task),
                )
                .await
            {
                Ok(again) => more |= again,
                Err(error) => tracing::warn!(?category, %error, "History queue read failed"),
            }
            completed += reader.shrink();
        }
        let state = QueueState {
            reader_scopes: readers
                .iter()
                .map(|(&id, reader)| (id, reader.scopes()))
                .filter(|(_, scopes)| !scopes.is_empty())
                .collect(),
            exclusive_reader_high_watermark: high,
        };
        match shard
            .set_queue_state(
                category,
                completed,
                convert::to_proto(&state, options.compact),
            )
            .await
        {
            Ok(()) => completed = 0,
            Err(error) => tracing::warn!(?category, %error, "History queue checkpoint failed"),
        }
        if more {
            tokio::task::yield_now().await;
        } else {
            tokio::select! {
                _ = wake.notified() => {},
                _ = tokio::time::sleep(interval) => {},
            }
        }
    }
}
