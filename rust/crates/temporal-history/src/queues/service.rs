//! Shard-owned queue readers. The host owns the shared schedulers and category executors.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration as Interval;

use async_trait::async_trait;
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

use super::convert::{self, QueueState};
use super::{
    DEFAULT_READER_ID, Executable, Grouper, Monitor, QueueContext, Range, Reader, Scope,
    ShardTaskSource, SliceContext,
};
use crate::error::Result;
use crate::shard::{Engine, EngineFactory, ShardContext, TaskMap};
use crate::tasks::{Category, Key, predicates::Predicate};
use crate::time::{Duration, add};

/// Fresh per category and shard. The rescheduler belongs to this queue alone.
pub struct QueueOptions {
    pub context: Arc<QueueContext>,
    pub monitor: Arc<Monitor>,
    pub batch_size: std::num::NonZeroU16,
    pub max_pending: std::num::NonZeroU32,
    pub poll_interval: Interval,
    pub compact: bool,
}

/// Supply only categories with a working executor. Replication and memory timers
/// have separate processing paths.
pub struct QueueEngineFactory<F>(pub F);

struct QueueEngine {
    wakes: BTreeMap<Category, Arc<Notify>>,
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
            stopped: CancellationToken::new(),
            workers: TaskTracker::new(),
        };
        for (category, options) in (self.0)(&shard) {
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
        for category in tasks.keys() {
            if let Some(wake) = self.wakes.get(category) {
                wake.notify_one();
            }
        }
    }

    async fn stop(&self) {
        self.stopped.cancel();
        self.workers.wait().await;
    }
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
