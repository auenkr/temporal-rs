use std::collections::{HashMap, VecDeque};
use std::hash::Hash;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use temporal_common::metrics::{CounterDef, GaugeDef, Handler, defs};
use temporal_common::quotas::RateLimiter;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

use super::{Scheduler, Task, lock, wait_for_tasks};
use crate::queues::Property;
use crate::time::Duration;

const GAUGE_INTERVAL: Duration = Duration::from_secs(10);

/// Work for a [`WorkerPool`].
#[async_trait]
pub trait Runnable: Send {
    async fn run(self: Box<Self>, stopped: &CancellationToken);

    /// The pool has stopped.
    fn abort(self: Box<Self>);
}

/// Read for each submitted task.
#[derive(Clone)]
pub struct PoolOptions {
    /// Workers that run at once.
    pub concurrency: Property<i64>,
    /// Tasks that wait for a worker.
    pub buffer_size: Property<i64>,
}

/// Starts workers when there is work, up to a limit, and buffers the rest.
pub struct WorkerPool(Arc<Pool>);

struct Pool {
    options: PoolOptions,
    metrics: Handler,
    state: Mutex<PoolState>,
    stopped: CancellationToken,
    tracker: TaskTracker,
}

#[derive(Default)]
struct PoolState {
    workers: i64,
    buffer: VecDeque<Box<dyn Runnable>>,
}

impl WorkerPool {
    /// Needs a Tokio runtime.
    pub fn new(options: PoolOptions, metrics: Handler) -> Self {
        let pool = Arc::new(Pool {
            options,
            metrics,
            state: Mutex::default(),
            stopped: CancellationToken::new(),
            tracker: TaskTracker::new(),
        });
        pool.tracker.spawn(pool.clone().record_gauges());
        Self(pool)
    }

    /// Returns whether the pool took the task.
    pub fn try_submit(&self, task: Box<dyn Runnable>) -> bool {
        let pool = &self.0;
        let mut state = lock(&pool.state);
        if pool.stopped.is_cancelled() {
            drop(state);
            task.abort();
            return true;
        }
        if state.workers < (pool.options.concurrency)() {
            state.workers += 1;
            pool.tracker.spawn(pool.clone().work(task));
            return true;
        }
        let accepted = (state.buffer.len() as i64) < (pool.options.buffer_size)();
        if accepted {
            state.buffer.push_back(task);
        }
        drop(state);
        pool.count(if accepted {
            defs::DYNAMIC_WORKER_POOL_SCHEDULER_ENQUEUED_TASKS
        } else {
            defs::DYNAMIC_WORKER_POOL_SCHEDULER_REJECTED_TASKS
        });
        accepted
    }

    /// Aborts the tasks in the buffer.
    pub fn initiate_shutdown(&self) {
        let buffer = {
            let mut state = lock(&self.0.state);
            self.0.stopped.cancel();
            std::mem::take(&mut state.buffer)
        };
        buffer.into_iter().for_each(|task| task.abort());
    }

    /// Waits up to a minute for the tasks that run.
    pub async fn wait_shutdown(&self) {
        wait_for_tasks(&self.0.tracker, "worker pool").await;
    }
}

impl Pool {
    async fn work(self: Arc<Self>, mut task: Box<dyn Runnable>) {
        loop {
            task.run(&self.stopped).await;
            {
                let mut state = lock(&self.state);
                let Some(next) = state.buffer.pop_front() else {
                    state.workers -= 1;
                    return;
                };
                task = next;
            }
            self.count(defs::DYNAMIC_WORKER_POOL_SCHEDULER_DEQUEUED_TASKS);
        }
    }

    async fn record_gauges(self: Arc<Self>) {
        loop {
            tokio::select! {
                () = self.stopped.cancelled() => return,
                () = tokio::time::sleep(GAUGE_INTERVAL.to_std()) => {}
            }
            let (buffered, workers) = {
                let state = lock(&self.state);
                (state.buffer.len(), state.workers)
            };
            let record = |metric: GaugeDef, value| metric.with(&self.metrics).record(value);
            record(
                defs::DYNAMIC_WORKER_POOL_SCHEDULER_BUFFER_SIZE,
                buffered as f64,
            );
            record(
                defs::DYNAMIC_WORKER_POOL_SCHEDULER_ACTIVE_WORKERS,
                workers as f64,
            );
        }
    }

    fn count(&self, metric: CounterDef) {
        metric.with(&self.metrics).record(1);
    }
}

/// Executes a task once, when a rate limiter lets it.
pub struct RateLimitedTask<T: ?Sized> {
    pub task: Arc<T>,
    pub limiter: Arc<dyn RateLimiter>,
    pub metrics: Handler,
}

#[async_trait]
impl<T: Task + ?Sized> Runnable for RateLimitedTask<T> {
    async fn run(self: Box<Self>, stopped: &CancellationToken) {
        let task = &self.task;
        let start = Instant::now();
        let waited = tokio::select! {
            biased;
            () = stopped.cancelled() => false,
            result = self.limiter.wait_n(1, None) => result.is_ok(),
        };
        if !waited {
            task.abort();
            return;
        }
        defs::RATE_LIMITED_TASK_RUNNABLE_WAIT_TIME
            .with(&self.metrics)
            .record(start.elapsed().into());
        let result = match task.execute().await {
            Ok(()) => Ok(()),
            Err(err) => task.handle_error(err),
        };
        match result {
            Ok(()) => task.ack(),
            Err(_) if stopped.is_cancelled() => task.abort(),
            Err(err) => task.nack(err),
        }
    }

    fn abort(self: Box<Self>) {
        self.task.abort();
    }
}

/// Runs the tasks of each group on a pool of its own.
pub struct GroupByScheduler<T: ?Sized, K> {
    key: Box<dyn Fn(&T) -> K + Send + Sync>,
    runnable: Box<dyn Fn(Arc<T>) -> Box<dyn Runnable> + Send + Sync>,
    pool: Box<dyn Fn(&K) -> WorkerPool + Send + Sync>,
    groups: Mutex<Groups<K>>,
}

struct Groups<K> {
    pools: HashMap<K, Arc<WorkerPool>>,
    stopped: bool,
}

impl<T: Task + ?Sized, K: Eq + Hash + Send> GroupByScheduler<T, K> {
    pub fn new(
        key: impl Fn(&T) -> K + Send + Sync + 'static,
        runnable: impl Fn(Arc<T>) -> Box<dyn Runnable> + Send + Sync + 'static,
        pool: impl Fn(&K) -> WorkerPool + Send + Sync + 'static,
    ) -> Self {
        Self {
            key: Box::new(key),
            runnable: Box::new(runnable),
            pool: Box::new(pool),
            groups: Mutex::new(Groups {
                pools: HashMap::new(),
                stopped: false,
            }),
        }
    }

    /// `None` after the scheduler has stopped.
    fn pool(&self, key: K) -> Option<Arc<WorkerPool>> {
        let mut groups = lock(&self.groups);
        if groups.stopped {
            return None;
        }
        if let Some(pool) = groups.pools.get(&key) {
            return Some(pool.clone());
        }
        let pool = Arc::new((self.pool)(&key));
        groups.pools.insert(key, pool.clone());
        Some(pool)
    }
}

#[async_trait]
impl<T: Task + ?Sized, K: Eq + Hash + Send> Scheduler<T> for GroupByScheduler<T, K> {
    fn start(&self) {}

    async fn stop(&self) {
        let pools: Vec<_> = {
            let mut groups = lock(&self.groups);
            groups.stopped = true;
            groups.pools.drain().map(|(_, pool)| pool).collect()
        };
        for pool in &pools {
            pool.initiate_shutdown();
        }
        let wait = async {
            for pool in &pools {
                pool.wait_shutdown().await;
            }
        };
        // Together, not one after the other.
        let _ = tokio::time::timeout(super::SHUTDOWN_TIMEOUT.to_std(), wait).await;
    }

    async fn submit(&self, task: Arc<T>) {
        if !self.try_submit(task.clone()) {
            task.reschedule();
        }
    }

    fn try_submit(&self, task: Arc<T>) -> bool {
        match self.pool((self.key)(&task)) {
            Some(pool) => pool.try_submit((self.runnable)(task)),
            None => {
                task.abort();
                true
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use temporal_common::quotas::SimpleRateLimiter;

    use super::*;
    use crate::queues::testing::constant;
    use crate::scheduler::testing::{Outcome, TestTask};

    fn pool() -> WorkerPool {
        let options = PoolOptions {
            concurrency: constant(2),
            buffer_size: constant(2),
        };
        WorkerPool::new(options, Handler::noop())
    }

    fn runnable(task: Arc<TestTask>, burst: i64) -> Box<dyn Runnable> {
        Box::new(RateLimitedTask {
            task,
            limiter: Arc::new(SimpleRateLimiter::new(0.0, burst)),
            metrics: Handler::noop(),
        })
    }

    #[tokio::test]
    async fn limits_workers_and_buffer() {
        let pool = pool();
        let submit = |task: &Arc<TestTask>| pool.try_submit(runnable(task.clone(), 1));
        let tasks = [0; 5].map(|key| TestTask::new(key).blocked());
        for task in &tasks[..4] {
            assert!(submit(task));
        }
        assert!(!submit(&tasks[4]));
        tasks[0].unblock();
        assert_eq!(tasks[0].done().await, Outcome::Acked);
        tasks[2].started().await;
        assert!(submit(&tasks[4]));

        pool.initiate_shutdown();
        assert_eq!(tasks[3].outcome(), Some(Outcome::Aborted));
        assert_eq!(tasks[4].outcome(), Some(Outcome::Aborted));
        tasks[1].unblock();
        tasks[2].unblock();
        pool.wait_shutdown().await;
        assert_eq!(tasks[1].outcome(), Some(Outcome::Acked));
        assert_eq!(tasks[2].outcome(), Some(Outcome::Acked));
        let late = TestTask::new(1);
        assert!(submit(&late));
        assert_eq!(late.outcome(), Some(Outcome::Aborted));
    }

    #[tokio::test]
    async fn does_not_retry() {
        let pool = pool();
        let task = TestTask::failing(1, 1).retried();
        assert!(pool.try_submit(runnable(task.clone(), 1)));
        assert_eq!(task.done().await, Outcome::Nacked);
    }

    #[tokio::test]
    async fn aborts_tasks_that_wait_for_the_rate_limiter() {
        let stopped = CancellationToken::new();
        stopped.cancel();
        let task = TestTask::new(1);
        runnable(task.clone(), 1).run(&stopped).await;
        assert_eq!(task.outcome(), Some(Outcome::Aborted));

        // More than the burst.
        let task = TestTask::new(1);
        runnable(task.clone(), 0)
            .run(&CancellationToken::new())
            .await;
        assert_eq!(task.outcome(), Some(Outcome::Aborted));
    }

    #[tokio::test]
    async fn groups() {
        let scheduler =
            GroupByScheduler::new(|t: &TestTask| t.key, |task| runnable(task, 1), |_| pool());
        let tasks = [1, 1, 1, 1, 1, 2].map(|key| TestTask::new(key).blocked());
        for task in &tasks {
            scheduler.submit(task.clone()).await;
        }
        assert_eq!(tasks[4].outcome(), Some(Outcome::Rescheduled));
        tasks[5].started().await;
        tasks[0].started().await;
        for task in &tasks {
            task.unblock();
        }
        scheduler.stop().await;
        assert_eq!(tasks[0].outcome(), Some(Outcome::Acked));
        assert_eq!(tasks[5].outcome(), Some(Outcome::Acked));
        assert_eq!(tasks[3].outcome(), Some(Outcome::Aborted));
        let late = TestTask::new(3);
        assert!(scheduler.try_submit(late.clone()));
        assert_eq!(late.outcome(), Some(Outcome::Aborted));
    }
}
