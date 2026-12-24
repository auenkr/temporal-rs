//! Schedulers (`go/common/tasks`): which task runs next, and how many run at once.
//!
//! They work on any [`Task`] and wrap each other. The history queues use, from the outside in:
//!
//! 1. [`RateLimitedScheduler`], one per shard and queue
//! 2. [`RoundRobinScheduler`], which gives each namespace and priority its share
//! 3. [`ExecutionAwareScheduler`], which runs the tasks of a contended workflow one by one
//! 4. [`FifoScheduler`], the workers
//!
//! The outbound queue has a [`WorkerPool`] for each destination behind a [`GroupByScheduler`]
//! instead.
//!
//! A scheduler that accepted a task calls exactly one of [`Task::ack`], [`Task::nack`] and
//! [`Task::abort`].

mod execution;
mod fifo;
mod pool;
mod priority;
mod rate_limited;
mod round_robin;
#[cfg(test)]
mod testing;

use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use async_trait::async_trait;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

pub use execution::{ExecutionAwareScheduler, ExecutionQueueOptions};
pub use fifo::FifoScheduler;
pub use pool::{GroupByScheduler, PoolOptions, RateLimitedTask, Runnable, WorkerPool};
pub use priority::Priority;
pub use rate_limited::{RateLimitOptions, RateLimitedScheduler};
pub use round_robin::RoundRobinScheduler;

use crate::time::Duration;

const SHUTDOWN_TIMEOUT: Duration = Duration::MINUTE;

#[async_trait]
pub trait Task: Send + Sync {
    type Error: Send;

    async fn execute(&self) -> Result<(), Self::Error>;

    /// Looks at an error of [`Task::execute`]. The task succeeded if this returns `Ok`.
    fn handle_error(&self, err: Self::Error) -> Result<(), Self::Error>;

    /// How long to wait before the worker executes the task again. `None` gives up.
    fn retry_delay(
        &self,
        _elapsed: Duration,
        _attempt: i32,
        _err: &Self::Error,
    ) -> Option<Duration> {
        None
    }

    /// The scheduler has stopped.
    fn abort(&self);

    fn ack(&self);

    fn nack(&self, err: Self::Error);

    /// Tries again later, because the scheduler has no room.
    fn reschedule(&self);
}

#[async_trait]
pub trait Scheduler<T: Task + ?Sized>: Send + Sync {
    fn start(&self);

    /// Aborts the tasks that did not start. Tasks submitted later are aborted too.
    async fn stop(&self);

    /// Waits for room.
    async fn submit(&self, task: Arc<T>);

    /// Returns whether the scheduler took the task.
    fn try_submit(&self, task: Arc<T>) -> bool;
}

fn lock<T: ?Sized>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Whether the task succeeded. `None` if it was aborted.
async fn run<T: Task + ?Sized>(task: &T, stopped: &CancellationToken) -> Option<bool> {
    let start = Instant::now();
    let mut attempt = 1;
    loop {
        let result = match task.execute().await {
            Ok(()) => Ok(()),
            Err(err) => task.handle_error(err),
        };
        let Err(err) = result else {
            task.ack();
            return Some(true);
        };
        if stopped.is_cancelled() {
            task.abort();
            return None;
        }
        let Some(delay) = task.retry_delay(start.elapsed().into(), attempt, &err) else {
            task.nack(err);
            return Some(false);
        };
        tokio::select! {
            () = stopped.cancelled() => {
                task.abort();
                return None;
            }
            () = tokio::time::sleep(delay.to_std()) => {}
        }
        attempt += 1;
    }
}

/// Waits a limited time for the running tasks of a scheduler that has stopped.
async fn wait_for_tasks(tracker: &TaskTracker, scheduler: &'static str) {
    tracker.close();
    let timeout = SHUTDOWN_TIMEOUT.to_std();
    if tokio::time::timeout(timeout, tracker.wait()).await.is_err() {
        tracing::warn!(scheduler, "scheduler timed out waiting for its tasks");
    }
}
