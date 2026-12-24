//! What the parts of a backlog share.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Weak};

use temporal_common::backoff::{Exponential, retry};
use temporal_common::go::Duration;
use temporal_common::headers::{CallerInfo, scope};
use temporal_common::metrics::{Handler, defs};
use temporal_proto::temporal::server::api::persistence::v1::TaskInfo;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

use super::db::Db;
use super::store::{Result, StoreError};
use super::{BacklogHost, BacklogManager};
use crate::clock::TimeSource;
use crate::config::QueueConfig;
use crate::task::DropReason;
use crate::unload::UnloadCause;

/// For requests to the database that somebody waits for.
pub(super) const PERSISTENCE_RETRY: Exponential = Exponential::new(Duration::from_millis(50))
    .maximum(Duration::SECOND)
    .expiration(Duration::from_secs(30));

pub(super) struct Core {
    pub config: Arc<QueueConfig>,
    pub db: Db,
    pub host: Arc<dyn BacklogHost>,
    pub metrics: Handler,
    pub time: Arc<dyn TimeSource>,
    pub is_draining: bool,
    pub stop: CancellationToken,
    pub tasks: TaskTracker,
    pub caller: CallerInfo,
    /// Set if the metadata in memory must not be written when the queue stops.
    pub skip_final_update: AtomicBool,
    pub manager: Weak<BacklogManager>,
}

impl Core {
    /// Runs a background job.
    pub fn spawn<T: Send + 'static>(
        &self,
        job: impl Future<Output = T> + Send + 'static,
    ) -> JoinHandle<T> {
        self.tasks
            .spawn(scope::background(self.caller.clone(), job))
    }

    /// Gives up `work` when the queue stops.
    pub async fn until_stopped<T>(&self, work: impl Future<Output = Result<T>>) -> Result<T> {
        let done = self.stop.run_until_cancelled(work).await;
        done.unwrap_or_else(|| Err(StoreError::canceled()))
    }

    /// Unloads the queue without writing its metadata.
    pub fn abandon(&self, cause: UnloadCause) {
        self.skip_final_update.store(true, Ordering::SeqCst);
        self.host.unload(cause);
    }

    /// Unloads the queue if another node has its lease. Returns whether that is so.
    pub fn signal_if_fatal(&self, error: &StoreError) -> bool {
        let is_fatal = matches!(error, StoreError::ConditionFailed(_));
        if is_fatal {
            defs::CONDITION_FAILED_ERROR_PER_TASK_QUEUE_COUNTER
                .with(&self.metrics)
                .record(1);
            self.abandon(UnloadCause::Conflict);
        }
        is_fatal
    }

    pub fn log_failure(&self, operation: &str, error: &StoreError) {
        let queue = self.db.queue();
        tracing::error!(
            operation,
            %error,
            task_queue = queue.persistence_name(),
            task_type = queue.partition.task_type(),
            "Persistent store operation failure"
        );
    }

    pub fn record_dropped(&self, reason: DropReason) {
        defs::DROPPED_TASKS_COUNTER
            .with(&self.metrics)
            .record_with(1, &[reason.tag()]);
    }

    /// Writes a task that could not be started to the end of the backlog, maybe of another
    /// subqueue, so that the tasks after it can go on. If that fails the queue is unloaded. The
    /// ack level has not passed the task, so it is read again.
    pub async fn respool(&self, task: &TaskInfo) -> Result<()> {
        defs::TASK_REWRITES.with(&self.metrics).record(1);
        let spool = || async {
            match self.manager.upgrade() {
                Some(manager) => manager.spool_task(task.clone()).await,
                None => Err(StoreError::shutting_down()),
            }
        };
        let spooled = retry(PERSISTENCE_RETRY, StoreError::is_transient, None, spool);
        let result = self.until_stopped(spooled).await;
        if let Err(error) = &result {
            self.log_failure("stop-task-queue", error);
            self.abandon(UnloadCause::OtherError);
        }
        result
    }
}
