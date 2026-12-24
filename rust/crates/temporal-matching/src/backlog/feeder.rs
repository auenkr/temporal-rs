//! Hands the tasks of a reader to the matcher, and decides what to do when that or the start of a
//! task fails. The same for both kinds of readers.
//!
//! A task that was loaded is acknowledged once: when it was started, dropped or written again. If
//! the queue stops before that, the next owner reads it from the database.

use std::sync::Arc;

use temporal_common::backoff::{Exponential, Retrier};
use temporal_common::go::Duration;
use temporal_common::metrics::defs;
use temporal_proto::temporal::server::api::persistence::v1::{AllocatedTaskInfo, TaskInfo};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use super::core::Core;
use crate::error::{Error, ErrorKind};
use crate::fair_level::FairLevel;
use crate::task::{
    DropReason, EFFECTIVE_PRIORITY_FACTOR, Slot, Task, TaskOutcome, TaskResponse,
};
use crate::validator::is_expired;
use crate::config::MAX_PRIORITY_LEVELS;

/// How many tasks a reader tries to add again at the same time.
pub(super) const CONCURRENT_RETRIES: usize = 10;

const ADD_RETRY: Exponential =
    Exponential::new(Duration::from_secs(2)).expiration(Duration::ZERO);

/// A task in memory.
#[derive(Clone)]
pub(super) struct Loaded {
    pub info: Arc<AllocatedTaskInfo>,
    slot: Arc<Slot>,
}

impl Loaded {
    pub fn new(info: Arc<AllocatedTaskInfo>) -> Self {
        Self {
            info,
            slot: Arc::default(),
        }
    }

    pub fn level(&self) -> FairLevel {
        FairLevel::of_task(&self.info)
    }

    /// Takes the task out of the matcher, unless it is matched already.
    pub fn evict(&self) {
        self.slot.evict();
    }
}

/// When a task was created, in unix nanoseconds.
pub(super) fn create_time(task: &AllocatedTaskInfo) -> Option<i64> {
    let time = task.data.as_ref()?.create_time.as_ref()?;
    Some(crate::clock::proto_nanos(time))
}

pub(super) trait Feeder: Send + Sync + 'static {
    fn core(&self) -> &Arc<Core>;

    /// Limits how many tasks are added again at the same time.
    fn retries(&self) -> &Arc<Semaphore>;

    /// Whether the reader still waits for this task.
    fn is_waiting_for(&self, task: &Loaded) -> bool;

    /// The task is not needed any more.
    fn ack(self: &Arc<Self>, task: &Loaded);
}

fn new_task<F: Feeder>(feeder: &Arc<F>, loaded: &Loaded) -> Task {
    let core = feeder.core();
    let (this, done) = (feeder.clone(), loaded.clone());
    let on_finished = move |_: &Task, response| complete(&this, done, &response);
    let mut task =
        Task::from_backlog(loaded.info.clone(), on_finished).in_slot(loaded.slot.clone());
    if task.effective_priority == 0 {
        task.effective_priority = EFFECTIVE_PRIORITY_FACTOR * core.config.default_priority_key();
    }
    if core.is_draining {
        // Before all other tasks, so that the migration comes to an end.
        task.effective_priority -= EFFECTIVE_PRIORITY_FACTOR * MAX_PRIORITY_LEVELS;
    }
    task
}

fn complete<F: Feeder>(feeder: &Arc<F>, task: Loaded, response: &TaskResponse) {
    let core = feeder.core();
    if let TaskOutcome::Dropped(reason) = response.outcome {
        core.record_dropped(reason);
    }
    let Some(error) = response.outcome.error() else {
        feeder.ack(&task);
        return;
    };
    if feeder.is_waiting_for(&task) {
        let this = feeder.clone();
        core.spawn(async move { handle_failure(&this, task, &error).await });
    }
}

/// Errors after which the task is offered again at once. A forwarded task gets a deadline or
/// canceled error if the parent has no poller for it.
fn is_transient(error: &Error) -> bool {
    error.is_client_transient()
        || matches!(
            error.kind(),
            ErrorKind::DeadlineExceeded | ErrorKind::Cancelled | ErrorKind::FlowControlBlocked
        )
}

async fn handle_failure<F: Feeder>(feeder: &Arc<F>, task: Loaded, error: &Error) {
    let core = feeder.core();
    if is_transient(error) {
        if core.db.is_fair {
            defs::TASK_RETRY_TRANSIENT.with(&core.metrics).record(1);
        }
        add(feeder, task).await;
        return;
    }
    let respooled = match &task.info.data {
        Some(data) => core.respool(data).await,
        None => core.respool(&TaskInfo::default()).await,
    };
    if respooled.is_ok() {
        feeder.ack(&task);
    }
}

/// Adds tasks to the matcher in order. No lock may be held, since this can lead to other queues.
pub(super) async fn add_all<F: Feeder>(feeder: &Arc<F>, tasks: Vec<Loaded>) {
    for task in tasks {
        add(feeder, task).await;
    }
}

async fn add<F: Feeder>(feeder: &Arc<F>, task: Loaded) {
    if try_add(feeder, &task).await {
        return;
    }
    // This is rare, and mostly due to the database. It should not hold up other tasks, unless there
    // are too many.
    let core = feeder.core();
    let permit = feeder.retries().clone().acquire_owned();
    if let Some(Ok(permit)) = core.stop.run_until_cancelled(permit).await {
        let this = feeder.clone();
        core.spawn(async move { retry_add(&this, task, permit).await });
    }
}

/// Returns whether nothing is left to do.
async fn try_add<F: Feeder>(feeder: &Arc<F>, task: &Loaded) -> bool {
    let core = feeder.core();
    let adding = core.host.add_spooled_task(new_task(feeder, task));
    match core.stop.run_until_cancelled(adding).await {
        None => false,
        Some(Ok(())) => true,
        Some(Err(error)) => match drop_reason(core, task, &error).await {
            Some(reason) => {
                drop_task(feeder, task, reason);
                true
            }
            None => false,
        },
    }
}

fn drop_task<F: Feeder>(feeder: &Arc<F>, task: &Loaded, reason: DropReason) {
    feeder.core().record_dropped(reason);
    feeder.ack(task);
}

/// Whether to drop a task that could not be added, or try again.
async fn drop_reason(core: &Core, task: &Loaded, error: &Error) -> Option<DropReason> {
    match error.kind() {
        // A versioned queue may just have been unloaded.
        ErrorKind::Cancelled => None,
        ErrorKind::StickyWorkerUnavailable => {
            let data = task.info.data.as_ref();
            let session = data.and_then(|data| data.session_directive.as_ref());
            let Some(session) = session else {
                return Some(DropReason::StickyWorkerUnavailable);
            };
            if session.is_exclusive_worker_assigned {
                tracing::warn!("dropping a task of a workflow bound to a single-session worker");
                return Some(DropReason::StickyWorkerUnavailable);
            }
            // The target version of the workflow has changed. While it is bound to the worker its
            // tasks have no timeout, so if the task was just dropped the workflow would be stuck.
            let unbinding = core.host.unbind_session(&task.info);
            match core.stop.run_until_cancelled(unbinding).await? {
                Ok(()) => Some(DropReason::StickyWorkerUnavailable),
                Err(error) => match error.kind() {
                    // The workflow is gone, or this cluster does not decide about it.
                    ErrorKind::NotFound(_)
                    | ErrorKind::NamespaceNotFound(_)
                    | ErrorKind::NamespaceNotActive(_) => Some(DropReason::StickyWorkerUnavailable),
                    _ => {
                        tracing::error!(%error, "cannot unbind the workflow of a session task yet");
                        None
                    }
                },
            }
        }
        ErrorKind::InvalidArgument => {
            tracing::error!(%error, "nonretryable error processing spooled task");
            Some(DropReason::Invalid)
        }
        ErrorKind::Internal => {
            tracing::error!(%error, "nonretryable error processing spooled task");
            Some(DropReason::InternalError)
        }
        _ => {
            tracing::error!(%error, "retryable error processing spooled task");
            None
        }
    }
}

async fn retry_add<F: Feeder>(feeder: &Arc<F>, task: Loaded, _permit: OwnedSemaphorePermit) {
    let core = feeder.core();
    let failures = defs::BUFFER_THROTTLE_PER_TASK_QUEUE_COUNTER.with(&core.metrics);
    let retries = async {
        failures.record(1);
        core.time.sleep(Duration::SECOND).await;
        let mut retrier = Retrier::new(ADD_RETRY, core.time.clone());
        loop {
            if is_expired(&task.info, &*core.time) {
                drop_task(feeder, &task, DropReason::ExpiredMemory);
                return;
            }
            if try_add(feeder, &task).await {
                return;
            }
            failures.record(1);
            let delay = retrier.next_delay(&()).unwrap_or(Duration::SECOND);
            core.time.sleep(delay).await;
        }
    };
    core.stop.run_until_cancelled(retries).await;
}
