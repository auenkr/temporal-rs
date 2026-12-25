//! Goes through all task queues once, deletes tasks that have expired and then the queues that nobody
//! has used for two days (`service/worker/scanner/taskqueue` and `scanner/executor`).
//!
//! Matching owns the queues, and may run while they are scanned. What keeps its data safe:
//! - tasks are only deleted up to the last one of a batch in which every single one has expired
//! - a queue is only deleted if it still has the range ID that it was listed with. Matching changes
//!   that when it takes the queue over.

use std::{
    collections::VecDeque,
    sync::atomic::{AtomicI64, Ordering::Relaxed},
};

use chrono::{DateTime, Utc};
use futures::{StreamExt, stream::FuturesUnordered};
use temporal_common::{
    backoff::{Exponential, retry},
    error::ServiceError,
    metrics::{
        Handler,
        defs::{self, names::TASK_QUEUE_SCAVENGER_SCOPE},
        tags,
    },
};
use temporal_persistence::{
    manager::{TaskManager, task::PersistedTaskQueueInfo},
    time,
    types::{
        CompleteTasksLessThanRequest, DeleteTaskQueueRequest, GetTasksRequest, ListTaskQueueRequest,
    },
};
use temporal_proto::temporal::{
    api::common::v1::Payloads, server::api::persistence::v1::AllocatedTaskInfo,
};
use temporal_workflow::{ActivityContext, Duration, Error, Registry};
use tokio::sync::mpsc;

use super::ACTIVITY;

/// How many queues are listed at once, and how many are worked on at the same time.
const QUEUE_BATCH_SIZE: usize = 32;
const TASK_BATCH_SIZE: usize = 16;
/// How many tasks of one queue are deleted before other queues get their turn.
const MAX_TASKS_PER_TURN: usize = 256;
const MAX_DEFERRED: usize = 10_000;
/// How long a queue must be idle before it can be deleted.
const GRACE_PERIOD: chrono::Duration = chrono::Duration::hours(48);
const OUTSTANDING_INTERVAL: std::time::Duration = std::time::Duration::from_secs(60);
pub(super) const HEARTBEAT_INTERVAL: std::time::Duration = std::time::Duration::from_secs(1);
/// The queues of the scanner itself in old versions.
const SCANNER_PREFIX: &str = "temporal-sys-tl-scanner";
const RETRY: Exponential = Exponential::new(Duration::from_millis(250))
    .maximum(Duration::from_secs(30))
    .expiration(Duration::ZERO);

/// `tasks` is for the classic tables. Go does not scan the ones for fairness either.
pub fn register_activities(registry: &mut Registry, tasks: TaskManager, metrics: Handler) {
    registry.activity(ACTIVITY, move |context, _| {
        run(context, Scavenger::new(tasks.clone(), &metrics))
    });
}

async fn run(context: ActivityContext, scavenger: Scavenger) -> Result<Option<Payloads>, Error> {
    defs::STARTED_COUNT.with(&scavenger.metrics).record(1);
    tracing::info!("task queue scavenger started");
    let mut heartbeat = tokio::time::interval(HEARTBEAT_INTERVAL);
    let result = {
        let scan = scavenger.scan();
        tokio::pin!(scan);
        loop {
            tokio::select! {
                biased;
                // Dropping the scan ends its calls.
                () = context.cancel.cancelled() => break Err(Error::canceled(None)),
                _ = heartbeat.tick() => context.heartbeat(None),
                () = &mut scan => break Ok(None),
            }
        }
    };
    scavenger.emit_stats();
    defs::STOPPED_COUNT.with(&scavenger.metrics).record(1);
    tracing::info!(cancelled = result.is_err(), "task queue scavenger stopped");
    result
}

#[derive(Clone, Debug)]
struct Queue {
    namespace_id: String,
    name: String,
    task_type: i32,
    range_id: i64,
    last_updated: Option<DateTime<Utc>>,
    /// Its metadata says which worker it belongs to.
    keep: bool,
}

impl From<&PersistedTaskQueueInfo> for Queue {
    fn from(item: &PersistedTaskQueueInfo) -> Self {
        let info = &item.info;
        Self {
            namespace_id: info.namespace_id.clone(),
            name: info.name.clone(),
            task_type: info.task_type,
            range_id: item.range_id,
            last_updated: match &info.last_update_time {
                // As in Go, where a missing time is that of the epoch.
                None => Some(DateTime::UNIX_EPOCH),
                Some(updated) => time::from_proto(updated),
            },
            keep: info.exclusive_worker_assignment.is_some(),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Status {
    Done,
    /// There is more to do, after the other queues.
    Deferred,
    Failed,
}

#[derive(Debug, Default)]
struct Stats {
    queues_processed: AtomicI64,
    queues_deleted: AtomicI64,
    tasks_processed: AtomicI64,
    tasks_deleted: AtomicI64,
}

struct Scavenger {
    tasks: TaskManager,
    metrics: Handler,
    stats: Stats,
}

impl Scavenger {
    fn new(tasks: TaskManager, metrics: &Handler) -> Self {
        Self {
            tasks,
            metrics: metrics.with_tags(&[tags::operation(TASK_QUEUE_SCAVENGER_SCOPE)]),
            stats: Stats::default(),
        }
    }

    /// Everything runs within this future, so nothing is left behind when it is dropped.
    async fn scan(&self) {
        let (sender, receiver) = mpsc::channel(QUEUE_BATCH_SIZE);
        tokio::join!(self.list(sender), self.execute(receiver));
    }

    async fn list(&self, queues: mpsc::Sender<Queue>) {
        let mut request = ListTaskQueueRequest {
            page_size: QUEUE_BATCH_SIZE as i32,
            page_token: Vec::new(),
        };
        loop {
            let page = retry(
                RETRY,
                |_| true,
                None,
                || async {
                    let page = self.tasks.list_task_queue(&request).await;
                    page.map_err(ServiceError::from)
                },
            );
            let page = match page.await {
                Ok(page) => page,
                Err(error) => {
                    tracing::error!(%error, "listTaskQueue error");
                    return;
                }
            };
            for item in &page.items {
                self.stats.queues_processed.fetch_add(1, Relaxed);
                if queues.send(item.into()).await.is_err() {
                    return;
                }
            }
            if page.next_page_token.is_empty() {
                return;
            }
            request.page_token = page.next_page_token;
        }
    }

    /// Works on the queues until there are no more. New ones come before those that were deferred.
    async fn execute(&self, mut queues: mpsc::Receiver<Queue>) {
        let mut running = FuturesUnordered::new();
        let mut deferred = VecDeque::new();
        let mut listing = true;
        let mut outstanding = tokio::time::interval(OUTSTANDING_INTERVAL);
        outstanding.reset();
        loop {
            while running.len() < QUEUE_BATCH_SIZE {
                let queue = queues.try_recv().ok().or_else(|| deferred.pop_front());
                let Some(queue) = queue else { break };
                running.push(self.process(queue));
            }
            tokio::select! {
                Some((queue, status)) = running.next(), if !running.is_empty() => match status {
                    Status::Done => defs::EXECUTOR_TASKS_DONE_COUNT.with(&self.metrics).record(1),
                    Status::Failed => defs::EXECUTOR_TASKS_ERR_COUNT.with(&self.metrics).record(1),
                    Status::Deferred if deferred.len() < MAX_DEFERRED => {
                        deferred.push_back(queue);
                        defs::EXECUTOR_TASKS_DEFERRED_COUNT.with(&self.metrics).record(1);
                    }
                    // The next scan continues.
                    Status::Deferred => {
                        defs::EXECUTOR_TASKS_DROPPED_COUNT.with(&self.metrics).record(1);
                    }
                },
                queue = queues.recv(), if listing && running.len() < QUEUE_BATCH_SIZE => {
                    match queue {
                        Some(queue) => running.push(self.process(queue)),
                        None => listing = false,
                    }
                }
                _ = outstanding.tick() => if !listing {
                    let count = running.len() + deferred.len();
                    defs::TASK_QUEUE_OUTSTANDING_COUNT.with(&self.metrics).record(count as f64);
                },
            }
            if !listing && running.is_empty() && deferred.is_empty() {
                return;
            }
        }
    }

    async fn process(&self, queue: Queue) -> (Queue, Status) {
        let (mut processed, mut deleted) = (0, 0);
        let result = self
            .delete_expired(&queue, &mut processed, &mut deleted)
            .await;
        self.stats
            .tasks_processed
            .fetch_add(processed as i64, Relaxed);
        self.stats.tasks_deleted.fetch_add(deleted as i64, Relaxed);
        let (namespace_id, name, task_type) = (&queue.namespace_id, &queue.name, queue.task_type);
        let status = match result {
            Ok(status) => {
                if processed > 0 {
                    tracing::info!(
                        namespace_id,
                        name,
                        task_type,
                        processed,
                        deleted,
                        "task queue scavenged"
                    );
                }
                status
            }
            Err(error) => {
                tracing::error!(
                    %error, namespace_id, name, task_type, processed, deleted,
                    "cannot scavenge task queue"
                );
                Status::Failed
            }
        };
        (queue, status)
    }

    async fn delete_expired(
        &self,
        queue: &Queue,
        processed: &mut usize,
        deleted: &mut usize,
    ) -> Result<Status, ServiceError> {
        while *processed < MAX_TASKS_PER_TURN {
            let tasks = self.first_tasks(queue).await?;
            let Some(last) = tasks.last() else {
                self.try_delete(queue).await;
                return Ok(Status::Done);
            };
            let now = time::now();
            for task in &tasks {
                *processed += 1;
                if !is_expired(task, now) {
                    // Those before it stay as well, until the whole batch has expired.
                    return Ok(Status::Done);
                }
            }
            self.complete(queue, last.task_id + 1, tasks.len()).await?;
            *deleted += tasks.len();
            if tasks.len() < TASK_BATCH_SIZE {
                self.try_delete(queue).await;
                return Ok(Status::Done);
            }
        }
        Ok(Status::Deferred)
    }

    /// Of the main subqueue only, like Go.
    async fn first_tasks(&self, queue: &Queue) -> Result<Vec<AllocatedTaskInfo>, ServiceError> {
        let request = GetTasksRequest {
            namespace_id: queue.namespace_id.clone(),
            task_queue: queue.name.clone(),
            task_type: queue.task_type,
            inclusive_min_pass: 0,
            inclusive_min_task_id: 0,
            exclusive_max_task_id: i64::MAX,
            subqueue: 0,
            page_size: TASK_BATCH_SIZE as i32,
            use_limit: false,
            next_page_token: Vec::new(),
        };
        let page = retry(
            RETRY,
            |_| true,
            None,
            || async {
                let page = self.tasks.get_tasks(&request).await;
                page.map_err(ServiceError::from)
            },
        );
        Ok(page.await?.tasks)
    }

    async fn complete(
        &self,
        queue: &Queue,
        exclusive_max_task_id: i64,
        limit: usize,
    ) -> Result<(), ServiceError> {
        let request = CompleteTasksLessThanRequest {
            namespace_id: queue.namespace_id.clone(),
            task_queue_name: queue.name.clone(),
            task_type: queue.task_type,
            exclusive_max_pass: 0,
            exclusive_max_task_id,
            subqueue: 0,
            limit: limit as i32,
            condition_range_id: 0,
        };
        let complete = retry(
            RETRY,
            |_| true,
            None,
            || async {
                let deleted = self.tasks.complete_tasks_less_than(&request).await;
                deleted.map_err(ServiceError::from)
            },
        );
        complete.await.map(|_| ())
    }

    async fn try_delete(&self, queue: &Queue) {
        if queue.keep || queue.name.starts_with(SCANNER_PREFIX) {
            return;
        }
        // Without a time that makes sense, the queue may be in use.
        let idle = queue.last_updated.map(|updated| time::now() - updated);
        if idle.is_none_or(|idle| idle < GRACE_PERIOD) {
            return;
        }
        let request = DeleteTaskQueueRequest {
            namespace_id: queue.namespace_id.clone(),
            task_queue: queue.name.clone(),
            task_type: queue.task_type,
            range_id: queue.range_id,
        };
        let delete = retry(RETRY, ServiceError::is_resource_exhausted, None, || async {
            let deleted = self.tasks.delete_task_queue(&request).await;
            deleted.map_err(ServiceError::from)
        });
        let (namespace_id, name, task_type) = (&queue.namespace_id, &queue.name, queue.task_type);
        match delete.await {
            Ok(()) => {
                self.stats.queues_deleted.fetch_add(1, Relaxed);
                tracing::info!(namespace_id, name, task_type, "task queue deleted");
            }
            // Also if the queue is in use again.
            Err(error) => {
                tracing::error!(%error, namespace_id, name, task_type, "deleteTaskQueue error");
            }
        }
    }

    fn emit_stats(&self) {
        let value = |stat: &AtomicI64| stat.load(Relaxed) as f64;
        let (metrics, stats) = (&self.metrics, &self.stats);
        defs::TASK_PROCESSED_COUNT
            .with(metrics)
            .record(value(&stats.tasks_processed));
        defs::TASK_DELETED_COUNT
            .with(metrics)
            .record(value(&stats.tasks_deleted));
        defs::TASK_QUEUE_PROCESSED_COUNT
            .with(metrics)
            .record(value(&stats.queues_processed));
        defs::TASK_QUEUE_DELETED_COUNT
            .with(metrics)
            .record(value(&stats.queues_deleted));
    }
}

/// The rule of matching (`IsTaskExpired`). A time that is out of range has not passed.
fn is_expired(task: &AllocatedTaskInfo, now: DateTime<Utc>) -> bool {
    let expiry = task.data.as_ref().and_then(|data| data.expiry_time);
    expiry.is_some_and(|expiry| {
        expiry.seconds > 0 && time::from_proto(&expiry).is_some_and(|expiry| expiry < now)
    })
}

#[cfg(test)]
mod tests;
