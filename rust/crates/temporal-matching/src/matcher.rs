//! Brings together tasks, pollers and other partitions for one physical queue. Port of
//! `pri_matcher.go`.
//!
//! What waits and in which order it is matched is in [`crate::matcher_data`]. Here are the
//! background jobs that forward and validate, and what requests do before and after they wait.
//!
//! Closing the queue cancels the `stop` token, which ends the jobs and all waiting requests. A
//! matched task is finished in any case: jobs look at the token only between tasks and inside of
//! calls to other nodes.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use futures_util::future::join_all;
use temporal_common::backoff::{Exponential, Retrier};
use temporal_common::go::Duration;
use temporal_common::headers::{CallerInfo, scope};
use temporal_common::metrics::{Handler, defs, tags};
use temporal_common::quotas::{DynamicRateLimiter, RateLimiter};
use temporal_common::tqid::Partition;
use temporal_proto::temporal::api::enums::v1::{TaskQueueKind, TaskQueueType};
use temporal_proto::temporal::server::api::enums::v1::TaskSource;
use temporal_proto::temporal::server::api::matchingservice::v1::{
    DispatchNexusTaskResponse, PollConditions, QueryWorkflowResponse,
};
use temporal_proto::temporal::server::api::persistence::v1::AllocatedTaskInfo;
use temporal_proto::temporal::server::api::taskqueue::v1::LimiterHint;
use tokio::sync::{oneshot, watch};
use tokio::time::{Instant, sleep, sleep_until};
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

use crate::call::{CallContext, canceled};
use crate::client::{Added, MatchingClient};
use crate::clock::{TimeSource, proto_nanos, unix_nanos};
use crate::config::QueueConfig;
use crate::error::{Error, ErrorKind, Result};
use crate::fc_manager::FcManager;
use crate::forwarder::{Forwarder, forward_poll};
use crate::lock;
use crate::matcher_data::{
    MatcherData, POLL_FORWARDER_PRIORITY, PollForwarderKind, PollMatch, SyncMatchOutcome, WaitError,
};
use crate::poll::{PollMetadata, Poller, PollerKind, StartedTask};
use crate::task::{
    DropReason, EFFECTIVE_PRIORITY_FACTOR, ForwardReply, MatchedTask, Payload, Task, TaskOutcome,
    TaskResponse, reprocess_error,
};
use crate::validator::{self, TaskValidator};

const RETRY_INTERVAL: Duration = Duration::SECOND;

/// A query without a poller fails this long before its deadline, to say why.
const NO_POLLER_ERROR_TIME: std::time::Duration = std::time::Duration::from_secs(1);

const DRAIN_CHECK_INTERVAL: std::time::Duration = std::time::Duration::from_secs(1);

/// The physical queue of a matcher.
#[async_trait]
pub trait MatcherHost: Send + Sync {
    /// Flow control blocked a match. Must not call the matcher.
    fn on_blocked(&self, reason: SyncMatchOutcome);

    /// Keeps the queue from being unloaded as idle.
    fn mark_alive(&self);

    /// The workflow whose session the only worker of this queue has, or empty.
    fn exclusive_worker_workflow_id(&self) -> String;

    /// Stores the workflow for [`Self::exclusive_worker_workflow_id`].
    async fn assign_exclusive_worker(&self, workflow_id: &str) -> Result<()>;
}

/// A normal partition with a significant backlog at a priority level. Sticky queues forward polls
/// there before they dispatch their own tasks with a lower priority.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct RemotePriorityBacklog {
    pub partition: i32,
    pub priority: i32,
}

/// What a matcher needs.
pub struct MatcherParts {
    pub config: Arc<QueueConfig>,
    pub partition: Partition,
    /// `None` for partitions without a parent.
    pub forwarder: Option<Forwarder>,
    pub client: Arc<dyn MatchingClient>,
    /// `None` treats all tasks as valid.
    pub validator: Option<Arc<dyn TaskValidator>>,
    pub fc: Arc<FcManager>,
    /// With the tags of the queue.
    pub metrics: Handler,
    pub host: Arc<dyn MatcherHost>,
    pub time: Arc<dyn TimeSource>,
    /// Canceled when the queue closes.
    pub stop: CancellationToken,
    /// Runs the background jobs.
    pub tasks: TaskTracker,
    /// Who calls other nodes in background jobs.
    pub caller: CallerInfo,
}

/// The result of offering a task.
#[derive(Debug, Clone, PartialEq)]
pub struct Offered {
    /// `Success` means that somebody took care of the task, so it must not go to the backlog,
    /// unless there is an error.
    pub outcome: SyncMatchOutcome,
    /// Whether the task was sent to another partition, even if it was not matched there.
    pub forwarded: bool,
    pub error: Option<Error>,
    /// For the partition that forwarded the task here.
    pub hints: Vec<LimiterHint>,
}

impl Offered {
    fn not_matched(outcome: SyncMatchOutcome, error: Option<Error>) -> Self {
        Self {
            outcome,
            forwarded: false,
            error,
            hints: Vec::new(),
        }
    }
}

pub struct Matcher {
    parts: MatcherParts,
    data: Arc<MatcherData>,
    /// Whether a poll is acquiring the session of an exclusive worker.
    is_acquiring: watch::Sender<bool>,
    priority_backlog_forwarders: Mutex<HashMap<RemotePriorityBacklog, CancellationToken>>,
}

/// Lets the next poll acquire the session.
struct Acquisition<'a>(&'a watch::Sender<bool>);

impl Drop for Acquisition<'_> {
    fn drop(&mut self) {
        self.0.send_replace(false);
    }
}

enum SessionPoll<'a> {
    /// The poll may take a workflow from the normal queue.
    Acquire(Acquisition<'a>),
    /// The session is assigned, so the worker only gets tasks from its own queue.
    Local,
    /// The poll ends without a task.
    End,
}

/// Waits, or returns early when `stop` is canceled.
async fn pause(stop: &CancellationToken, duration: Duration) {
    stop.run_until_cancelled(sleep(duration.to_std())).await;
}

/// Waits for a token. Returns false if there will be none.
async fn wait_for_token(limiter: &DynamicRateLimiter, stop: &CancellationToken) -> bool {
    let waited = stop.run_until_cancelled(limiter.wait_n(1, None)).await;
    matches!(waited, Some(Ok(())))
}

/// Works for a request, unless it has ended or ends before that, or `stop` is canceled.
async fn on_behalf_of<T>(
    call: &CallContext,
    stop: &CancellationToken,
    work: impl Future<Output = T>,
) -> Result<T> {
    if let Some(error) = call.error() {
        return Err(error);
    }
    if stop.is_cancelled() {
        return Err(canceled());
    }
    tokio::select! {
        // A result must not get lost if the request ends at the same time.
        biased;
        result = scope::scope(call.headers.clone(), work) => Ok(result),
        error = call.ended() => Err(error),
        () = stop.cancelled() => Err(canceled()),
    }
}

fn is_no_wait(metadata: &PollMetadata) -> bool {
    metadata
        .conditions
        .is_some_and(|conditions| conditions.no_wait)
}

impl Matcher {
    pub fn new(parts: MatcherParts) -> Arc<Self> {
        let host = parts.host.clone();
        let data = MatcherData::new(
            parts.config.clone(),
            parts.time.clone(),
            parts.forwarder.is_some(),
            parts.fc.clone(),
            move |reason| host.on_blocked(reason),
        );
        Arc::new(Self {
            parts,
            data,
            is_acquiring: watch::Sender::new(false),
            priority_backlog_forwarders: Mutex::default(),
        })
    }

    /// Starts the background jobs.
    pub fn start(self: &Arc<Self>) {
        let this = self.clone();
        self.spawn(async move { this.validate_tasks().await });

        let Some(forwarder) = &self.parts.forwarder else {
            return;
        };
        let config = self.parts.config.clone();
        let rate = move || config.forwarder_max_rate_per_second();
        let limiter = Arc::new(DynamicRateLimiter::outgoing(rate));
        for _ in 0..self.parts.config.forwarder_max_outstanding_tasks() {
            let (this, limiter) = (self.clone(), limiter.clone());
            self.spawn(async move { this.forward_tasks(&limiter).await });
        }
        if let Ok(parent) = forwarder.parent() {
            for _ in 0..self.parts.config.forwarder_max_outstanding_polls() {
                let job = PollForwarding {
                    kind: PollForwarderKind::Parent,
                    target: parent.clone(),
                    target_priority: 0,
                    effective_priority: POLL_FORWARDER_PRIORITY,
                    stop: self.parts.stop.clone(),
                };
                let this = self.clone();
                self.spawn(async move { this.forward_polls(job).await });
            }
        }
    }

    /// Stops matching. The caller has to cancel the `stop` token too, which ends the jobs and
    /// what waits. Tasks from the backlog of this queue are dropped, since they are read again by
    /// the next owner. If the partition goes on, call
    /// [`Self::reprocess_redirected_tasks_after_stop`].
    pub fn stop(&self) {
        self.data.stop();
        for (_, forwarder) in lock(&self.priority_backlog_forwarders).drain() {
            forwarder.cancel();
        }
    }

    fn spawn(&self, job: impl Future<Output = ()> + Send + 'static) {
        let caller = self.parts.caller.clone();
        self.parts.tasks.spawn(scope::background(caller, job));
    }

    fn queue_type(&self) -> TaskQueueType {
        TaskQueueType::try_from(self.parts.partition.task_type())
            .unwrap_or(TaskQueueType::Unspecified)
    }

    fn retrier(&self, maximum: Duration) -> Retrier<Exponential> {
        let policy = Exponential::new(RETRY_INTERVAL)
            .maximum(maximum)
            .expiration(Duration::ZERO);
        Retrier::new(policy, self.parts.time.clone())
    }

    fn backlog_task_retrier(&self) -> Retrier<Exponential> {
        self.retrier(self.parts.config.backlog_task_forward_timeout())
    }

    async fn back_off(retrier: &mut Retrier<Exponential>, stop: &CancellationToken) {
        let delay = retrier.next_delay(&()).unwrap_or(RETRY_INTERVAL);
        pause(stop, delay).await;
    }

    /// Waits for a task for a background job. `None` if the queue closes.
    async fn next_task(&self, kind: PollerKind) -> Option<MatchedTask> {
        let poller = Poller::internal(kind);
        let closed = self.parts.stop.cancelled();
        match self.data.enqueue_poller_and_wait(poller, closed).await {
            Ok(PollMatch::Task(task)) => Some(task),
            Ok(PollMatch::Started(_)) | Err(_) => None,
        }
    }

    async fn forward_tasks(&self, limiter: &DynamicRateLimiter) {
        let Some(forwarder) = &self.parts.forwarder else {
            return;
        };
        let stop = &self.parts.stop;
        let mut retrier = self.backlog_task_retrier();
        let mut skip_limiter = false;
        loop {
            if !skip_limiter && !wait_for_token(limiter, stop).await {
                return;
            }
            let Some(task) = self.next_task(PollerKind::ParentForwarder).await else {
                return;
            };
            match self.forward_task(forwarder, task).await {
                Err(error) if error.is_resource_exhausted() => {
                    skip_limiter = false;
                    Self::back_off(&mut retrier, stop).await;
                }
                result => {
                    skip_limiter = result == Ok(ForwardedTask::Dropped);
                    retrier.reset();
                }
            }
        }
    }

    /// Forwards and finishes a task.
    ///
    /// Flow control has checked the task here. The parent reserves and commits, and tells what it
    /// knows in hints. The hints of queries and Nexus tasks are not returned, as in Go.
    async fn forward_task(
        &self,
        forwarder: &Forwarder,
        matched: MatchedTask,
    ) -> Result<ForwardedTask> {
        let stop = &self.parts.stop;
        let call = match matched.call() {
            Some(call) => call.clone(),
            None => {
                // The head of the backlog comes here each time that forwarding it times out, so
                // it is validated often enough.
                if !self.is_valid(matched.task()).await {
                    self.drop_invalid(matched);
                    return Ok(ForwardedTask::Dropped);
                }
                let timeout = self.parts.config.backlog_task_forward_timeout();
                let deadline = Instant::now().checked_add(timeout.to_std());
                CallContext::new(deadline, stop.clone())
            }
        };
        let deadline = call.deadline;
        let task = matched.task().clone();
        let (reply, hints) = match &task.payload {
            Payload::Event { .. } => {
                let work = forwarder.forward_task(&task, deadline);
                let added = on_behalf_of(&call, stop, work).await;
                let Added { hints, result } = added.unwrap_or_else(|error| Added {
                    hints: Vec::new(),
                    result: Err(error),
                });
                (result.map(|()| ForwardReply::None), hints)
            }
            Payload::Query(query) => {
                let work = forwarder.forward_query(&task, query, deadline);
                let response = on_behalf_of(&call, stop, work).await.flatten();
                let reply = response.map(|response| ForwardReply::Query(Box::new(response)));
                (reply, Vec::new())
            }
            Payload::Nexus(nexus) => {
                let work = forwarder.forward_nexus(&task, nexus, deadline);
                let response = on_behalf_of(&call, stop, work).await.flatten();
                let reply = response.map(|response| ForwardReply::Nexus(Box::new(response)));
                (reply, Vec::new())
            }
        };
        let result = match &reply {
            Ok(_) => Ok(ForwardedTask::Sent),
            Err(error) => Err(error.clone()),
        };
        matched.finish_forward(reply, &hints);
        result
    }

    async fn is_valid(&self, task: &Task) -> bool {
        match (&self.parts.validator, task.event()) {
            (Some(validator), Some(info)) => {
                validator.maybe_validate(info, self.queue_type()).await
            }
            _ => true,
        }
    }

    fn drop_invalid(&self, matched: MatchedTask) {
        let info = matched.task().event();
        let is_expired = info.is_some_and(|info| validator::is_expired(info, &*self.parts.time));
        matched.discard(if is_expired {
            DropReason::ExpiredMemory
        } else {
            DropReason::Invalid
        });
        // Stay loaded as long as there are tasks to drop.
        self.parts.host.mark_alive();
    }

    /// Validates the head of the backlog again and again.
    async fn validate_tasks(&self) {
        let mut retrier = self.backlog_task_retrier();
        loop {
            // A larger batch would evict its own tasks from the cache of the validator.
            let size = self.parts.config.validator_batch_size();
            let size = size.clamp(1, validator::CACHE_SIZE as i64) as usize;
            let Some(task) = self.next_task(PollerKind::Validator).await else {
                return;
            };
            let mut batch = vec![task];
            while batch.len() < size {
                let poller = Poller::internal(PollerKind::Validator);
                match self.data.match_poller_immediately(poller) {
                    Ok(Some(task)) => batch.push(task),
                    Ok(None) | Err(_) => break,
                }
            }
            let validations = batch.into_iter().map(|task| async move {
                let is_valid = self.is_valid(task.task()).await;
                if is_valid {
                    task.finish(Err(reprocess_error()));
                } else {
                    self.drop_invalid(task);
                }
                is_valid
            });
            if join_all(validations).await.contains(&false) {
                // There may be more.
                retrier.reset();
            } else {
                Self::back_off(&mut retrier, &self.parts.stop).await;
            }
        }
    }

    /// Drops the backlog of a session worker that is gone, after `unbind` has made history move
    /// the workflow of each task back to its normal queue. Returns true once `is_drained` does,
    /// and false if the queue closes or the workflows are not active in this cluster.
    pub async fn drain_session_worker_queue<F>(
        &self,
        unbind: impl Fn(Arc<AllocatedTaskInfo>) -> F,
        is_drained: impl Fn() -> bool,
    ) -> bool
    where
        F: Future<Output = Result<()>>,
    {
        let stop = &self.parts.stop;
        let mut retrier = self.backlog_task_retrier();
        let config = self.parts.config.clone();
        let rate = move || config.session_worker_queue_drain_max_rate_per_second();
        let limiter = DynamicRateLimiter::outgoing(rate);
        loop {
            // There are neither polls nor new tasks that would keep the queue loaded.
            self.parts.host.mark_alive();
            if !wait_for_token(&limiter, stop).await {
                return false;
            }
            let poller = Poller::internal(PollerKind::SessionQueueDrainer);
            // Look from time to time whether the backlog is empty.
            let tick = stop.run_until_cancelled(sleep(DRAIN_CHECK_INTERVAL));
            let is_closed = async { tick.await.is_none() };
            let matched = match self.data.enqueue_poller_and_wait(poller, is_closed).await {
                Ok(PollMatch::Task(task)) => task,
                Err(WaitError::Canceled(false)) => {
                    if is_drained() {
                        return true;
                    }
                    continue;
                }
                Ok(PollMatch::Started(_)) | Err(_) => return false,
            };
            let Some(info) = matched.task().event().cloned() else {
                matched.finish(Err(Error::internal("expected a task from the backlog")));
                continue;
            };
            let unbound = stop.run_until_cancelled(unbind(info)).await;
            let Err(error) = unbound.unwrap_or_else(|| Err(canceled())) else {
                matched.discard(DropReason::SessionWorkerQueueDraining);
                retrier.reset();
                continue;
            };
            match error.kind() {
                // The workflow or its namespace is gone.
                ErrorKind::NotFound(_) | ErrorKind::NamespaceNotFound(_) => {
                    matched.discard(DropReason::SessionWorkerQueueDraining);
                    retrier.reset();
                }
                // Trying again would not help, but keep the partition loaded.
                ErrorKind::NamespaceNotActive(_) => {
                    matched.finish(Err(error));
                    return false;
                }
                _ => {
                    matched.finish(Err(error));
                    Self::back_off(&mut retrier, stop).await;
                }
            }
        }
    }

    async fn forward_polls(&self, job: PollForwarding) {
        let config = &self.parts.config;
        let is_priority_backlog = job.kind == PollForwarderKind::PriorityBacklog;
        let mut retrier = self.retrier(config.forward_poll_retry_max_interval());
        while !job.stop.is_cancelled() {
            if is_priority_backlog && !config.priority_backlog_forwarding() {
                pause(&job.stop, Duration::MINUTE).await;
                continue;
            }
            let closed = job.stop.cancelled();
            let claimed = self
                .data
                .enqueue_poll_forwarder_and_wait(job.kind, job.effective_priority, closed)
                .await;
            let Ok(mut claimed) = claimed else {
                return;
            };
            let poller = claimed.poller();
            let Some(call) = poller.call.clone() else {
                // Only polls that can be forwarded are matched with forwarders.
                self.data.reenqueue_poller(claimed);
                continue;
            };
            let mut metadata = poller.metadata.clone();
            if is_priority_backlog {
                // Only take tasks from the backlog that this is for.
                Arc::make_mut(&mut metadata).conditions = Some(PollConditions {
                    min_priority: job.target_priority,
                    no_wait: true,
                });
            }
            let (client, source) = (&*self.parts.client, &self.parts.partition);
            let work = forward_poll(client, &metadata, source, &job.target, call.deadline);
            match on_behalf_of(&call, &job.stop, work).await.flatten() {
                Ok(Some(task)) => {
                    claimed.finish(task);
                    retrier.reset();
                    if is_priority_backlog {
                        defs::PRIORITY_BACKLOG_FORWARDED_PER_TASK_QUEUE_COUNTER
                            .with(&self.parts.metrics)
                            .record(1);
                    }
                }
                Ok(None) if is_priority_backlog => {
                    // The backlog is gone. This job will probably be canceled at the next update,
                    // so give that some time. Others may still forward the poll.
                    self.data.reenqueue_poller(claimed);
                    let mut interval = config.ephemeral_data_update_interval();
                    if interval.is_zero() {
                        interval = Duration::MINUTE;
                    }
                    pause(&job.stop, interval * 4).await;
                }
                Err(error) if error.is_resource_exhausted() => {
                    self.data.reenqueue_poller(claimed);
                    Self::back_off(&mut retrier, &job.stop).await;
                }
                Ok(None) | Err(_) => {
                    claimed.disable_forwarding();
                    self.data.reenqueue_poller(claimed);
                }
            }
        }
    }

    /// Offers a workflow or activity task for sync match, here or at the parent. `reply` is what
    /// came with the task.
    ///
    /// This waits for a poller only if the task is from the backlog of another partition and this
    /// is the root. Otherwise the caller can put the task in the backlog.
    pub async fn offer(
        &self,
        task: Arc<Task>,
        mut reply: oneshot::Receiver<TaskResponse>,
        call: CallContext,
    ) -> Offered {
        let matched = self
            .data
            .match_task_immediately(task.clone(), Some(call.clone()));
        let response = match matched {
            SyncMatchOutcome::Success => (&mut reply).await.map_err(|_| canceled()),
            SyncMatchOutcome::BacklogPresent => return Offered::not_matched(matched, None),
            outcome => {
                let from_backlog = task.source == TaskSource::DbBacklog && task.is_forwarded();
                if self.parts.forwarder.is_some() || !from_backlog {
                    return Offered::not_matched(outcome, None);
                }
                let ended = self.ended(&call);
                self.data
                    .enqueue_task_and_wait(task.clone(), Some(call.clone()), reply, ended)
                    .await
                    .map_err(Error::from)
            }
        };
        let TaskResponse { outcome, hints } = match response {
            Ok(response) => response,
            Err(error) => return Offered::not_matched(SyncMatchOutcome::NoPoller, Some(error)),
        };
        let offered = |outcome, forwarded, error| Offered {
            outcome,
            forwarded,
            error,
            hints,
        };
        match outcome {
            TaskOutcome::Forwarded(Ok(_)) => {
                self.record_dispatch_latency(&task, true);
                offered(SyncMatchOutcome::Success, true, None)
            }
            TaskOutcome::Forwarded(Err(_)) => offered(SyncMatchOutcome::NoPoller, true, None),
            TaskOutcome::Reprocess => {
                offered(SyncMatchOutcome::NoPoller, false, Some(reprocess_error()))
            }
            TaskOutcome::Started(result) => {
                if result.is_ok() && !task.is_forwarded() {
                    self.record_dispatch_latency(&task, false);
                }
                offered(SyncMatchOutcome::Success, false, result.err())
            }
            TaskOutcome::Dropped(reason) => {
                // Nobody else counts the drop: the caller sees a matched task.
                if !task.is_forwarded() {
                    self.record_dispatch_latency(&task, false);
                }
                defs::DROPPED_TASKS_COUNTER
                    .with(&self.parts.metrics)
                    .record_with(1, &[reason.tag()]);
                offered(SyncMatchOutcome::Success, false, None)
            }
        }
    }

    /// Waits until the request ends or the queue closes.
    async fn ended(&self, call: &CallContext) -> Error {
        tokio::select! {
            biased;
            error = call.ended() => error,
            () = self.parts.stop.cancelled() => canceled(),
        }
    }

    /// Waits until a query or Nexus task is matched. If it was forwarded, returns the result.
    async fn offer_and_wait(
        &self,
        task: Arc<Task>,
        reply: oneshot::Receiver<TaskResponse>,
        call: CallContext,
        fail_without_poller: bool,
    ) -> Result<ForwardReply> {
        let early = call
            .deadline
            .filter(|_| fail_without_poller && self.parts.forwarder.is_none())
            .map(|end| end.checked_sub(NO_POLLER_ERROR_TIME).unwrap_or(end));
        let ended = async {
            if let Some(early) = early {
                tokio::select! {
                    biased;
                    error = self.ended(&call) => return error,
                    () = sleep_until(early) => {}
                }
                let window = self.parts.config.query_poller_unavailable_window();
                if self.data.time_since_last_poll() > window {
                    return Error::failed_precondition(
                        "no poller seen for task queue recently, worker may be down",
                    );
                }
            }
            self.ended(&call).await
        };
        let response = self
            .data
            .enqueue_task_and_wait(task, Some(call.clone()), reply, ended)
            .await?;
        match response.outcome {
            TaskOutcome::Forwarded(result) => result,
            TaskOutcome::Reprocess => Err(reprocess_error()),
            // The worker responds to the engine.
            TaskOutcome::Started(_) | TaskOutcome::Dropped(_) => Ok(ForwardReply::None),
        }
    }

    /// Offers a query until it is matched. Returns the response if the query was forwarded, and
    /// `None` if a local poller got it.
    pub async fn offer_query(
        &self,
        task: Arc<Task>,
        reply: oneshot::Receiver<TaskResponse>,
        call: CallContext,
    ) -> Result<Option<Box<QueryWorkflowResponse>>> {
        match self.offer_and_wait(task, reply, call, true).await? {
            ForwardReply::Query(response) => Ok(Some(response)),
            ForwardReply::None | ForwardReply::Nexus(_) => Ok(None),
        }
    }

    /// Like [`Self::offer_query`], for a Nexus task.
    pub async fn offer_nexus_task(
        &self,
        task: Arc<Task>,
        reply: oneshot::Receiver<TaskResponse>,
        call: CallContext,
    ) -> Result<Option<Box<DispatchNexusTaskResponse>>> {
        match self.offer_and_wait(task, reply, call, false).await? {
            ForwardReply::Nexus(response) => Ok(Some(response)),
            ForwardReply::None | ForwardReply::Query(_) => Ok(None),
        }
    }

    /// Adds a task of the backlog. Fails if the matcher is stopped.
    pub fn add_task(&self, task: &Arc<Task>) -> Result<()> {
        // A task that was evicted in the meantime needs no attention.
        self.data.enqueue_task(task).map(|_| ())
    }

    /// Waits for a task until the request ends. `None` if there is none.
    pub async fn poll(
        &self,
        metadata: Arc<PollMetadata>,
        call: CallContext,
    ) -> Result<Option<PollMatch>> {
        let partition = &self.parts.partition;
        // Sessions are only acquired with workflow tasks.
        if partition.kind() == TaskQueueKind::Sticky
            && self.queue_type() == TaskQueueType::Workflow
            && metadata.is_single_session()
        {
            return self.poll_for_single_session(metadata, call).await;
        }
        Ok(self.poll_here(metadata, call, false).await)
    }

    /// Like [`Self::poll`], but only for queries.
    pub async fn poll_for_query(
        &self,
        metadata: Arc<PollMetadata>,
        call: CallContext,
    ) -> Option<PollMatch> {
        self.poll_here(metadata, call, true).await
    }

    async fn poll_for_single_session(
        &self,
        metadata: Arc<PollMetadata>,
        call: CallContext,
    ) -> Result<Option<PollMatch>> {
        let stop = &self.parts.stop;
        if stop.is_cancelled() {
            return Err(canceled());
        }
        let _acquisition = match self.begin_acquisition(&metadata, &call).await? {
            SessionPoll::Acquire(acquisition) => acquisition,
            SessionPoll::Local => return Ok(self.poll_here(metadata, call, false).await),
            SessionPoll::End => return Ok(None),
        };
        let metadata = PollMetadata {
            single_session_acquisition: true,
            ..PollMetadata::clone(&metadata)
        };
        let (client, source) = (&*self.parts.client, &self.parts.partition);
        let target = source.task_queue().root_partition();
        let work = forward_poll(client, &metadata, source, &target, call.deadline);
        let Some(started) = on_behalf_of(&call, stop, work).await.flatten()? else {
            return Ok(None);
        };
        let execution = match &started {
            StartedTask::Workflow(response) => response.workflow_execution.as_ref(),
            StartedTask::Activity(_) | StartedTask::Nexus(_) => None,
        };
        let workflow_id = execution.map_or("", |execution| &execution.workflow_id);
        if let Err(error) = self.parts.host.assign_exclusive_worker(workflow_id).await {
            // The worker must not get a workflow that is not stored as its assignment. The task is
            // started, so it times out, and its retry comes to this queue.
            tracing::warn!(
                %error,
                "Failed to persist the exclusive worker assignment; dropping the acquired workflow task"
            );
            return Err(error);
        }
        Ok(Some(PollMatch::Started(started)))
    }

    /// Makes the polls of an exclusive worker go one after the other until one of them gets a
    /// workflow. Otherwise the worker could get several.
    async fn begin_acquisition(
        &self,
        metadata: &PollMetadata,
        call: &CallContext,
    ) -> Result<SessionPoll<'_>> {
        if self.parts.partition.task_queue().name().is_empty() {
            return Err(Error::invalid_argument(
                "single-session workflow polls require a normal task queue name",
            ));
        }
        let is_assigned = || !self.parts.host.exclusive_worker_workflow_id().is_empty();
        let mut is_acquiring = self.is_acquiring.subscribe();
        loop {
            if is_assigned() {
                return Ok(SessionPoll::Local);
            }
            if call.error().is_some() || self.parts.stop.is_cancelled() {
                return Ok(SessionPoll::End);
            }
            let is_first = self
                .is_acquiring
                .send_if_modified(|value| !std::mem::replace(value, true));
            if is_first {
                let acquisition = Acquisition(&self.is_acquiring);
                // Another poll may have completed the assignment since the check above.
                return Ok(if is_assigned() {
                    SessionPoll::Local
                } else {
                    SessionPoll::Acquire(acquisition)
                });
            }
            if is_no_wait(metadata) {
                return Ok(SessionPoll::End);
            }
            self.parts.host.mark_alive();
            tokio::select! {
                _ = is_acquiring.wait_for(|value| !value) => {}
                _ = self.ended(call) => {}
            }
        }
    }

    async fn poll_here(
        &self,
        metadata: Arc<PollMetadata>,
        call: CallContext,
        query_only: bool,
    ) -> Option<PollMatch> {
        let start = unix_nanos(&*self.parts.time);
        let no_wait = is_no_wait(&metadata);
        // Only the poll that acquires the session of a worker may be forwarded, and polls that do
        // not wait have no time for it.
        let is_local = metadata.is_single_session()
            && (no_wait || self.parts.partition.kind() == TaskQueueKind::Sticky);
        let poller = Poller {
            kind: PollerKind::Worker,
            start_time: start,
            query_only,
            metadata: metadata.clone(),
            call: (!is_local).then(|| call.clone()),
        };
        let matched = if no_wait {
            self.data
                .match_poller_immediately(poller)
                .ok()
                .flatten()
                .map(PollMatch::Task)
        } else {
            let has_ended = async {
                tokio::select! {
                    biased;
                    _ = call.ended() => true,
                    () = self.parts.stop.cancelled() => false,
                }
            };
            // CancelOutstandingPoll at the child can drop the forwarded RPC.
            // Go observes the canceled context even when the caller is gone.
            let abandoned = || {
                if !metadata.forwarded_from.is_empty() && !self.parts.stop.is_cancelled() {
                    defs::POLL_TIMEOUT_PER_TASK_QUEUE_COUNTER
                        .with(&self.parts.metrics)
                        .record(1);
                }
            };
            let waited = self
                .data
                .wait_for_poll(poller, has_ended, Some(&abandoned))
                .await;
            if matches!(waited, Err(WaitError::Canceled(true))) {
                defs::POLL_TIMEOUT_PER_TASK_QUEUE_COUNTER
                    .with(&self.parts.metrics)
                    .record(1);
            }
            waited.ok()
        };
        let (forwarded, priority, result) = match &matched {
            Some(PollMatch::Task(matched)) => {
                let priority = matched.task().priority();
                (false, priority.map_or(0, |p| p.priority_key), "dispatch")
            }
            Some(PollMatch::Started(_)) => (true, 0, "dispatch"),
            None => (false, 0, "timeout"),
        };
        // The partition that got a poll first records its latency.
        if metadata.forwarded_from.is_empty() {
            defs::POLL_LATENCY_PER_TASK_QUEUE
                .with(&self.parts.metrics)
                .record_with(
                    self.since(start),
                    &[
                        tags::forwarded(forwarded),
                        tags::matching_task_priority(priority),
                        tags::poll_result(result),
                    ],
                );
        }
        let mut matched = matched?;
        // The partition that matched a poll records the match.
        if let PollMatch::Task(task) = &mut matched {
            self.record_match(task, &metadata);
        }
        Some(matched)
    }

    fn since(&self, start: i64) -> Duration {
        Duration(unix_nanos(&*self.parts.time).saturating_sub(start))
    }

    fn record_match(&self, matched: &mut MatchedTask, metadata: &PollMetadata) {
        let metrics = &self.parts.metrics;
        let is_poll_forwarded = !metadata.forwarded_from.is_empty();
        let counter = match (matched.task().is_forwarded(), is_poll_forwarded) {
            (true, true) => defs::REMOTE_TO_REMOTE_MATCH_PER_TASK_QUEUE_COUNTER,
            (true, false) => defs::REMOTE_TO_LOCAL_MATCH_PER_TASK_QUEUE_COUNTER,
            (false, true) => defs::LOCAL_TO_REMOTE_MATCH_PER_TASK_QUEUE_COUNTER,
            (false, false) => defs::LOCAL_TO_LOCAL_MATCH_PER_TASK_QUEUE_COUNTER,
        };
        counter.with(metrics).record(1);
        // The task may still fail to start or be dropped.
        let metrics = metrics.clone();
        matched.on_success(move |task| {
            // Tasks from the backlog of a child are sync matches here, but not from history.
            if task.is_sync_match() && task.source == TaskSource::History {
                defs::POLL_SUCCESS_WITH_SYNC_PER_TASK_QUEUE_COUNTER
                    .with(&metrics)
                    .record(1);
            }
            defs::POLL_SUCCESS_PER_TASK_QUEUE_COUNTER
                .with(&metrics)
                .record(1);
        });
    }

    fn record_dispatch_latency(&self, task: &Task, forwarded: bool) {
        if self.parts.config.emit_dispatch_latency_at_poll() {
            return;
        }
        let Some(created) = task.event_data().and_then(|data| data.create_time) else {
            return;
        };
        let priority = task.priority().map_or(0, |priority| priority.priority_key);
        defs::TASK_DISPATCH_LATENCY_PER_TASK_QUEUE
            .with(&self.parts.metrics)
            .record_with(
                self.since(proto_nanos(&created)),
                &[
                    tags::task_source(task.source),
                    tags::forwarded(forwarded),
                    tags::matching_task_priority(priority),
                ],
            );
    }

    /// Makes all waiting tasks be directed again, because the rules for that have changed.
    pub fn reprocess_all_tasks(&self) {
        for task in self.data.take_tasks(|_| true) {
            task.reprocess();
        }
    }

    /// Sends the tasks back that came from the backlog of another queue. Call it after
    /// [`Self::stop`] if that queue may still be loaded.
    pub fn reprocess_redirected_tasks_after_stop(&self) {
        let tasks = self.data.take_tasks(|task| task.redirected_from_backlog);
        if tasks.is_empty() {
            return;
        }
        // Whoever unloads this queue does not have to wait for it.
        self.spawn(async move {
            for task in tasks {
                task.reprocess();
            }
        });
    }

    /// Forwards polls to exactly these backlogs from now on.
    pub fn update_remote_priority_backlogs(
        self: &Arc<Self>,
        mut backlogs: HashSet<RemotePriorityBacklog>,
    ) {
        if !self.parts.config.priority_backlog_forwarding() {
            backlogs.clear();
        }
        let mut forwarders = lock(&self.priority_backlog_forwarders);
        forwarders.retain(|backlog, forwarder| {
            let keep = backlogs.contains(backlog);
            if !keep {
                forwarder.cancel();
            }
            keep
        });
        for backlog in backlogs {
            forwarders.entry(backlog).or_insert_with(|| {
                let RemotePriorityBacklog {
                    partition,
                    priority,
                } = backlog;
                let stop = self.parts.stop.child_token();
                let task_queue = self.parts.partition.task_queue();
                let job = PollForwarding {
                    kind: PollForwarderKind::PriorityBacklog,
                    target: task_queue.normal_partition(partition.into()),
                    target_priority: priority,
                    // After the local tasks with the same priority.
                    effective_priority: EFFECTIVE_PRIORITY_FACTOR.saturating_mul(priority) + 1,
                    stop: stop.clone(),
                };
                let this = self.clone();
                self.spawn(async move { this.forward_polls(job).await });
                stop
            });
        }
    }

    /// Applies a change of the rate limit to the waiting tasks.
    pub fn refresh_limiters(&self) {
        self.data.refresh_limiters();
    }

    /// Whether a worker waits for a task.
    pub fn has_waiting_poller(&self) -> bool {
        self.data.has_waiting_poller()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ForwardedTask {
    Sent,
    /// The task was not needed any more.
    Dropped,
}

/// A job that forwards polls to one partition.
struct PollForwarding {
    kind: PollForwarderKind,
    target: Partition,
    target_priority: i32,
    effective_priority: i32,
    stop: CancellationToken,
}

#[cfg(test)]
pub(crate) mod tests;
