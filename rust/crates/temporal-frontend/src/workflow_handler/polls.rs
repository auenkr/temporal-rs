//! Polls of workers. They wait in the matching service until there is a task.

use std::{
    collections::HashMap,
    sync::{Arc, Mutex, MutexGuard, PoisonError},
    time::Duration,
};

use chrono::{DateTime, Utc};
use temporal_common::{
    error::{ErrorKind, ServiceError},
    tqid,
};
use temporal_dynamicconfig::{Collection, Namespace, Property, keys};
use temporal_namespace::{CallbackId, Registry};
use temporal_proto::temporal::{
    api::{
        enums::v1::{NamespaceState, TaskQueueKind, TaskQueueType},
        taskqueue::v1::TaskQueue,
        workflowservice::v1::*,
    },
    server::api::matchingservice::v1 as matching,
};
use tokio::sync::oneshot;
use tokio_util::task::{TaskTracker, task_tracker::TaskTrackerToken};
use tonic::{Request, Response, Status};

use super::{Context, MatchingService, WorkflowHandler, log_tags, versioning::Poller};

/// `common.MinLongPollTimeout`
const MIN_TIMEOUT: Duration = Duration::from_secs(2);
/// `common.CriticalLongPollTimeout`
const SHORT_TIMEOUT: Duration = Duration::from_secs(10);
/// Matching is not asked if less than this is left (`longPollTailRoom`).
const TAIL_ROOM: Duration = Duration::from_secs(1);

/// By the IDs of namespaces and polls. A poll ends when its sender is dropped.
type Cancels = HashMap<String, HashMap<String, oneshot::Sender<()>>>;

#[derive(Clone, Default)]
struct Outstanding(Arc<Mutex<Cancels>>);

impl Outstanding {
    fn lock(&self) -> MutexGuard<'_, Cancels> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn add(&self, namespace_id: &str, poller_id: &str) -> oneshot::Receiver<()> {
        let (sender, receiver) = oneshot::channel();
        self.lock()
            .entry(namespace_id.into())
            .or_default()
            .insert(poller_id.into(), sender);
        receiver
    }

    fn remove(&self, namespace_id: &str, poller_id: &str) {
        let mut namespaces = self.lock();
        if let Some(polls) = namespaces.get_mut(namespace_id) {
            polls.remove(poller_id);
            if polls.is_empty() {
                namespaces.remove(namespace_id);
            }
        }
    }

    /// `onNamespaceStateChange`
    fn namespace_changed(
        &self,
        namespace: &temporal_namespace::Namespace,
        deleted_from_database: bool,
        current_cluster: &str,
    ) {
        if deleted_from_database {
            return;
        }
        // Polls in standby clusters are useless, because their tasks are only handed out elsewhere.
        let deactivated = namespace.is_replicated() && !namespace.is_active_in(current_cluster);
        if deactivated || namespace.state() == NamespaceState::SoftDeleted {
            self.lock().remove(namespace.id());
        }
    }
}

/// The state and settings of polls.
pub(super) struct Polls {
    registry: Arc<Registry>,
    callback: CallbackId,
    outstanding: Outstanding,
    /// Open polls, and requests that cancel polls.
    pub(super) tasks: TaskTracker,
    pub(super) block_old_versioning: Property<bool, Namespace>,
    pub(super) multi_session_workers: Property<bool, Namespace>,
    pub(super) single_session_workers: Property<bool, Namespace>,
    worker_heartbeats: Property<bool, Namespace>,
}

impl Polls {
    pub(super) fn new(
        config: &Arc<Collection>,
        registry: Arc<Registry>,
        current_cluster: String,
    ) -> Self {
        let outstanding = Outstanding::default();
        let polls = outstanding.clone();
        let callback = registry.register_callback("frontend-polls", move |namespace, deleted| {
            polls.namespace_changed(namespace, deleted, &current_cluster);
        });
        Self {
            registry,
            callback,
            outstanding,
            tasks: TaskTracker::new(),
            block_old_versioning: keys::FRONTEND_BLOCK_OLD_VERSIONING_POLLERS.get(config),
            multi_session_workers: keys::ENABLE_MULTI_SESSION_WORKERS.get(config),
            single_session_workers: keys::ENABLE_SINGLE_SESSION_WORKERS.get(config),
            worker_heartbeats: keys::WORKER_HEARTBEATS_ENABLED.get(config),
        }
    }
}

impl Drop for Polls {
    fn drop(&mut self) {
        self.registry.unregister_callback(self.callback);
    }
}

/// Tells matching that a poll is gone, unless it was answered or ran out of time. tonic drops
/// handlers when the client goes away, and gRPC does not reliably pass that on. Without this,
/// matching could hand a task to a worker that no longer listens.
struct Guard {
    outstanding: Outstanding,
    matching: Arc<dyn MatchingService>,
    tasks: TaskTracker,
    _open: TaskTrackerToken,
    deadline: DateTime<Utc>,
    cancel: Option<Request<matching::CancelOutstandingPollRequest>>,
    namespace_id: String,
    poller_id: String,
}

impl Drop for Guard {
    fn drop(&mut self) {
        self.outstanding.remove(&self.namespace_id, &self.poller_id);
        let Some(cancel) = self.cancel.take() else {
            return;
        };
        // There is no runtime when the process ends.
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            return;
        };
        if Utc::now() >= self.deadline {
            return;
        }
        let matching = self.matching.clone();
        let cancel = async move {
            let queue = cancel.get_ref().task_queue.as_ref();
            let name = queue.map_or_else(String::new, |queue| queue.name.clone());
            if let Err(error) = matching.cancel_outstanding_poll(cancel).await {
                tracing::warn!(
                    { log_tags::TASK_QUEUE_NAME } = name,
                    { log_tags::ERROR } = error.message(),
                    "Failed to cancel outstanding poller."
                );
            }
        };
        self.tasks.spawn_on(cancel, &runtime);
    }
}

/// A poll that is about to wait.
struct Poll {
    operation: &'static str,
    namespace: String,
    namespace_id: String,
    task_queue: Option<TaskQueue>,
    task_queue_type: TaskQueueType,
    poller_id: String,
    deadline: DateTime<Utc>,
}

/// `ValidateLongPollContextTimeout`. Returns the deadline.
fn validate_timeout(
    context: &Context,
    operation: &'static str,
) -> Result<DateTime<Utc>, ServiceError> {
    let Some(deadline) = context.deadline() else {
        let error = "Context timeout is not set.";
        tracing::error!(
            { log_tags::WORKFLOW_HANDLER_NAME } = operation,
            { log_tags::ERROR } = error,
            "Context timeout not set for long poll API."
        );
        return Err(ServiceError::invalid_argument(error));
    };
    let timeout = (deadline - Utc::now()).to_std().unwrap_or_default();
    if timeout < MIN_TIMEOUT {
        let error = "Context timeout is too short.";
        tracing::error!(
            { log_tags::WORKFLOW_HANDLER_NAME } = operation,
            { log_tags::ERROR } = error,
            { log_tags::WORKFLOW_POLL_CONTEXT_TIMEOUT } = ?timeout,
            "Context timeout is too short for long poll API."
        );
        return Err(ServiceError::failed_precondition(error));
    }
    if timeout < SHORT_TIMEOUT {
        tracing::warn!(
            { log_tags::WORKFLOW_HANDLER_NAME } = operation,
            { log_tags::WORKFLOW_POLL_CONTEXT_TIMEOUT } = ?timeout,
            "Context timeout is lower than critical value for long poll API."
        );
    }
    Ok(deadline)
}

fn is_near(deadline: DateTime<Utc>, tail_room: Duration) -> bool {
    Utc::now() + tail_room > deadline
}

macro_rules! poller {
    ($request:ident) => {{
        #[allow(deprecated)]
        let capabilities = $request.worker_version_capabilities.as_ref();
        Poller {
            namespace: &$request.namespace,
            task_queue: $request.task_queue.as_ref(),
            capabilities,
            deployment: $request.deployment_options.as_ref(),
        }
    }};
}

impl WorkflowHandler {
    fn normalize_task_queue(&self, queue: Option<&mut TaskQueue>) -> Result<(), ServiceError> {
        tqid::normalize_and_validate(queue, "", self.limits.max_id_length.get())
    }

    /// Waits for an answer of matching. Returns `None` if the namespace moved to another cluster or
    /// was deleted in the meantime.
    async fn wait<T>(
        &self,
        context: &Context,
        poll: Poll,
        answer: impl Future<Output = Result<Response<T>, Status>>,
    ) -> Result<Option<T>, Status> {
        let start = Utc::now();
        let ended = self
            .polls
            .outstanding
            .add(&poll.namespace_id, &poll.poller_id);
        let name = poll.task_queue.as_ref().map(|queue| queue.name.clone());
        let cancel = matching::CancelOutstandingPollRequest {
            namespace_id: poll.namespace_id.clone(),
            task_queue_type: poll.task_queue_type.into(),
            task_queue: poll.task_queue,
            poller_id: poll.poller_id.clone(),
        };
        let mut guard = Guard {
            outstanding: self.polls.outstanding.clone(),
            matching: self.matching.clone(),
            tasks: self.polls.tasks.clone(),
            _open: self.polls.tasks.token(),
            deadline: poll.deadline,
            cancel: Some(context.call_without_deadline(cancel)),
            namespace_id: poll.namespace_id,
            poller_id: poll.poller_id,
        };
        let result = tokio::select! {
            // The sender is never used, only dropped.
            _ = ended => return Ok(None),
            result = answer => result,
        };
        guard.cancel = None;
        match result {
            Ok(response) => Ok(Some(response.into_inner())),
            Err(status) => {
                let error = ServiceError::from(status.clone());
                // These are normal for workers with versions.
                if !matches!(
                    error.kind(),
                    ErrorKind::NewerBuildExists { .. } | ErrorKind::FailedPrecondition
                ) {
                    let timeout = (poll.deadline - start).to_std().unwrap_or_default();
                    tracing::error!(
                        { log_tags::WORKFLOW_NAMESPACE } = poll.namespace,
                        { log_tags::TASK_QUEUE_NAME } = name.unwrap_or_default(),
                        { log_tags::TIMEOUT } = ?timeout,
                        { log_tags::ERROR } = error.message(),
                        "Unable to call matching.{}.",
                        poll.operation
                    );
                }
                Err(status)
            }
        }
    }

    pub(super) async fn poll_workflow_task_queue(
        &self,
        context: Context,
        mut request: PollWorkflowTaskQueueRequest,
    ) -> Result<PollWorkflowTaskQueueResponse, Status> {
        let operation = "PollWorkflowTaskQueue";
        let deadline = validate_timeout(&context, operation)?;
        self.validate_identity(&request.identity)?;
        self.validate_poll_versioning(&context, poller!(request))?;
        let queue = request.task_queue.as_ref();
        if queue.is_none_or(|queue| queue.kind() == TaskQueueKind::Unspecified) {
            let name = queue.map_or("", |queue| &queue.name);
            tracing::warn!(
                { log_tags::TASK_QUEUE_NAME } = name,
                { log_tags::WORKFLOW_NAMESPACE } = request.namespace,
                "Unspecified task queue kind"
            );
        }
        self.normalize_task_queue(request.task_queue.as_mut())?;
        self.validate_worker_session(
            poller!(request),
            request.session_options.as_ref(),
            &request.worker_instance_key,
        )?;
        let namespace = self.registry.by_name(&request.namespace).await?;
        #[allow(deprecated)]
        let checksum = &request.binary_checksum;
        if namespace.bad_binary(checksum).is_some() {
            return Err(ServiceError::invalid_argument(format!(
                "Binary {checksum} already marked as bad deployment."
            ))
            .into());
        }
        if is_near(deadline, TAIL_ROOM) {
            return Ok(PollWorkflowTaskQueueResponse::default());
        }
        let poll = Poll {
            operation,
            namespace: request.namespace.clone(),
            namespace_id: namespace.id().into(),
            task_queue: request.task_queue.clone(),
            task_queue_type: TaskQueueType::Workflow,
            poller_id: uuid::Uuid::new_v4().to_string(),
            deadline,
        };
        let request = context.call(matching::PollWorkflowTaskQueueRequest {
            namespace_id: poll.namespace_id.clone(),
            poller_id: poll.poller_id.clone(),
            poll_request: Some(request),
            ..Default::default()
        });
        let answer = self.matching.poll_workflow_task_queue(request);
        let Some(task) = self.wait(&context, poll, answer).await? else {
            return Ok(PollWorkflowTaskQueueResponse::default());
        };
        let mut history = task.history;
        // Comes from the history service without changes.
        if let Some(mut raw) = task.raw_history {
            self.search_attributes
                .outgoing_events(&mut raw.events, namespace.name())
                .await?;
            history = Some(raw);
        }
        Ok(PollWorkflowTaskQueueResponse {
            task_token: task.task_token,
            workflow_execution: task.workflow_execution,
            workflow_type: task.workflow_type,
            previous_started_event_id: task.previous_started_event_id,
            started_event_id: task.started_event_id,
            query: task.query,
            backlog_count_hint: task.backlog_count_hint,
            attempt: task.attempt,
            history,
            next_page_token: task.next_page_token,
            workflow_execution_task_queue: task.workflow_execution_task_queue,
            scheduled_time: task.scheduled_time,
            started_time: task.started_time,
            queries: task.queries,
            messages: task.messages,
            poller_scaling_decision: task.poller_scaling_decision,
            ..Default::default()
        })
    }

    pub(super) async fn poll_activity_task_queue(
        &self,
        context: Context,
        mut request: PollActivityTaskQueueRequest,
    ) -> Result<PollActivityTaskQueueResponse, Status> {
        let operation = "PollActivityTaskQueue";
        let deadline = validate_timeout(&context, operation)?;
        self.normalize_task_queue(request.task_queue.as_mut())?;
        self.validate_worker_session(
            poller!(request),
            request.session_options.as_ref(),
            &request.worker_instance_key,
        )?;
        self.validate_identity(&request.identity)?;
        self.validate_poll_versioning(&context, poller!(request))?;
        let namespace_id = self.namespace_id(&request.namespace).await?;
        if is_near(deadline, TAIL_ROOM) {
            return Ok(PollActivityTaskQueueResponse::default());
        }
        let poll = Poll {
            operation,
            namespace: request.namespace.clone(),
            namespace_id,
            task_queue: request.task_queue.clone(),
            task_queue_type: TaskQueueType::Activity,
            poller_id: uuid::Uuid::new_v4().to_string(),
            deadline,
        };
        let request = context.call(matching::PollActivityTaskQueueRequest {
            namespace_id: poll.namespace_id.clone(),
            poller_id: poll.poller_id.clone(),
            poll_request: Some(request),
            ..Default::default()
        });
        let answer = self.matching.poll_activity_task_queue(request);
        let Some(task) = self.wait(&context, poll, answer).await? else {
            return Ok(PollActivityTaskQueueResponse::default());
        };
        Ok(PollActivityTaskQueueResponse {
            task_token: task.task_token,
            workflow_execution: task.workflow_execution,
            activity_id: task.activity_id,
            activity_type: task.activity_type,
            activity_run_id: task.activity_run_id,
            input: task.input,
            scheduled_time: task.scheduled_time,
            schedule_to_close_timeout: task.schedule_to_close_timeout,
            started_time: task.started_time,
            start_to_close_timeout: task.start_to_close_timeout,
            heartbeat_timeout: task.heartbeat_timeout,
            attempt: task.attempt,
            current_attempt_scheduled_time: task.current_attempt_scheduled_time,
            heartbeat_details: task.heartbeat_details,
            workflow_type: task.workflow_type,
            workflow_namespace: task.workflow_namespace,
            header: task.header,
            poller_scaling_decision: task.poller_scaling_decision,
            priority: task.priority,
            retry_policy: task.retry_policy,
            propagated_nexus_serialization_context: task.propagated_nexus_serialization_context,
            ..Default::default()
        })
    }

    pub(super) async fn poll_nexus_task_queue(
        &self,
        context: Context,
        mut request: PollNexusTaskQueueRequest,
    ) -> Result<PollNexusTaskQueueResponse, Status> {
        let operation = "PollNexusTaskQueue";
        let deadline = validate_timeout(&context, operation)?;
        self.normalize_task_queue(request.task_queue.as_mut())?;
        let namespace_id = self.namespace_id(&request.namespace).await?;
        self.validate_identity(&request.identity)?;
        self.record_heartbeats(&context, &namespace_id, &mut request);
        self.validate_poll_versioning(&context, poller!(request))?;
        if is_near(deadline, TAIL_ROOM) {
            return Ok(PollNexusTaskQueueResponse::default());
        }
        let poll = Poll {
            operation,
            namespace: request.namespace.clone(),
            namespace_id,
            task_queue: request.task_queue.clone(),
            task_queue_type: TaskQueueType::Nexus,
            poller_id: uuid::Uuid::new_v4().to_string(),
            deadline,
        };
        let request = context.call(matching::PollNexusTaskQueueRequest {
            namespace_id: poll.namespace_id.clone(),
            poller_id: poll.poller_id.clone(),
            request: Some(request),
            ..Default::default()
        });
        let answer = self.matching.poll_nexus_task_queue(request);
        let task = self.wait(&context, poll, answer).await?;
        Ok(task.and_then(|task| task.response).unwrap_or_default())
    }

    /// Sends the heartbeats that come with a poll to matching, without waiting for the answer.
    fn record_heartbeats(
        &self,
        context: &Context,
        namespace_id: &str,
        request: &mut PollNexusTaskQueueRequest,
    ) {
        if request.worker_heartbeat.is_empty()
            || !self.polls.worker_heartbeats.value(&request.namespace)
        {
            return;
        }
        let heartbeats = context.call(matching::RecordWorkerHeartbeatRequest {
            namespace_id: namespace_id.into(),
            heartbeart_request: Some(RecordWorkerHeartbeatRequest {
                namespace: request.namespace.clone(),
                identity: request.identity.clone(),
                worker_heartbeat: std::mem::take(&mut request.worker_heartbeat),
                ..Default::default()
            }),
        });
        let queue = request.task_queue.as_ref();
        let name = queue.map_or_else(String::new, |queue| queue.name.clone());
        let matching = self.matching.clone();
        tokio::spawn(async move {
            if let Err(error) = matching.record_worker_heartbeat(heartbeats).await {
                tracing::error!(
                    { log_tags::NEXUS_STAGE } =
                        log_tags::nexus_stage::NEXUS_STAGE_HANDLER_TASK_DELIVERY,
                    { log_tags::TASK_QUEUE_NAME } = name,
                    { log_tags::ERROR } = error.message(),
                    "Failed to record worker heartbeat from nexus poll request."
                );
            }
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn deadlines_are_near() {
        let deadline = Utc::now() + chrono::TimeDelta::milliseconds(500);
        assert!(is_near(deadline, TAIL_ROOM));
        assert!(!is_near(deadline, Duration::from_millis(1)));
    }
}
