//! Processes workflow tasks (`ProcessWorkflowTask` and what it calls in the Go SDK).

use std::{sync::Arc, time::Instant};

use async_trait::async_trait;
use chrono::Utc;
use temporal_common::{
    payload::{ENCODING, encoding},
    timestamp::to_proto_duration,
};
use temporal_proto::temporal::api::{
    command::v1::{
        CancelWorkflowExecutionCommandAttributes, Command,
        CompleteWorkflowExecutionCommandAttributes,
        ContinueAsNewWorkflowExecutionCommandAttributes, FailWorkflowExecutionCommandAttributes,
        command::Attributes,
    },
    common::v1::{MeteringMetadata, Payloads, SearchAttributes, WorkerVersionStamp, WorkflowType},
    deployment::v1::{Deployment, WorkerDeploymentOptions},
    enums::v1::{
        CommandType, EventType, QueryResultType, TaskQueueKind, WorkerVersioningMode,
        WorkflowTaskFailedCause,
    },
    failure::v1::Failure,
    protocol::v1::Message,
    query::v1::{WorkflowQuery, WorkflowQueryResult},
    sdk::v1::WorkflowTaskCompletedMetadata,
    taskqueue::v1::{StickyExecutionAttributes, TaskQueue},
    workflowservice::v1::{
        PollWorkflowTaskQueueResponse, RespondQueryTaskCompletedRequest,
        RespondWorkflowTaskCompletedRequest, RespondWorkflowTaskFailedRequest,
        respond_workflow_task_completed_request::Capabilities,
    },
};

use crate::{
    ContinueAsNew, Duration, Error, Exit, HistoryPages, Registry,
    command::IllegalState,
    env::{Env, lock},
    execution::{self, End, Execution},
    history::{History, Query, is_command_event},
    local::{self, LocalEvent, LocalLimits},
    matching::match_replay,
    registry::WorkflowResult,
    update::event_id,
};

pub(crate) const SDK_NAME: &str = "temporal-go";
/// The version of the Go SDK that this crate follows.
pub(crate) const SDK_VERSION: &str = "1.51.0";

/// The part of the workflow task timeout after which the worker asks for more time.
const HEARTBEAT_RATIO: f64 = 0.8;

#[derive(Clone, Debug, thiserror::Error)]
pub enum TaskError {
    #[error("{0}")]
    IllegalState(IllegalState),
    /// The replay led to other commands than those in the history.
    #[error("{0}")]
    Mismatch(String),
    #[error("unknown SDK flag: {0}")]
    UnknownFlag(u32),
    #[error("{0}")]
    Panic(String),
    #[error("{0}")]
    History(String),
    #[error("error sending workflow task heartbeat {0}")]
    Heartbeat(String),
}

impl TaskError {
    pub fn cause(&self) -> WorkflowTaskFailedCause {
        match self {
            Self::IllegalState(_) | Self::Mismatch(_) | Self::UnknownFlag(_) => {
                WorkflowTaskFailedCause::NonDeterministicError
            }
            _ => WorkflowTaskFailedCause::WorkflowWorkerUnhandledFailure,
        }
    }

    pub fn failure(&self) -> Failure {
        let (error_type, non_retryable) = match self {
            Self::IllegalState(_) | Self::Panic(_) => ("PanicError", true),
            Self::Mismatch(_) => ("historyMismatchError", false),
            Self::UnknownFlag(_) => ("unknownSdkFlagError", false),
            Self::Heartbeat(_) => ("workflowTaskHeartbeatError", false),
            Self::History(_) => ("", false),
        };
        Error::application(self.to_string(), error_type, non_retryable).into()
    }
}

/// What the worker says about itself.
#[derive(Clone, Default)]
pub struct WorkerOptions {
    pub namespace: String,
    pub identity: String,
    pub build_id: String,
    /// The worker deployment. Empty for a worker outside of one.
    pub deployment_name: String,
    pub use_versioning: bool,
    /// Where the next workflow task of a cached run goes. Empty if there is no cache.
    pub sticky_queue: String,
    pub sticky_timeout: Duration,
    /// The capabilities of the server.
    pub supports_sdk_metadata: bool,
    pub supports_build_id_versioning: bool,
    /// Only replays, and starts no local activities.
    pub replay_only: bool,
    pub(crate) local_limits: Option<Arc<LocalLimits>>,
}

impl WorkerOptions {
    pub(crate) fn checksum(&self) -> String {
        if self.supports_build_id_versioning {
            String::new()
        } else {
            self.build_id.clone()
        }
    }

    #[allow(deprecated)]
    pub(crate) fn deployment(&self) -> (Option<Deployment>, Option<WorkerDeploymentOptions>) {
        let deployment = Deployment {
            series_name: self.deployment_name.clone(),
            build_id: self.build_id.clone(),
        };
        let mode = if self.use_versioning {
            WorkerVersioningMode::Versioned
        } else {
            WorkerVersioningMode::Unversioned
        };
        let options = (!self.deployment_name.is_empty()).then(|| WorkerDeploymentOptions {
            deployment_name: self.deployment_name.clone(),
            build_id: self.build_id.clone(),
            worker_versioning_mode: mode as i32,
        });
        (Some(deployment), options)
    }

    pub(crate) fn version_stamp(&self) -> Option<WorkerVersionStamp> {
        Some(WorkerVersionStamp {
            build_id: self.build_id.clone(),
            use_versioning: self.use_versioning,
        })
    }

    /// The answer to a workflow task that could not be processed.
    #[allow(deprecated)]
    pub fn failed(
        &self,
        task: &PollWorkflowTaskQueueResponse,
        error: &TaskError,
    ) -> RespondWorkflowTaskFailedRequest {
        let (deployment, deployment_options) = self.deployment();
        RespondWorkflowTaskFailedRequest {
            task_token: task.task_token.clone(),
            cause: error.cause() as i32,
            failure: Some(error.failure()),
            identity: self.identity.clone(),
            binary_checksum: self.checksum(),
            namespace: self.namespace.clone(),
            resource_id: resource_id(task),
            worker_version: self.version_stamp(),
            deployment,
            deployment_options,
            ..Default::default()
        }
    }

    /// The answer to a query task.
    fn answer(
        &self,
        task: &PollWorkflowTaskQueueResponse,
        env: &Env,
        query: &WorkflowQuery,
    ) -> RespondQueryTaskCompletedRequest {
        let mut request = RespondQueryTaskCompletedRequest {
            task_token: task.task_token.clone(),
            namespace: self.namespace.clone(),
            poller_group_id: task.poller_group_id.clone(),
            ..Default::default()
        };
        match run_query(env, query) {
            Ok(answer) => {
                request.completed_type = QueryResultType::Answered as i32;
                request.query_result = Some(answer);
            }
            Err(message) => {
                request.completed_type = QueryResultType::Failed as i32;
                request.failure = Some(Error::application(message.as_str(), "", false).into());
                request.error_message = message;
            }
        }
        request
    }

    /// The answer to a query task that could not be processed.
    pub fn query_failed(
        &self,
        task: &PollWorkflowTaskQueueResponse,
        error: &TaskError,
    ) -> RespondQueryTaskCompletedRequest {
        RespondQueryTaskCompletedRequest {
            task_token: task.task_token.clone(),
            completed_type: QueryResultType::Failed as i32,
            error_message: error.to_string(),
            namespace: self.namespace.clone(),
            failure: Some(error.failure()),
            cause: error.cause() as i32,
            poller_group_id: task.poller_group_id.clone(),
            ..Default::default()
        }
    }
}

fn resource_id(task: &PollWorkflowTaskQueueResponse) -> String {
    let workflow_id = task
        .workflow_execution
        .as_ref()
        .map_or("", |e| &e.workflow_id);
    format!("workflow:{workflow_id}")
}

/// A workflow task as the server sent it, and access to the rest of its history.
pub struct WorkflowTask {
    pub response: PollWorkflowTaskQueueResponse,
    pub pages: Box<dyn HistoryPages>,
}

/// The answer to a workflow task.
#[derive(Debug)]
pub enum Completion {
    Task(Box<RespondWorkflowTaskCompletedRequest>),
    Query(Box<RespondQueryTaskCompletedRequest>),
}

/// What the server answers when it is asked for more time.
pub struct Heartbeat {
    /// Nothing if the workflow task is lost.
    pub task: Option<WorkflowTask>,
    pub reset_history_event_id: i64,
}

#[async_trait]
pub trait Responder: Send + Sync {
    /// Completes the workflow task and gets the next one at once.
    async fn heartbeat(
        &self,
        request: RespondWorkflowTaskCompletedRequest,
    ) -> Result<Heartbeat, String>;
}

/// A workflow run that can be kept between workflow tasks.
///
/// After an error or once it [`has ended`](Self::has_ended) it is of no use.
pub struct Run {
    registry: Arc<Registry>,
    options: Arc<WorkerOptions>,
    execution: Option<Execution>,
    previous_started_event_id: i64,
    last_handled_event_id: i64,
    new_commands: Vec<Command>,
    sdk_name: String,
    sdk_version: String,
    sdk_updated: bool,
}

fn first_event_type(task: &PollWorkflowTaskQueueResponse) -> Option<(i64, EventType)> {
    let event = task.history.as_ref()?.events.first()?;
    Some((event.event_id, event.event_type()))
}

pub(crate) fn has_full_history(task: &PollWorkflowTaskQueueResponse) -> bool {
    matches!(
        first_event_type(task),
        Some((_, EventType::WorkflowExecutionStarted))
    )
}

impl Run {
    pub fn new(registry: Arc<Registry>, options: Arc<WorkerOptions>) -> Self {
        Self {
            registry,
            options,
            execution: None,
            previous_started_event_id: 0,
            last_handled_event_id: 0,
            new_commands: Vec::new(),
            sdk_name: String::new(),
            sdk_version: String::new(),
            sdk_updated: false,
        }
    }

    /// Whether the run can go on with a task. A query with the full history needs a new one.
    pub fn accepts(&self, task: &PollWorkflowTaskQueueResponse) -> bool {
        if self.execution.is_none() {
            return false;
        }
        match first_event_type(task) {
            _ if task.query.is_some() => !has_full_history(task),
            Some((id, _)) => id == self.previous_started_event_id + 1,
            None => false,
        }
    }

    pub fn has_ended(&self) -> bool {
        self.execution
            .as_ref()
            .is_none_or(|execution| execution.ended.is_some())
    }

    /// The server dropped the last workflow task, which was only speculative.
    pub fn reset_history(&mut self, event_id: i64) {
        if event_id != 0 {
            // The events that scheduled and started it come again.
            self.last_handled_event_id -= 2;
            self.previous_started_event_id = event_id;
        }
    }

    /// Runs the workflow until it waits for something that is not a local activity. `task` is
    /// replaced when a heartbeat brings a new one. Returns nothing if the workflow task is lost.
    pub async fn process(
        &mut self,
        task: &mut WorkflowTask,
        responder: &dyn Responder,
    ) -> Result<Option<Completion>, TaskError> {
        loop {
            let start = Instant::now();
            if let Some(completion) = self.process_events(task).await? {
                return Ok(Some(completion));
            }
            let timeout = self.execution().map_or(Duration::ZERO, |execution| {
                lock(&execution.env).info.task_timeout
            });
            let heartbeat = start + timeout.to_std().mul_f64(HEARTBEAT_RATIO);
            if let Some(completion) = self
                .wait_for_local_activities(&task.response, heartbeat.into())
                .await?
            {
                return Ok(Some(completion));
            }
            let Some(Completion::Task(request)) = self.complete(&task.response, false) else {
                return Ok(None);
            };
            let next = responder
                .heartbeat(*request)
                .await
                .map_err(TaskError::Heartbeat)?;
            self.reset_history(next.reset_history_event_id);
            let Some(next) = next.task else {
                // The results of the local activities have nowhere to go.
                self.execution = None;
                return Ok(None);
            };
            *task = next;
        }
    }

    fn execution(&mut self) -> Option<&mut Execution> {
        self.execution.as_mut()
    }

    /// Nothing at the deadline.
    async fn wait_for_local_activities(
        &mut self,
        task: &PollWorkflowTaskQueueResponse,
        deadline: tokio::time::Instant,
    ) -> Result<Option<Completion>, TaskError> {
        loop {
            let Some(execution) = self.execution.as_mut() else {
                return Ok(None);
            };
            let event = tokio::select! {
                () = tokio::time::sleep_until(deadline) => return Ok(None),
                event = execution.local_results.recv() => event,
            };
            let (id, result) = match event {
                Some(LocalEvent::Finished { id, result }) => (id, result),
                Some(LocalEvent::TryAgain { id }) => {
                    let mut env = lock(&execution.env);
                    let limits = self.options.local_limits.as_ref();
                    let events = &execution.local_events;
                    local::start_again(&mut env, &id, &execution.registry, limits, events);
                    continue;
                }
                None => return Ok(None),
            };
            let backoff = {
                let env = lock(&execution.env);
                let Some(task) = env.local.iter().find(|task| task.id == id) else {
                    continue;
                };
                let backoff = result
                    .as_ref()
                    .err()
                    .and_then(|e| task.backoff(e, Utc::now()));
                if let Some(backoff) = backoff
                    && backoff <= env.info.task_timeout
                {
                    let events = execution.local_events.clone();
                    tokio::spawn(async move {
                        tokio::time::sleep(backoff.to_std()).await;
                        let _ = events.send(LocalEvent::TryAgain { id });
                    });
                    continue;
                }
                // Go records -1 ns for a non-retryable application failure under a retry
                // policy. Only positive marker backoffs schedule a workflow timer.
                let permanent = result
                    .as_ref()
                    .err()
                    .and_then(Error::application_info)
                    .is_some_and(|info| info.non_retryable);
                match backoff {
                    Some(delay) => delay,
                    None if permanent && task.options.retry_policy.is_some() => Duration(-1),
                    None => Duration::ZERO,
                }
            };
            execution.finish_local_activity(&id, result, backoff)?;
            if let Some(End::Broken(error)) = &execution.ended {
                return Err(error.clone());
            }
            if let Some(completion) = self.complete(task, true) {
                return Ok(Some(completion));
            }
        }
    }

    /// Gets a state that the task can go on from, if necessary by replaying the whole history.
    async fn prepare(&mut self, task: &mut WorkflowTask) -> Result<(), TaskError> {
        let stale = first_event_type(&task.response)
            .is_some_and(|(id, _)| id != self.previous_started_event_id + 1);
        if self.execution.is_some() && !stale {
            return Ok(());
        }
        self.execution = None;
        self.previous_started_event_id = 0;
        self.last_handled_event_id = 0;
        self.new_commands.clear();
        if !has_full_history(&task.response) {
            task.pages.restart().await.map_err(TaskError::History)?;
            let events = task.pages.next().await.map_err(TaskError::History)?;
            task.response.history.get_or_insert_default().events = events;
        }
        let started = task
            .response
            .history
            .as_ref()
            .and_then(|history| history.events.first());
        let info = execution::info(&task.response, started, &self.options.namespace)?;
        let flags_supported = self.options.supports_sdk_metadata;
        self.execution = Some(Execution::new(info, self.registry.clone(), flags_supported));
        Ok(())
    }

    /// Nothing if the workflow waits for local activities.
    async fn process_events(
        &mut self,
        task: &mut WorkflowTask,
    ) -> Result<Option<Completion>, TaskError> {
        let history = task.response.history.as_ref();
        if task.response.query.is_some() {
            if !task.response.queries.is_empty() {
                return Err(TaskError::History("invalid query workflow task".to_owned()));
            }
        } else if history.is_none_or(|history| history.events.is_empty()) {
            return Err(TaskError::History("nil or empty history".to_owned()));
        }
        self.prepare(task).await?;
        let WorkflowTask { response, pages } = task;
        if response.query.is_none() {
            self.previous_started_event_id = response.started_event_id;
        }
        let checks_replay = response.query.is_none() && has_full_history(response);
        let events = std::mem::take(&mut response.history.get_or_insert_default().events);
        let previous = response.previous_started_event_id;
        let mut messages = std::mem::take(&mut response.messages);
        let query = response.query.as_ref().map(|query| Query {
            query_type: &query.query_type,
            previous_started_event_id: previous,
        });
        // A run in memory is where the query wants it. Otherwise the replay has to get there.
        let mut reached_query = query.is_none() || events.is_empty();
        let mut history = History::new(
            events,
            pages.as_mut(),
            response.started_event_id,
            self.last_handled_event_id,
            query,
        );
        let Some(execution) = self.execution.as_mut() else {
            return Ok(None);
        };
        {
            let mut env = lock(&execution.env);
            env.local_attempts_completed = 0;
            env.local
                .iter_mut()
                .for_each(local::LocalTask::next_workflow_task);
            env.flags.mark_sent();
        }

        let replay_only = self.options.replay_only;
        // The replayer checks the end of a workflow too, but not after a panic.
        let stops = |execution: &Execution| match &execution.ended {
            None => false,
            Some(End::Broken(_)) => true,
            Some(End::Finished(_)) => !replay_only,
        };
        let mut replayed = Vec::new();
        let mut recorded = Vec::new();
        let mut replayed_messages = Vec::new();
        // How many commands there were before the last workflow task.
        let mut before_last = None;
        'batches: loop {
            let batch = history.next_batch().await?;
            let Some(last) = batch.events.last() else {
                break;
            };
            if history.is_beyond_query(last.event_id) {
                break;
            }
            if replay_only
                && last.event_type() == EventType::WorkflowTaskStarted
                && history.at_end()
            {
                // The events of the last commands are in the part that is not replayed.
                if let Some(count) = before_last {
                    replayed.truncate(count);
                }
                break;
            }
            let is_replayed = |id, is_command| -> bool { id <= previous || is_command };
            let replays = is_replayed(last.event_id, is_command_event(last));
            if replays {
                self.sdk_name.clone_from(&batch.sdk_name);
                self.sdk_version.clone_from(&batch.sdk_version);
            } else if self.sdk_name != SDK_NAME || self.sdk_version != SDK_VERSION {
                self.sdk_updated = true;
            }
            before_last = Some(replayed.len());
            let mut messages = if replays {
                recorded_updates(batch.accepted, &batch.admitted)?
            } else {
                let mut messages = std::mem::take(&mut messages);
                messages.extend(batch.admitted);
                messages
            };
            {
                let mut env = lock(&execution.env);
                env.flags.set(batch.flags.iter().copied());
                env.mutable_side_effects_recorded.clear();
            }

            let (local, other): (Vec<_>, Vec<_>) = batch
                .markers
                .iter()
                .partition(|event| is_local_activity(event));
            for marker in other {
                execution.process(marker, true, false)?;
                if stops(execution) {
                    break 'batches;
                }
            }
            let count = batch.events.len();
            for (position, event) in batch.events.iter().enumerate() {
                let is_command = is_command_event(event);
                let replaying = is_replayed(event.event_id, is_command);
                if checks_replay && is_command {
                    recorded.push(event.clone());
                }
                if event.event_type() == EventType::MarkerRecorded {
                    continue;
                }
                // Before the event come those that belong to one that this does not see.
                for message in take_up_to(&mut messages, event.event_id - 1) {
                    execution.receive(&message)?;
                    if stops(execution) {
                        break 'batches;
                    }
                }
                execution.process(event, replaying, !replaying && position + 1 == count)?;
                if event.event_type() == EventType::WorkflowTaskStarted
                    && event.event_id == previous
                {
                    reached_query = true;
                }
                if stops(execution) {
                    break 'batches;
                }
                for message in take_up_to(&mut messages, event.event_id) {
                    execution.receive(&message)?;
                    if stops(execution) {
                        break 'batches;
                    }
                }
            }
            for marker in local {
                execution.process(marker, true, false)?;
                if stops(execution) {
                    break 'batches;
                }
            }
            if replays {
                let mut env = lock(&execution.env);
                let commands = env.commands.take(true);
                let sent = std::mem::take(&mut env.updates.outbox);
                if checks_replay {
                    replayed.extend(commands);
                    replayed_messages.extend(sent);
                }
            }
            if response.query.is_some() && reached_query {
                break;
            }
        }
        self.last_handled_event_id = history.last_handled_event_id;

        let failed = matches!(
            &execution.ended,
            Some(End::Broken(_) | End::Finished(Err(_)))
        );
        if !reached_query && !failed {
            return Err(TaskError::History(format!(
                "cannot replay query {:?}: history did not reach workflow task started at event \
                 {previous}",
                response
                    .query
                    .as_ref()
                    .map_or("", |query| &query.query_type)
            )));
        }
        if checks_replay && !stops(execution) {
            let flags = &mut lock(&execution.env).flags;
            match_replay(&replayed, &recorded, &replayed_messages, flags)?;
        }
        if let Some(End::Broken(error)) = &execution.ended {
            return Err(error.clone());
        }
        Ok(self.complete(response, true))
    }

    /// Makes the answer to a workflow task. Nothing if it has to wait for local activities, which
    /// this starts.
    fn complete(&mut self, task: &PollWorkflowTaskQueueResponse, wait: bool) -> Option<Completion> {
        let execution = self.execution.as_mut()?;
        let mut env = lock(&execution.env);
        let waits = execution.ended.is_none() && task.query.is_none() && !env.local.is_empty();
        if waits && !self.options.replay_only {
            let limits = self.options.local_limits.as_ref();
            let events = &execution.local_events;
            local::start_new(&mut env, &execution.registry, limits, events);
            if wait {
                return None;
            }
        }
        self.new_commands.extend(env.commands.take(true));
        env.updates.forget_completed();
        let messages = std::mem::take(&mut env.updates.outbox);
        let mut commands = std::mem::take(&mut self.new_commands);
        if let Some(query) = &task.query {
            return Some(Completion::Query(Box::new(
                self.options.answer(task, &env, query),
            )));
        }
        let mut heartbeat = !wait;
        if let Some(End::Finished(result)) = &execution.ended {
            commands.push(close_command(&env, result));
            heartbeat = false;
        }
        let query_results = task
            .queries
            .iter()
            .map(|(id, query)| {
                let result = match run_query(&env, query) {
                    Ok(answer) => WorkflowQueryResult {
                        result_type: QueryResultType::Answered as i32,
                        answer: Some(answer),
                        ..Default::default()
                    },
                    Err(error_message) => WorkflowQueryResult {
                        result_type: QueryResultType::Failed as i32,
                        error_message,
                        ..Default::default()
                    },
                };
                (id.clone(), result)
            })
            .collect();
        let attempts = env
            .local
            .iter()
            .map(local::LocalTask::metered_attempts)
            .sum::<u32>();
        let mut sdk_metadata = WorkflowTaskCompletedMetadata {
            lang_used_flags: env.flags.new_flags(),
            ..Default::default()
        };
        if std::mem::take(&mut self.sdk_updated) {
            if self.sdk_name != SDK_NAME {
                sdk_metadata.sdk_name = SDK_NAME.to_owned();
            }
            if self.sdk_version != SDK_VERSION {
                sdk_metadata.sdk_version = SDK_VERSION.to_owned();
            }
            SDK_NAME.clone_into(&mut self.sdk_name);
            SDK_VERSION.clone_into(&mut self.sdk_version);
        }
        let options = &self.options;
        let (deployment, deployment_options) = options.deployment();
        let sticky_attributes =
            (!options.sticky_queue.is_empty()).then(|| StickyExecutionAttributes {
                worker_task_queue: Some(TaskQueue {
                    name: options.sticky_queue.clone(),
                    kind: TaskQueueKind::Sticky as i32,
                    normal_name: env.info.task_queue.clone(),
                }),
                schedule_to_start_timeout: Some(to_proto_duration(options.sticky_timeout)),
            });
        #[allow(deprecated)]
        let request = RespondWorkflowTaskCompletedRequest {
            task_token: task.task_token.clone(),
            commands,
            messages: messages.into_iter().map(|sent| sent.message).collect(),
            identity: options.identity.clone(),
            sticky_attributes,
            return_new_workflow_task: true,
            force_create_new_workflow_task: heartbeat,
            binary_checksum: options.checksum(),
            query_results,
            namespace: options.namespace.clone(),
            resource_id: resource_id(task),
            worker_version_stamp: options.version_stamp(),
            sdk_metadata: Some(sdk_metadata),
            metering_metadata: Some(MeteringMetadata {
                nonfirst_local_activity_execution_attempts: attempts + env.local_attempts_completed,
            }),
            capabilities: Some(Capabilities {
                discard_speculative_workflow_task_with_events: true,
            }),
            deployment,
            deployment_options,
            ..Default::default()
        };
        Some(Completion::Task(Box::new(request)))
    }
}

/// The updates that a replayed workflow task brought. For one that the server had admitted before, the
/// request is only in the event of the admission.
fn recorded_updates(
    mut accepted: Vec<Message>,
    admitted: &[Message],
) -> Result<Vec<Message>, TaskError> {
    for message in &mut accepted {
        let instance = &message.protocol_instance_id;
        // The last one counts if there are several.
        let admission = admitted
            .iter()
            .rfind(|admitted| admitted.protocol_instance_id == *instance);
        if let Some(admission) = admission {
            *message = admission.clone();
        }
        if message.body.is_none() {
            return Err(TaskError::History(format!(
                "missing body in message for update ID {}",
                message.protocol_instance_id
            )));
        }
    }
    Ok(accepted)
}

/// Removes the messages that the workflow may see after an event.
fn take_up_to(messages: &mut Vec<Message>, id: i64) -> Vec<Message> {
    let (taken, left) = std::mem::take(messages)
        .into_iter()
        .partition(|message| event_id(message) <= id);
    *messages = left;
    taken
}

fn is_local_activity(event: &temporal_proto::temporal::api::history::v1::HistoryEvent) -> bool {
    use temporal_proto::temporal::api::history::v1::history_event::Attributes as Event;
    matches!(
        &event.attributes,
        Some(Event::MarkerRecordedEventAttributes(marker))
            if marker.marker_name == crate::markers::LOCAL_ACTIVITY
    )
}

fn run_query(env: &Env, query: &WorkflowQuery) -> Result<Payloads, String> {
    if let Some(handler) = env.queries.get(&query.query_type) {
        return handler(query.query_args.as_ref(), env.replay_time);
    }
    let own = [
        "__stack_trace",
        "__open_sessions",
        "__temporal_workflow_metadata",
    ];
    if own.contains(&query.query_type.as_str()) {
        return Err(format!(
            "{} is not supported by this worker",
            query.query_type
        ));
    }
    let known: Vec<_> = own
        .into_iter()
        .chain(env.queries.keys().map(String::as_str))
        .collect();
    Err(format!(
        "unknown queryType {}. KnownQueryTypes=[{}]",
        query.query_type,
        known.join(" ")
    ))
}

/// Attributes that the workflow removed are not handed on. Nothing if none is left.
fn search_attributes(attributes: Option<&SearchAttributes>) -> Option<SearchAttributes> {
    let mut attributes = attributes?.clone();
    if attributes.indexed_fields.is_empty() {
        return Some(attributes);
    }
    attributes.indexed_fields.retain(|_, payload| {
        payload
            .metadata
            .get(ENCODING)
            .is_none_or(|e| e[..] != *encoding::NIL.as_bytes())
    });
    (!attributes.indexed_fields.is_empty()).then_some(attributes)
}

fn close_command(env: &Env, result: &WorkflowResult) -> Command {
    let (kind, attributes) = match result {
        Ok(result) => (
            CommandType::CompleteWorkflowExecution,
            Attributes::CompleteWorkflowExecutionCommandAttributes(
                CompleteWorkflowExecutionCommandAttributes {
                    result: result.clone(),
                },
            ),
        ),
        Err(Exit::Failed(error)) => match error.canceled_info() {
            Some(canceled) => (
                CommandType::CancelWorkflowExecution,
                Attributes::CancelWorkflowExecutionCommandAttributes(
                    CancelWorkflowExecutionCommandAttributes {
                        details: canceled.details.clone(),
                    },
                ),
            ),
            None => (
                CommandType::FailWorkflowExecution,
                Attributes::FailWorkflowExecutionCommandAttributes(
                    FailWorkflowExecutionCommandAttributes {
                        failure: Some(error.clone().into()),
                    },
                ),
            ),
        },
        Err(Exit::ContinueAsNew(next)) => (
            CommandType::ContinueAsNewWorkflowExecution,
            Attributes::ContinueAsNewWorkflowExecutionCommandAttributes(next_run(env, next)),
        ),
    };
    Command {
        command_type: kind as i32,
        attributes: Some(attributes),
        ..Default::default()
    }
}

#[allow(deprecated)]
fn next_run(env: &Env, next: &ContinueAsNew) -> ContinueAsNewWorkflowExecutionCommandAttributes {
    let info = &env.info;
    let or = |own: &String, default: &String| {
        if own.is_empty() {
            default.clone()
        } else {
            own.clone()
        }
    };
    let time = |own: Duration, default: Duration| {
        Some(to_proto_duration(if own.is_zero() { default } else { own }))
    };
    let task_queue = or(&next.task_queue, &info.task_queue);
    ContinueAsNewWorkflowExecutionCommandAttributes {
        workflow_type: Some(WorkflowType {
            name: or(&next.workflow_type, &info.workflow_type),
        }),
        input: next.input.clone(),
        header: Some(Default::default()),
        inherit_build_id: task_queue == info.task_queue,
        task_queue: Some(TaskQueue {
            name: task_queue,
            kind: TaskQueueKind::Normal as i32,
            ..Default::default()
        }),
        workflow_run_timeout: time(next.run_timeout, info.run_timeout),
        workflow_task_timeout: time(next.task_timeout, info.task_timeout),
        backoff_start_interval: (!next.backoff.is_zero()).then(|| to_proto_duration(next.backoff)),
        memo: info.memo.clone(),
        search_attributes: search_attributes(info.search_attributes.as_ref()),
        retry_policy: next
            .retry_policy
            .clone()
            .or_else(|| info.retry_policy.clone()),
        ..Default::default()
    }
}
