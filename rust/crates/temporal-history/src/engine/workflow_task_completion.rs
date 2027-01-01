//! Workflow tasks that a worker has completed or failed (`respondworkflowtaskcompleted`,
//! `respondworkflowtaskfailed`).
use super::commands::{Commands, Limits, Stop, TaskFailure};
use super::*;
use crate::time::{EPOCH, add, from_proto_timestamp, is_zero};
use crate::workflow::mutable_state::{
    WorkflowTask, WorkflowTaskCompletionLimits, WorkflowTaskFailure, WorkflowTaskStart,
};
use crate::workflow::update::AbortReason;
use prost::Message as _;
use std::collections::HashSet;
use temporal_common::enums::GoEnum;
use temporal_dynamicconfig::keys;
use temporal_persistence::PersistenceError;
use temporal_proto::temporal::api::common::v1::Payloads;
use temporal_proto::temporal::api::enums::v1::{
    VersioningBehavior, WorkerVersioningMode, WorkflowTaskFailedCause as Cause,
};
use temporal_proto::temporal::api::history::v1::History;
use temporal_proto::temporal::api::workflowservice::v1::{
    PollWorkflowTaskQueueResponse, RespondWorkflowTaskCompletedRequest,
};
use temporal_proto::temporal::server::api::enums::v1::WorkflowTaskType;
use temporal_proto::temporal::server::api::token::v1::Task as Token;
use temporal_worker_versioning::version;

const HISTORY_SERVICE: &str = "history-service";
/// Request ID of a task that the server starts together with the completion of the last one.
const INLINE_REQUEST: &str = "request-from-RespondWorkflowTaskCompleted";

/// The task of a token, if a worker has started it and it has not ended.
fn started_task(state: &MutableState, token: &Token) -> Result<WorkflowTask> {
    let is_same_start = |task: &WorkflowTask| match &token.started_time {
        Some(time) if !is_zero(task.started_time) => {
            from_proto_timestamp(Some(time)) == task.started_time
        }
        _ => true,
    };
    state
        .started_workflow_task()
        .filter(|task| {
            task.scheduled_event_id == token.scheduled_event_id
                && task.attempt == token.attempt
                && (token.started_event_id == EMPTY_EVENT_ID
                    || task.started_event_id == token.started_event_id)
                && is_same_start(task)
        })
        .ok_or_else(task_not_found)
}

fn task_not_found() -> Error {
    Error::not_found("Workflow task not found.")
}

/// Drops a versioning behavior that an unversioned worker sent.
fn normalize_versioning(request: &mut RespondWorkflowTaskCompletedRequest) -> Result<()> {
    if request.versioning_behavior == VersioningBehavior::Unspecified as i32 {
        return Ok(());
    }
    let is_versioned = match &request.deployment_options {
        None => version::deployment_if_valid(request.deployment.clone()).is_some(),
        Some(options) => match options.worker_versioning_mode() {
            WorkerVersioningMode::Versioned => true,
            WorkerVersioningMode::Unversioned => false,
            WorkerVersioningMode::Unspecified => {
                return Err(Error::invalid_argument(
                    "versioning behavior cannot be specified with an unspecified or unknown worker versioning mode",
                ));
            }
        },
    };
    if !is_versioned {
        request.versioning_behavior = VersioningBehavior::Unspecified as i32;
    }
    Ok(())
}

/// Reasons to fail a task whatever its commands are.
fn unacceptable(
    state: &MutableState,
    request: &RespondWorkflowTaskCompletedRequest,
    timed_out: bool,
) -> Option<TaskFailure> {
    let checksum = &request.binary_checksum;
    if state.namespace().bad_binary(checksum).is_some() {
        return Some(TaskFailure {
            cause: Cause::BadBinary,
            error: Some(format!("binary {checksum} is marked as bad deployment")),
            terminate: false,
        });
    }
    let behavior = state.effective_versioning_behavior();
    if !timed_out && state.has_exclusive_binding() && behavior == VersioningBehavior::AutoUpgrade {
        return Some(TaskFailure {
            cause: Cause::FeatureDisabled,
            error: Some(
                "auto-upgrade versioning behavior is not supported on single-session workers: set the pinned behavior on the workflow or the worker's default, or remove the workflow's auto-upgrade versioning override"
                    .to_owned(),
            ),
            terminate: false,
        });
    }
    None
}

/// The task that is returned to the worker with the answer to its completion.
fn poll_response(
    key: &WorkflowKey,
    started: &api::RecordWorkflowTaskStartedResponse,
    history: History,
) -> PollWorkflowTaskQueueResponse {
    let token = Token {
        namespace_id: key.namespace_id.clone(),
        workflow_id: key.workflow_id.clone(),
        run_id: key.run_id.clone(),
        scheduled_event_id: started.scheduled_event_id,
        started_event_id: started.started_event_id,
        started_time: started.started_time,
        attempt: started.attempt,
        clock: started.clock,
        version: started.version,
        ..Default::default()
    };
    PollWorkflowTaskQueueResponse {
        task_token: token.encode_to_vec().into(),
        workflow_execution: Some(WorkflowExecution {
            workflow_id: key.workflow_id.clone(),
            run_id: key.run_id.clone(),
        }),
        workflow_type: started.workflow_type.clone(),
        previous_started_event_id: started.previous_started_event_id,
        started_event_id: started.started_event_id,
        attempt: started.attempt,
        history: Some(history),
        workflow_execution_task_queue: started.workflow_execution_task_queue.clone(),
        scheduled_time: started.scheduled_time,
        started_time: started.started_time,
        queries: started.queries.clone(),
        messages: started.messages.clone(),
        ..Default::default()
    }
}

impl WorkflowApi {
    pub async fn respond_workflow_task_completed(
        &self,
        token: Token,
        req: api::RespondWorkflowTaskCompletedRequest,
    ) -> Result<api::RespondWorkflowTaskCompletedResponse> {
        self.complete_with_matching(token, req, None, None).await
    }

    pub(crate) async fn complete_with_matching(
        &self,
        token: Token,
        req: api::RespondWorkflowTaskCompletedRequest,
        matching: Option<&dyn super::eager::MatchingService>,
        endpoints: Option<&temporal_persistence::manager::NexusEndpointManager>,
    ) -> Result<api::RespondWorkflowTaskCompletedResponse> {
        let mut request = req
            .complete_request
            .ok_or_else(|| Error::invalid_argument("Missing completion request."))?;
        if token.namespace_id != req.namespace_id
            || token.workflow_id.is_empty()
            || token.run_id.is_empty()
        {
            return Err(Error::invalid_argument("invalid task token"));
        }
        let shard = self.shard()?;
        // Go checks ownership before looking up even a closed or stale task.
        Self::active_namespace(&shard, &req.namespace_id).await?;
        let events = super::updates::loader(shard.as_ref());
        let key = WorkflowKey::new(&token.namespace_id, &token.workflow_id, &token.run_id);
        let mut lease = self.located(&shard, key.clone(), token.clock).await?;
        let state = lease.state().expect("loaded");
        if !state.is_running() {
            return Err(task_not_found());
        }
        let mut task = match started_task(state, &token) {
            Ok(task) if token.version == 0 || task.version == token.version => task,
            _ => {
                // A stale completion has not mutated the run. Preserve the current
                // task and its update waiters, as Go does with releaseLeaseWithError=false.
                lease.release()?;
                return Err(task_not_found());
            }
        };
        let original = task.clone();
        let namespace = state.namespace().name().to_owned();
        let sticky = request.sticky_attributes.as_ref();
        let sticky = sticky.and_then(|sticky| sticky.worker_task_queue.as_ref());
        let bound = state.session_worker_queue();
        if !bound.is_empty() && sticky.is_some_and(|queue| queue.name != bound) {
            return Err(Error::invalid_argument(
                "workflow is bound to another session worker",
            ));
        }
        let force = request.force_create_new_workflow_task;
        if state.is_paused() && force {
            return Err(ServiceError::failed_precondition(
                "Workflow is paused and force create new workflow task is not allowed.",
            )
            .into());
        }
        normalize_versioning(&mut request)?;
        let mut overflow = false;
        let mut _reservation = None;
        let mut prefix = Vec::new();
        if request.intermediate_page || request.page_number > 0 {
            use crate::workflow::completion_pages::{Action, Pages};
            if !keys::ENABLE_WORKFLOW_TASK_COMPLETION_PAGINATION
                .get(&self.dynamic)
                .value(&namespace)
            {
                lease.release()?;
                return Err(ServiceError::failed_precondition(format!(
                    "workflow task completion pagination is disabled for this namespace {namespace}"
                ))
                .into());
            }
            match Pages::apply(
                lease.completion_pages(),
                &task,
                &namespace,
                &mut request,
                &self.dynamic,
            ) {
                Ok(Action::Buffered) => {
                    lease.release()?;
                    return Ok(Default::default());
                }
                Ok(Action::Merged(pages, commands)) => {
                    _reservation = Some(pages);
                    prefix = commands;
                }
                Ok(Action::Overflow) => overflow = true,
                Err(err) => {
                    lease.release()?;
                    return Err(err);
                }
            }
        }
        let state = lease.state().expect("loaded");

        // A worker can keep a task that makes no progress alive only for so long.
        let is_heartbeat = force
            && prefix.is_empty()
            && request.commands.is_empty()
            && request.messages.is_empty();
        let timed_out = is_heartbeat && {
            let timeout = keys::WORKFLOW_TASK_HEARTBEAT_TIMEOUT
                .get(&self.dynamic)
                .value(&namespace);
            let since = task.original_scheduled_time;
            since > EPOCH && state.now() > add(since, timeout)
        };
        let completed = if timed_out {
            let event = state.add_workflow_task_timed_out(&mut task)?;
            state.clear_sticky_task_queue(StickyClearReason::WorkflowTaskFailure);
            event
        } else {
            let limits = WorkflowTaskCompletionLimits {
                max_reset_points: usize::try_from(
                    keys::HISTORY_MAX_AUTO_RESET_POINTS
                        .get(&self.dynamic)
                        .value(&namespace),
                )
                .unwrap_or(0),
                max_search_attribute_value_size: usize::try_from(
                    keys::SEARCH_ATTRIBUTES_SIZE_OF_VALUE_LIMIT
                        .get(&self.dynamic)
                        .value(&namespace),
                )
                .unwrap_or(0),
            };
            state.add_workflow_task_completed(&mut task, &request, limits)?
        };
        let sticky = request.sticky_attributes.as_ref();
        match sticky.and_then(|sticky| Some((sticky, sticky.worker_task_queue.as_ref()?))) {
            None => {
                state.clear_sticky_task_queue(StickyClearReason::CacheDisabled);
            }
            Some((sticky, queue)) if state.deployment_transition().is_none() => {
                state.set_sticky_task_queue(&queue.name, sticky.schedule_to_start_timeout)?;
            }
            Some(_) => {}
        }

        let mut buffered = state.has_buffered_events();
        let mut activity_canceled = false;
        let mut activity_tasks = Vec::new();
        let mut next = None;
        let mut effects = WriteEffects::default();
        let mut failure = if overflow {
            Some(TaskFailure {
                cause: Cause::RequestTooLarge,
                error: Some(
                    "workflow task completion buffer size exceeds the per-workflow limit"
                        .to_owned(),
                ),
                terminate: true,
            })
        } else {
            unacceptable(state, &request, timed_out)
        };
        let (state, updates) = self.update_registry(&mut lease, shard.as_ref(), &events);
        if failure.is_none() {
            let limits = Limits::new(&self.dynamic, &namespace);
            let mut commands = Commands {
                endpoints,
                dynamic: &self.dynamic,
                versions: self.reset_versions.as_deref(),
                search: self.search.as_deref(),
                shard: shard.as_ref(),
                limits: &limits,
                state: &mut *state,
                updates,
                events: &events,
                effects: &mut effects,
                messages: std::mem::take(&mut request.messages),
                completed: completed.as_ref().map_or(EMPTY_EVENT_ID, |e| e.event_id),
                identity: &request.identity,
                buffered,
                activity_canceled: false,
                next: None,
                children: HashSet::new(),
                worker_commands: Default::default(),
                eager_enabled: keys::ENABLE_ACTIVITY_EAGER_EXECUTION
                    .get(&self.dynamic)
                    .value(&namespace),
                eager: Vec::new(),
            };
            // Speculative task bookkeeping above sees the final request as sent.
            if !prefix.is_empty() {
                prefix.append(&mut request.commands);
                request.commands = prefix;
            }
            let result = Box::pin(commands.run(&request.commands)).await;
            if result.is_ok() && !commands.eager.is_empty() && commands.state.is_running() {
                let check = keys::ENABLE_ACTIVITY_EAGER_DISPATCH_CHECK
                    .get(&self.dynamic)
                    .value(&namespace);
                activity_tasks = Box::pin(super::eager::dispatch(
                    commands.state,
                    shard.as_ref(),
                    &request,
                    std::mem::take(&mut commands.eager),
                    check,
                    matching,
                ))
                .await?;
            }
            buffered = commands.buffered;
            activity_canceled = commands.activity_canceled;
            next = commands.next.take();
            match result {
                Ok(()) => {}
                Err(Stop::Fail(stop)) => failure = Some(*stop),
                Err(Stop::Abort(error)) => return Err(error),
            }
        }
        if let Some(failure) = &failure {
            drop(std::mem::take(&mut effects));
            // Callers may retry, but not because the registry is gone.
            updates.abort(AbortReason::WorkflowTaskFailed);
            tracing::info!(
                message = failure.message(),
                workflow_id = key.workflow_id,
                run_id = key.run_id,
                attempt = original.attempt,
                "failing the workflow task"
            );
            if original.attempt > 1 && failure.cause != Cause::UnhandledCommand {
                // The task times out, so that a worker that keeps failing does so slowly.
                return Err(Error::invalid_argument(failure.message()));
            }
            next = None;
            lease.clear();
            lease = lease
                .load_ready(shard.clone(), (self.settings)(&key.namespace_id))
                .await?;
            let state = lease.state().expect("loaded");
            state.add_workflow_task_failed(
                &mut original.clone(),
                WorkflowTaskFailure {
                    cause: failure.cause,
                    failure: Some(temporal_common::failure::server(failure.message(), false)),
                    identity: request.identity.clone(),
                    binary_checksum: request.binary_checksum.clone(),
                    ..Default::default()
                },
            )?;
            if failure.terminate {
                state.flush_buffered_events();
                let reason = failure.message();
                state.terminate_workflow(&reason, None, HISTORY_SERVICE, false, Vec::new())?;
            }
        } else {
            if !state.is_running() {
                // Accepted updates always belong to this run, even if another one follows.
                updates.abort_accepted(AbortReason::WorkflowCompleted, &mut effects.0);
            } else if !force {
                updates.reject_unprocessed(&mut effects.0);
            }
        }

        let (state, updates) = self.update_registry(&mut lease, shard.as_ref(), &events);
        // Only a task that goes through Matching reaches the new version or binds a worker.
        let needs_matching = state.deployment_transition().is_some()
            || (state.session_worker_queue().is_empty() && state.has_pending_session_activities());
        // Go uses a speculative task if there are only updates to send.
        let needs_task = state.is_running()
            && !state.is_paused()
            && (force
                || failure.is_some()
                || buffered
                || activity_canceled
                || needs_matching
                || updates.has_outgoing_messages(true));
        let mut started = None;
        if needs_task {
            let assigned = state.execution_info().assigned_build_id.clone();
            // Without an assigned build ID, the stamp belongs to the first form of versioning.
            let stamp = request
                .worker_version_stamp
                .clone()
                .filter(|stamp| !stamp.use_versioning || !assigned.is_empty());
            let other_build = stamp
                .as_ref()
                .is_some_and(|stamp| stamp.use_versioning && stamp.build_id != assigned);
            let inline = request.return_new_workflow_task
                && failure.is_none()
                && !needs_matching
                && !other_build;
            let kind = WorkflowTaskType::Normal;
            let task = if is_heartbeat && !timed_out {
                let since = original.original_scheduled_time;
                state.add_workflow_task_scheduled_as_heartbeat(inline, since, kind)?
            } else {
                state.add_workflow_task_scheduled(inline, kind)?
            };
            if inline {
                let start = WorkflowTaskStart {
                    scheduled_event_id: task.scheduled_event_id,
                    request_id: INLINE_REQUEST.to_owned(),
                    task_queue: task.task_queue,
                    identity: request.identity.clone(),
                    version_stamp: stamp,
                    too_many_updates: updates.suggest_continue_as_new(),
                    target_revision_number: -1,
                    worker_control_queue: original.worker_control_queue.clone(),
                    session_info: state.session_info(),
                    ..Default::default()
                };
                started = Some(state.add_workflow_task_started(start)?.1);
            }
        }
        let closed = (!state.is_running()).then_some(if next.is_some() {
            AbortReason::WorkflowContinuing
        } else {
            AbortReason::WorkflowCompleted
        });
        // Without an event there were no commands: the worker only rejected the updates of a
        // speculative task, and nothing of that is written.
        let must_persist = completed.is_some() || failure.is_some() || needs_task;
        let persisted = if must_persist {
            state.prepare_callback_workflow_task()?;
            let write = next.map_or(
                Write::Update(UpdateWorkflowMode::UpdateCurrent),
                Write::ContinueAsNew,
            );
            lease
                .persist(
                    shard.as_ref(),
                    write,
                    TransactionPolicy::Active,
                    None,
                    effects,
                )
                .await
        } else {
            effects.0.apply();
            Ok(lease)
        };
        let mut lease = match persisted {
            Err(Error::Persistence(PersistenceError::TransactionSizeLimit(message))) => {
                self.terminate_oversized(&shard, key, &message).await?;
                return Err(PersistenceError::TransactionSizeLimit(message).into());
            }
            persisted => persisted?,
        };
        let (state, updates) = self.update_registry(&mut lease, shard.as_ref(), &events);
        if let Some(reason) = closed {
            // What is left arrived while the worker was processing the task.
            updates.abort(reason);
        }
        super::query::complete(
            state.query_registry(),
            request.query_results,
            needs_task,
            keys::BLOB_SIZE_LIMIT_ERROR
                .get(&self.dynamic)
                .value(&namespace),
        );
        if timed_out {
            lease.release()?;
            return Err(Error::not_found("workflow task heartbeat timeout"));
        }
        if let Some(failure) = failure {
            lease.release()?;
            return Err(Error::invalid_argument(failure.message()));
        }
        let mut response = api::RespondWorkflowTaskCompletedResponse {
            activity_tasks,
            ..Default::default()
        };
        if completed.is_none() {
            // The events of a speculative task are gone, so the worker has to forget them.
            response.reset_history_event_id = state
                .execution_info()
                .last_completed_workflow_task_started_event_id;
        }
        let Some(task) = started else {
            lease.release()?;
            return Ok(response);
        };
        // A heartbeat leaves the updates with the worker.
        let mut started =
            super::tasks::started_response(state, updates, task, &request.identity, !force)?;
        // The worker that gets the task has just processed the previous one.
        started.sticky_execution_enabled = true;
        lease.release()?;
        let mut history = History {
            events: super::tasks::read_history(shard.as_ref(), &started, true).await?,
        };
        self.translate_events(&mut history.events, &namespace)
            .await?;
        response.new_workflow_task = Some(poll_response(&key, &started, history));
        response.started_response = Some(started);
        Ok(response)
    }

    /// The database refused the transaction. The worker would only send it again, so end the run.
    async fn terminate_oversized(
        &self,
        shard: &Arc<dyn ShardContext>,
        key: WorkflowKey,
        error: &str,
    ) -> Result<()> {
        let mut lease = self.running(shard, key, None).await?;
        let details = temporal_common::payload::encode(error)
            .map_err(|error| Error::internal(error.to_string()))?;
        lease.state().expect("loaded").terminate_workflow(
            "Transaction size exceeds limit.",
            Some(Payloads {
                payloads: vec![details],
            }),
            HISTORY_SERVICE,
            false,
            Vec::new(),
        )?;
        self.persist_update(shard, lease).await
    }

    pub(super) async fn persist_update(
        &self,
        shard: &Arc<dyn ShardContext>,
        lease: Lease,
    ) -> Result<()> {
        lease
            .persist(
                shard.as_ref(),
                Write::Update(UpdateWorkflowMode::UpdateCurrent),
                TransactionPolicy::Active,
                None,
                WriteEffects::default(),
            )
            .await?
            .release()
    }

    pub async fn respond_workflow_task_failed(
        &self,
        token: Token,
        req: api::RespondWorkflowTaskFailedRequest,
    ) -> Result<api::RespondWorkflowTaskFailedResponse> {
        let request = req
            .failed_request
            .ok_or_else(|| Error::invalid_argument("Missing workflow task failure."))?;
        if token.namespace_id != req.namespace_id || token.workflow_id.is_empty() {
            return Err(Error::invalid_argument("invalid task token"));
        }
        let shard = self.shard()?;
        let key = WorkflowKey::new(&token.namespace_id, &token.workflow_id, &token.run_id);
        let mut lease = self.running(&shard, key, token.clock).await?;
        let state = lease.state().expect("loaded");
        let mut task = started_task(state, &token)?;
        if task.version != 0 && task.version != token.version {
            return Err(task_not_found());
        }
        if task.attempt > 1
            && keys::ENABLE_DROP_REPEATED_WORKFLOW_TASK_FAILURES
                .get(&self.dynamic)
                .value(state.namespace().name())
        {
            lease.release()?;
            return Ok(Default::default());
        }
        let cause = request.cause();
        if cause == Cause::GrpcMessageTooLarge {
            state.terminate_workflow(&cause.go_name(), None, HISTORY_SERVICE, false, Vec::new())?;
        } else {
            let assigned = !state.execution_info().assigned_build_id.is_empty();
            let failure = WorkflowTaskFailure {
                cause,
                failure: request.failure,
                identity: request.identity,
                // Without an assigned build ID, the stamp belongs to the first form of versioning.
                version_stamp: request
                    .worker_version
                    .filter(|stamp| !stamp.use_versioning || assigned),
                binary_checksum: request.binary_checksum,
                ..Default::default()
            };
            state.add_workflow_task_failed(&mut task, failure)?;
            if !state.has_pending_workflow_task() && !state.is_paused() {
                state.add_workflow_task_scheduled(false, WorkflowTaskType::Normal)?;
            }
        }
        self.persist_update(&shard, lease).await?;
        Ok(Default::default())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use temporal_proto::temporal::api::deployment::v1::{Deployment, WorkerDeploymentOptions};

    #[test]
    fn only_versioned_workers_set_a_versioning_behavior() {
        let pinned = VersioningBehavior::Pinned as i32;
        let normalized = |mode: Option<WorkerVersioningMode>, deployment| {
            let mut request = RespondWorkflowTaskCompletedRequest {
                versioning_behavior: pinned,
                deployment_options: mode.map(|mode| WorkerDeploymentOptions {
                    worker_versioning_mode: mode as i32,
                    ..Default::default()
                }),
                deployment,
                ..Default::default()
            };
            normalize_versioning(&mut request).map(|()| request.versioning_behavior)
        };
        let deployment = Deployment {
            series_name: "series".into(),
            build_id: "build".into(),
        };
        assert_eq!(normalized(None, None).unwrap(), 0);
        assert_eq!(normalized(None, Some(deployment)).unwrap(), pinned);
        let mode = Some(WorkerVersioningMode::Versioned);
        assert_eq!(normalized(mode, None).unwrap(), pinned);
        let mode = Some(WorkerVersioningMode::Unversioned);
        assert_eq!(normalized(mode, None).unwrap(), 0);
        assert!(normalized(Some(WorkerVersioningMode::Unspecified), None).is_err());
    }
}
