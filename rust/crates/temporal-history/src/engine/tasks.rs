//! Workflow task delivery for normal, unversioned workers.
use super::*;
use crate::time::to_proto_timestamp;
use crate::workflow::mutable_state::{WorkflowTaskCompletionLimits, WorkflowTaskStart};
use temporal_common::error::ErrorKind;
use temporal_persistence::manager::history::ReadHistoryBranchRequest;
use temporal_proto::temporal::api::common::v1::WorkflowType;
use temporal_proto::temporal::api::enums::v1::TaskQueueKind;
use temporal_proto::temporal::api::history::v1::{
    History, WorkflowExecutionCompletedEventAttributes,
};
use temporal_proto::temporal::api::session::v1::SessionInfo;
use temporal_proto::temporal::api::taskqueue::v1::TaskQueue;
use temporal_proto::temporal::server::api::enums::v1::WorkflowTaskType;
use temporal_proto::temporal::server::api::token::v1::Task;

impl WorkflowApi {
    pub async fn record_workflow_task_started(
        &self,
        req: api::RecordWorkflowTaskStartedRequest,
    ) -> Result<api::RecordWorkflowTaskStartedResponse> {
        let shard = self.shard()?;
        let poll = req
            .poll_request
            .ok_or_else(|| Error::invalid_argument("Missing poll request."))?;
        let mut lease = self
            .running(
                &shard,
                key(req.namespace_id, req.workflow_execution)?,
                req.clock,
            )
            .await?;
        let state = lease.state().expect("loaded");
        let task = state
            .workflow_task_by_id(req.scheduled_event_id)
            .filter(|t| t.scheduled_event_id > 0)
            .ok_or_else(|| Error::not_found("Workflow task not found."))?;
        if task.stamp != req.stamp {
            return Err(ServiceError::new(
                ErrorKind::ObsoleteMatchingTask,
                "Workflow task stamp mismatch",
            )
            .into());
        }
        super::session::check_worker(state, &poll)?;
        let replay = task.started_event_id != EMPTY_EVENT_ID;
        let task = if replay {
            if task.request_id != req.request_id {
                return Err(ServiceError::task_already_started("Workflow").into());
            }
            task
        } else {
            if poll
                .worker_version_capabilities
                .as_ref()
                .is_some_and(|caps| caps.use_versioning)
                || poll
                    .deployment_options
                    .as_ref()
                    .is_some_and(|options| options.worker_versioning_mode > 1)
                || !req.limiters.is_empty()
            {
                return Err(Error::NotPorted("versioned or limited workflow dispatch"));
            }
            super::session::check_queue(state, &poll)?;
            let session_info = super::session::worker_queue(&poll)
                .filter(|(queue, _)| !queue.is_empty())
                .map(|(queue, exclusive_worker)| SessionInfo {
                    exclusive_worker,
                    worker_queue: queue.to_owned(),
                });
            let (_, task) = state.add_workflow_task_started(WorkflowTaskStart {
                scheduled_event_id: req.scheduled_event_id,
                request_id: req.request_id,
                task_queue: poll.task_queue.clone(),
                session_info,
                identity: poll.identity.clone(),
                redirect_info: req.build_id_redirect_info,
                target_deployment_version: req.target_deployment_version,
                target_revision_number: req.task_dispatch_revision_number,
                worker_control_queue: poll.worker_control_task_queue.clone(),
                ..Default::default()
            })?;
            let is_bound_anew = super::session::bind(state, &poll)?;
            // A speculative task stays in memory if its start changed nothing else.
            if task.kind != WorkflowTaskType::Speculative || is_bound_anew || state.is_dirty() {
                state.prepare_callback_workflow_task()?;
                lease = lease
                    .persist(
                        shard.as_ref(),
                        Write::Update(UpdateWorkflowMode::UpdateCurrent),
                        TransactionPolicy::Active,
                        None,
                        WriteEffects::default(),
                    )
                    .await?;
            }
            task
        };
        let state = lease.state().expect("loaded");
        let info = state.execution_info();
        let previous = info.last_completed_workflow_task_started_event_id;
        let sticky = state.is_sticky_task_queue_set();
        let is_partial = sticky && !super::session::has_no_cache(state, &poll);
        let token = state.current_branch_token()?.to_vec();
        let mut response = api::RecordWorkflowTaskStartedResponse {
            workflow_type: Some(WorkflowType {
                name: info.workflow_type_name.clone(),
            }),
            previous_started_event_id: previous,
            scheduled_event_id: task.scheduled_event_id,
            started_event_id: task.started_event_id,
            next_event_id: state.next_event_id(),
            attempt: task.attempt,
            sticky_execution_enabled: sticky,
            workflow_execution_task_queue: Some(TaskQueue {
                name: info.task_queue.clone(),
                kind: TaskQueueKind::Normal as i32,
                ..Default::default()
            }),
            branch_token: token.clone().into(),
            scheduled_time: Some(to_proto_timestamp(task.scheduled_time)),
            started_time: Some(to_proto_timestamp(task.started_time)),
            clock: task.started_clock,
            version: task.version,
            ..Default::default()
        };
        let registry = state.query_registry();
        for id in registry.buffered_ids() {
            if let Ok(query) = registry.query(&id) {
                response.queries.insert(id, query);
            }
        }
        // The write above may have turned a speculative task into a normal one with events.
        let is_speculative = state
            .pending_workflow_task()
            .is_some_and(|task| task.kind == WorkflowTaskType::Speculative);
        if state.is_transient_workflow_task() || is_speculative {
            response.transient_workflow_task =
                Some(state.transient_workflow_task_info(&task, &poll.identity));
        }
        let events = super::updates::loader(shard.as_ref());
        let (_, updates) = self.update_registry(&mut lease, shard.as_ref(), &events);
        // Updates that were sent and not answered belong to a workflow task that is lost.
        response.messages = updates.send(true, task.started_event_id);
        lease.release()?;
        let mut read = ReadHistoryBranchRequest {
            shard_id: shard.shard_id(),
            branch_token: token,
            min_event_id: if is_partial { previous + 1 } else { 1 },
            max_event_id: response.next_event_id,
            page_size: 256,
            next_page_token: Vec::new(),
        };
        let mut events = Vec::new();
        while read.min_event_id < read.max_event_id {
            let page = shard
                .services()
                .execution_manager
                .read_history_branch(&read)
                .await?;
            events.extend(page.history_events);
            if page.next_page_token.is_empty() {
                break;
            }
            read.next_page_token = page.next_page_token;
        }
        if let Some(transient) = &response.transient_workflow_task {
            events.extend(transient.history_suffix.iter().cloned());
        }
        response.history = Some(History { events });
        Ok(response)
    }

    pub async fn respond_workflow_task_completed(
        &self,
        token: Task,
        req: api::RespondWorkflowTaskCompletedRequest,
    ) -> Result<api::RespondWorkflowTaskCompletedResponse> {
        use temporal_proto::temporal::api::command::v1::command::Attributes;
        let request = req
            .complete_request
            .ok_or_else(|| Error::invalid_argument("Missing completion request."))?;
        if token.namespace_id != req.namespace_id
            || token.workflow_id.is_empty()
            || token.run_id.is_empty()
        {
            return Err(Error::invalid_argument("invalid task token"));
        }
        if request.force_create_new_workflow_task {
            return Err(Error::NotPorted("workflow task heartbeat"));
        }
        let shard = self.shard()?;
        let key = WorkflowKey::new(token.namespace_id, token.workflow_id, token.run_id);
        let mut lease = self.running(&shard, key, token.clock).await?;
        let state = lease.state().expect("loaded");
        let mut task = state
            .started_workflow_task()
            .filter(|t| {
                t.scheduled_event_id == token.scheduled_event_id
                    && t.attempt == token.attempt
                    && (token.started_event_id == 0 || t.started_event_id == token.started_event_id)
                    && (token.version == 0 || t.version == token.version)
            })
            .ok_or_else(|| Error::not_found("Workflow task not found."))?;
        if !state.execution_info().cron_schedule.is_empty() {
            return Err(Error::NotPorted("cron continuation"));
        }
        let buffered = state.has_buffered_events();
        let sticky = request.sticky_attributes.as_ref();
        let sticky_queue = sticky.and_then(|sticky| sticky.worker_task_queue.as_ref());
        let bound = state.session_worker_queue();
        if !bound.is_empty() && sticky_queue.is_some_and(|queue| queue.name != bound) {
            return Err(Error::invalid_argument(
                "workflow is bound to another session worker",
            ));
        }
        // There is no event if the worker only rejected the updates of a speculative task. Then
        // there are no commands either.
        let completed = state.add_workflow_task_completed(
            &mut task,
            &request,
            WorkflowTaskCompletionLimits::NONE,
        )?;
        let completed_id = completed
            .as_ref()
            .map_or(EMPTY_EVENT_ID, |event| event.event_id);
        if let Some(queue) = sticky_queue {
            let timeout = sticky.and_then(|sticky| sticky.schedule_to_start_timeout);
            state.set_sticky_task_queue(&queue.name, timeout)?;
        } else {
            state.clear_sticky_task_queue(StickyClearReason::CacheDisabled);
        }
        let events = super::updates::loader(shard.as_ref());
        let (state, updates) = self.update_registry(&mut lease, shard.as_ref(), &events);
        let mut effects = WriteEffects::default();
        let mut messages = request.messages;
        let mut write = Write::Update(UpdateWorkflowMode::UpdateCurrent);
        let mut children = std::collections::HashSet::new();
        for (index, command) in request.commands.iter().enumerate() {
            match &command.attributes {
                Some(Attributes::ProtocolMessageCommandAttributes(protocol)) => {
                    let index = messages
                        .iter()
                        .position(|m| m.id == protocol.message_id)
                        .ok_or_else(|| Error::invalid_argument("missing protocol message"))?;
                    let message = messages.remove(index);
                    super::updates::process(state, updates, &events, &mut effects, &message)
                        .await?;
                }
                Some(Attributes::ContinueAsNewWorkflowExecutionCommandAttributes(command))
                    if !buffered =>
                {
                    if index + 1 != request.commands.len() {
                        return Err(Error::invalid_argument(
                            "ContinueAsNew must be the last command",
                        ));
                    }
                    write = super::continuation::prepare(
                        shard.as_ref(),
                        state,
                        completed_id,
                        command.clone(),
                    )
                    .await?;
                }
                Some(Attributes::StartChildWorkflowExecutionCommandAttributes(command)) => {
                    children.insert(command.workflow_id.as_str());
                    super::child::initiate(state, completed_id, command.clone())?;
                }
                Some(Attributes::RequestCancelExternalWorkflowExecutionCommandAttributes(
                    command,
                )) => {
                    let namespaces = &shard.services().namespaces;
                    let limits = super::external::Limits::new(&self.dynamic);
                    let target = super::external::validate_cancel(
                        state, namespaces, &limits, &children, command,
                    )
                    .await?;
                    let request_id = uuid::Uuid::new_v4().to_string();
                    state.add_request_cancel_external_initiated(
                        completed_id,
                        request_id,
                        command.clone(),
                        target,
                    )?;
                }
                Some(Attributes::SignalExternalWorkflowExecutionCommandAttributes(command)) => {
                    let namespaces = &shard.services().namespaces;
                    let limits = super::external::Limits::new(&self.dynamic);
                    let target =
                        super::external::validate_signal(state, namespaces, &limits, command)
                            .await?;
                    let request_id = uuid::Uuid::new_v4().to_string();
                    state.add_signal_external_initiated(
                        completed_id,
                        request_id,
                        command.clone(),
                        target,
                    )?;
                }
                Some(Attributes::StartTimerCommandAttributes(timer)) => {
                    state.add_timer_started(completed_id, timer.clone())?;
                }
                Some(Attributes::ModifyWorkflowPropertiesCommandAttributes(properties)) => {
                    state.add_workflow_properties_modified(completed_id, properties.clone())?;
                }
                Some(Attributes::CancelTimerCommandAttributes(timer)) => {
                    state.add_timer_canceled(
                        completed_id,
                        timer.timer_id.clone(),
                        request.identity.clone(),
                    )?;
                }
                Some(Attributes::CancelWorkflowExecutionCommandAttributes(cancel)) if !buffered => {
                    state.add_workflow_execution_canceled(temporal_proto::temporal::api::history::v1::WorkflowExecutionCanceledEventAttributes {
                workflow_task_completed_event_id: completed_id,
                details: cancel.details.clone(),
            })?;
                }
                Some(Attributes::ScheduleActivityTaskCommandAttributes(activity)) => {
                    super::activity::schedule(state, completed_id, activity.clone())?;
                }
                Some(Attributes::FailWorkflowExecutionCommandAttributes(fail)) if !buffered => {
                    if state.execution_info().has_retry_policy {
                        return Err(Error::NotPorted("workflow failure with retry policy"));
                    }
                    state.add_workflow_execution_failed(temporal_proto::temporal::api::history::v1::WorkflowExecutionFailedEventAttributes {
                workflow_task_completed_event_id: completed_id,
                failure: fail.failure.clone(),
                retry_state: temporal_proto::temporal::api::enums::v1::RetryState::RetryPolicyNotSet as i32,
                ..Default::default()
            })?;
                }
                Some(Attributes::CompleteWorkflowExecutionCommandAttributes(complete))
                    if !buffered =>
                {
                    state.add_workflow_execution_completed(
                        WorkflowExecutionCompletedEventAttributes {
                            workflow_task_completed_event_id: completed_id,
                            result: complete.result.clone(),
                            ..Default::default()
                        },
                    )?;
                }
                _ => return Err(Error::NotPorted("workflow task command")),
            }
        }
        for message in &messages {
            super::updates::process(state, updates, &events, &mut effects, message).await?;
        }
        updates.reject_unprocessed(&mut effects.0);
        use crate::workflow::update::AbortReason;
        let closing = if state.is_running() {
            None
        } else {
            // Accepted updates always belong to this run, even on continuation.
            updates.abort_accepted(AbortReason::WorkflowCompleted, &mut effects.0);
            Some(if matches!(&write, Write::ContinueAsNew(_)) {
                AbortReason::WorkflowContinuing
            } else {
                AbortReason::WorkflowCompleted
            })
        };
        // Only a new workflow task can bind the run to a worker.
        let waits_for_binding =
            state.session_worker_queue().is_empty() && state.has_pending_session_activities();
        let needs_task = state.is_running()
            && !state.is_paused()
            && (buffered || waits_for_binding || updates.has_outgoing_messages(false))
            && !state.has_pending_workflow_task();
        if needs_task {
            state.add_workflow_task_scheduled(false, WorkflowTaskType::Normal)?;
        }
        let mut committed = if completed.is_some() || needs_task {
            state.prepare_callback_workflow_task()?;
            lease
                .persist(
                    shard.as_ref(),
                    write,
                    TransactionPolicy::Active,
                    None,
                    effects,
                )
                .await?
        } else {
            effects.0.apply();
            lease
        };
        if let Some(reason) = closing {
            let (_, updates) = self.update_registry(&mut committed, shard.as_ref(), &events);
            updates.abort(reason);
        }
        let state = committed.state().expect("persisted workflow task");
        super::query::complete(
            state.query_registry(),
            request.query_results,
            state.has_pending_workflow_task(),
        );
        let mut response = api::RespondWorkflowTaskCompletedResponse::default();
        if completed.is_none() {
            // The worker has to forget the events of the task.
            response.reset_history_event_id = state
                .execution_info()
                .last_completed_workflow_task_started_event_id;
        }
        committed.release()?;
        Ok(response)
    }
}

impl WorkflowApi {
    /// Snapshot the dispatch under the workflow lock. Matching may synchronously
    /// call RecordWorkflowTaskStarted, so release the lock before the RPC.
    pub async fn prepare_workflow_transfer(
        &self,
        task: &crate::tasks::Task,
    ) -> Result<
        Option<temporal_proto::temporal::server::api::matchingservice::v1::AddWorkflowTaskRequest>,
    > {
        use crate::tasks::TaskKind;
        use temporal_proto::temporal::server::api::matchingservice::v1::AddWorkflowTaskRequest;
        if let TaskKind::CloseExecution {
            version,
            delete_after_close: false,
            ..
        } = &task.kind
        {
            let shard = self.shard()?;
            let key = task.workflow_key.clone();
            let mut lease = self
                .cache
                .acquire_run(
                    shard.as_ref(),
                    key.clone(),
                    workflow_archetype_id(),
                    Priority::High,
                )
                .await?
                .load_ready(shard.clone(), (self.settings)(&key.namespace_id))
                .await?;
            let state = lease.state().expect("loaded");
            if !state.is_running()
                && state.close_version()? == *version
                && (state.has_parent() || !state.pending().children().items().is_empty())
            {
                return Err(Error::NotPorted(
                    "parent notification or child close policy",
                ));
            }
            lease.release()?;
            return Ok(None);
        }
        let TaskKind::Workflow {
            task_queue,
            scheduled_event_id,
            version,
            stamp,
        } = &task.kind
        else {
            return Err(Error::NotPorted("transfer task kind"));
        };
        let shard = self.shard()?;
        let key = &task.workflow_key;
        let mut lease = self.running(&shard, key.clone(), None).await?;
        let state = lease.state().expect("loaded");
        if !state
            .namespace()
            .is_active_in(shard.services().clusters.current_cluster_name())
        {
            return Err(Error::unavailable("standby workflow transfer"));
        }
        if !workflow_valid(state, *scheduled_event_id, *stamp)
            || state.execution_info().workflow_task_version != *version
        {
            lease.release()?;
            return Ok(None);
        }
        let info = state.execution_info();
        if !info.assigned_build_id.is_empty()
            || state.effective_versioning_behavior() as i32 != 0
        {
            return Err(Error::NotPorted("versioned transfer"));
        }
        let (queue, timeout) = state.task_queue_schedule_to_start_timeout(task_queue);
        let request = AddWorkflowTaskRequest {
            namespace_id: key.namespace_id.clone(),
            execution: Some(WorkflowExecution {
                workflow_id: key.workflow_id.clone(),
                run_id: key.run_id.clone(),
            }),
            session_directive: state.session_directive(&queue),
            task_queue: Some(queue),
            scheduled_event_id: *scheduled_event_id,
            schedule_to_start_timeout: timeout,
            clock: Some(VectorClock {
                clock: task.task_id,
                ..shard.current_vector_clock()
            }),
            priority: info.priority.clone(),
            stamp: *stamp,
            ..Default::default()
        };
        lease.release()?;
        Ok(Some(request))
    }
}
