//! Workflow task delivery and versioning checks at dispatch.
use super::*;
use crate::time::to_proto_timestamp;
use crate::workflow::mutable_state::{WorkflowTask, WorkflowTaskStart};
use crate::workflow::update::Registry;
use temporal_common::error::ErrorKind;
use temporal_persistence::manager::history::ReadHistoryBranchRequest;
use temporal_proto::temporal::api::common::v1::WorkflowType;
use temporal_proto::temporal::api::enums::v1::{TaskQueueKind, VersioningBehavior};
use temporal_proto::temporal::api::history::v1::{History, HistoryEvent};
use temporal_proto::temporal::api::session::v1::SessionInfo;
use temporal_proto::temporal::api::taskqueue::v1::TaskQueue;
use temporal_proto::temporal::server::api::enums::v1::WorkflowTaskType;
use temporal_worker_versioning::capabilities::{
    self, WorkflowTaskVersioning, workflow_task_directive,
};

/// `CreateRecordWorkflowTaskStartedResponse`, without the history. Marks the updates as sent.
pub(super) fn started_response(
    state: &MutableState,
    updates: &Registry,
    task: WorkflowTask,
    identity: &str,
    resend_updates: bool,
) -> Result<api::RecordWorkflowTaskStartedResponse> {
    let info = state.execution_info();
    // A write may have turned a speculative task into a normal one with events.
    let is_speculative = state
        .pending_workflow_task()
        .is_some_and(|task| task.kind == WorkflowTaskType::Speculative);
    let transient = (state.is_transient_workflow_task() || is_speculative)
        .then(|| state.transient_workflow_task_info(&task, identity));
    let registry = state.query_registry();
    let queries = registry
        .buffered_ids()
        .into_iter()
        .filter_map(|id| registry.query(&id).ok().map(|query| (id, query)))
        .collect();
    Ok(api::RecordWorkflowTaskStartedResponse {
        workflow_type: Some(WorkflowType {
            name: info.workflow_type_name.clone(),
        }),
        previous_started_event_id: info.last_completed_workflow_task_started_event_id,
        scheduled_event_id: task.scheduled_event_id,
        started_event_id: task.started_event_id,
        next_event_id: state.next_event_id(),
        attempt: task.attempt,
        sticky_execution_enabled: state.is_sticky_task_queue_set(),
        transient_workflow_task: transient,
        workflow_execution_task_queue: Some(TaskQueue {
            name: info.task_queue.clone(),
            kind: TaskQueueKind::Normal as i32,
            ..Default::default()
        }),
        branch_token: state.current_branch_token()?.to_vec().into(),
        scheduled_time: Some(to_proto_timestamp(task.scheduled_time)),
        started_time: Some(to_proto_timestamp(task.started_time)),
        queries,
        clock: task.started_clock,
        messages: updates.send(resend_updates, task.started_event_id),
        version: task.version,
        ..Default::default()
    })
}

/// The events that a worker needs for a task: those after its cached state if it `has_cache`,
/// otherwise all. Call it without the workflow lock.
pub(super) async fn read_history(
    shard: &dyn ShardContext,
    started: &api::RecordWorkflowTaskStartedResponse,
    has_cache: bool,
) -> Result<Vec<HistoryEvent>> {
    let mut read = ReadHistoryBranchRequest {
        shard_id: shard.shard_id(),
        branch_token: started.branch_token.to_vec(),
        min_event_id: if has_cache {
            started.previous_started_event_id + 1
        } else {
            1
        },
        max_event_id: started.next_event_id,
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
    if let Some(transient) = &started.transient_workflow_task {
        events.extend(transient.history_suffix.iter().cloned());
    }
    Ok(events)
}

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
        let events = super::updates::loader(shard.as_ref());
        let (state, updates) = self.update_registry(&mut lease, shard.as_ref(), &events);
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
        let task = if task.started_event_id != EMPTY_EVENT_ID {
            if task.request_id != req.request_id {
                return Err(ServiceError::task_already_started("Workflow").into());
            }
            task
        } else {
            if !req.limiters.is_empty() {
                return Err(Error::NotPorted("limited workflow dispatch"));
            }
            super::session::check_queue(state, &poll)?;
            let worker = capabilities::deployment(
                poll.worker_version_capabilities.as_ref(),
                poll.deployment_options.as_ref(),
            )?;
            let current = state.effective_deployment();
            let behavior = state.effective_versioning_behavior();
            capabilities::validate_directive(
                req.version_directive.as_ref(),
                behavior,
                current.as_ref(),
                req.scheduled_deployment.as_ref(),
            )?;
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
                version_stamp: capabilities::stamp(
                    poll.worker_version_capabilities.as_ref(),
                    poll.deployment_options.as_ref(),
                )
                .filter(|stamp| stamp.use_versioning),
                redirect_info: req.build_id_redirect_info,
                target_deployment_version: req.target_deployment_version,
                target_revision_number: req.task_dispatch_revision_number,
                worker_control_queue: if poll
                    .capabilities
                    .as_ref()
                    .is_some_and(|caps| caps.supports_workflow_heartbeat_notification)
                {
                    poll.worker_control_task_queue.clone()
                } else {
                    String::new()
                },
                too_many_updates: updates.suggest_continue_as_new(),
                ..Default::default()
            })?;
            // Starting the task first prevents the transition from rescheduling it.
            // Speculative tasks defer the transition until completion.
            if task.kind != WorkflowTaskType::Speculative && worker != current {
                if behavior == VersioningBehavior::Pinned {
                    return Err(ServiceError::new(
                        ErrorKind::ObsoleteMatchingTask,
                        "unable to start transition on pinned workflows",
                    )
                    .into());
                }
                state.start_deployment_transition(
                    worker.as_ref(),
                    req.task_dispatch_revision_number,
                )?;
            }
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
        let (state, updates) = self.update_registry(&mut lease, shard.as_ref(), &events);
        // A replay or a new attempt gets the updates again.
        let mut response = started_response(state, updates, task, &poll.identity, true)?;
        let has_cache =
            response.sticky_execution_enabled && !super::session::has_no_cache(state, &poll);
        let namespace = state.namespace().name().to_owned();
        lease.release()?;
        let mut events = read_history(shard.as_ref(), &response, has_cache).await?;
        self.translate_events(&mut events, &namespace).await?;
        response.history = Some(History { events });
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
            version_directive: workflow_task_directive(WorkflowTaskVersioning {
                inherited_build_id: &info.inherited_build_id,
                assigned_build_id: &info.assigned_build_id,
                stamp: info.most_recent_worker_version_stamp.as_ref(),
                has_completed_workflow_task: state.has_completed_any_workflow_task(),
                behavior: state.effective_versioning_behavior(),
                deployment: state.effective_deployment().as_ref(),
                revision_number: state.versioning_revision_number(),
                use_ramping_version: state.should_use_ramping_version(),
            }),
            priority: info.priority.clone(),
            stamp: *stamp,
            ..Default::default()
        };
        lease.release()?;
        Ok(Some(request))
    }
}
