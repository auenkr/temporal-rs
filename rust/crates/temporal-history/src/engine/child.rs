//! Child transfer protocol. Never hold the parent lease across an RPC to the child shard.

use super::*;
use crate::tasks::{Task, TaskKind};
use crate::workflow::event_loader::EventLoader;
use temporal_proto::temporal::api::command::v1::StartChildWorkflowExecutionCommandAttributes;
use temporal_proto::temporal::api::enums::v1::{ParentClosePolicy, WorkflowIdConflictPolicy};
use temporal_proto::temporal::api::history::v1::history_event::Attributes;
use temporal_proto::temporal::api::workflowservice::v1::StartWorkflowExecutionRequest;
use temporal_proto::temporal::server::api::persistence::v1::ChildExecutionInfo;
use temporal_proto::temporal::server::api::workflow::v1::{ParentExecutionInfo, RootExecutionInfo};

pub(super) fn require_active(state: &MutableState, shard: &dyn ShardContext) -> Result<()> {
    if !state
        .namespace()
        .is_active_in(shard.services().clusters.current_cluster_name())
    {
        return Err(Error::unavailable("standby history task"));
    }
    Ok(())
}

fn completion_start(
    pending: &ChildExecutionInfo,
    child: &WorkflowExecution,
    first_run: &str,
    version: i64,
) -> Result<Option<WorkflowExecution>> {
    let first = if first_run.is_empty() {
        child.run_id.as_str()
    } else {
        first_run
    };
    if child.run_id.is_empty()
        || child.workflow_id.is_empty()
        || pending.started_workflow_id != child.workflow_id
        || pending.version != version
    {
        return Err(Error::not_found(
            "child execution does not match pending child",
        ));
    }
    if pending.started_event_id == EMPTY_EVENT_ID {
        return Ok(Some(WorkflowExecution {
            workflow_id: child.workflow_id.clone(),
            run_id: first.to_owned(),
        }));
    }
    if pending.started_run_id != first {
        return Err(Error::not_found(
            "child first run does not match pending child",
        ));
    }
    Ok(None)
}

pub enum ChildTransfer {
    Start(Box<api::StartWorkflowExecutionRequest>),
    Schedule(api::ScheduleWorkflowTaskRequest),
}

pub enum CloseTransfer {
    Notify(Box<api::RecordChildExecutionCompletedRequest>),
    Terminate(Box<api::TerminateWorkflowExecutionRequest>),
    Cancel(Box<api::RequestCancelWorkflowExecutionRequest>),
}

fn close_children(state: &MutableState) -> Result<Vec<CloseTransfer>> {
    use temporal_proto::temporal::api::workflowservice::v1 as public;
    let key = state.workflow_key();
    let parent = WorkflowExecution {
        workflow_id: key.workflow_id,
        run_id: key.run_id,
    };
    let mut actions = Vec::new();
    for child in state.pending().children().items().values() {
        if child.parent_close_policy() == ParentClosePolicy::Abandon {
            continue;
        }
        if child.namespace_id.is_empty() || child.started_workflow_id.is_empty() {
            return Err(Error::NotPorted(
                "incomplete child identity for parent close",
            ));
        }
        let execution = WorkflowExecution {
            workflow_id: child.started_workflow_id.clone(),
            run_id: String::new(),
        };
        actions.push(match child.parent_close_policy() {
            ParentClosePolicy::Terminate => {
                CloseTransfer::Terminate(Box::new(api::TerminateWorkflowExecutionRequest {
                    namespace_id: child.namespace_id.clone(),
                    external_workflow_execution: Some(parent.clone()),
                    child_workflow_only: true,
                    terminate_request: Some(public::TerminateWorkflowExecutionRequest {
                        namespace: child.namespace.clone(),
                        workflow_execution: Some(execution),
                        first_execution_run_id: child.started_run_id.clone(),
                        reason: "by parent close policy".into(),
                        identity: "history-service".into(),
                        ..Default::default()
                    }),
                }))
            }
            ParentClosePolicy::RequestCancel => {
                CloseTransfer::Cancel(Box::new(api::RequestCancelWorkflowExecutionRequest {
                    namespace_id: child.namespace_id.clone(),
                    external_workflow_execution: Some(parent.clone()),
                    child_workflow_only: true,
                    cancel_request: Some(public::RequestCancelWorkflowExecutionRequest {
                        namespace: child.namespace.clone(),
                        workflow_execution: Some(execution),
                        first_execution_run_id: child.started_run_id.clone(),
                        identity: "history-service".into(),
                        ..Default::default()
                    }),
                    ..Default::default()
                }))
            }
            _ => return Err(Error::NotPorted("unknown parent close policy")),
        });
    }
    Ok(actions)
}

pub(super) fn initiate(
    state: &mut MutableState,
    event_id: i64,
    mut command: StartChildWorkflowExecutionCommandAttributes,
) -> Result<()> {
    if command.namespace.is_empty() {
        command.namespace = state.namespace().name().to_owned();
    }
    if command.namespace != state.namespace().name()
        || command.versioning_override.is_some()
        || !command.cron_schedule.is_empty()
    {
        return Err(Error::NotPorted(
            "cross-namespace, versioned or cron child start",
        ));
    }
    if command.workflow_id.is_empty()
        || command
            .workflow_type
            .as_ref()
            .is_none_or(|ty| ty.name.is_empty())
    {
        return Err(Error::invalid_argument("missing child workflow ID or type"));
    }
    let queue = command.task_queue.get_or_insert_with(Default::default);
    if queue.name.is_empty() {
        queue.name.clone_from(&state.execution_info().task_queue);
    }
    queue.kind = temporal_proto::temporal::api::enums::v1::TaskQueueKind::Normal as i32;
    normalize_timeouts(&mut command)?;
    if command.parent_close_policy == 0 {
        command.parent_close_policy = ParentClosePolicy::Terminate as i32;
    }
    state.add_start_child_workflow_initiated(
        event_id,
        command,
        state.namespace().id().to_owned(),
    )?;
    Ok(())
}

fn normalize_timeouts(command: &mut StartChildWorkflowExecutionCommandAttributes) -> Result<()> {
    use crate::time::{Duration, from_proto_duration, to_proto_duration};
    let execution = from_proto_duration(command.workflow_execution_timeout.as_ref());
    let mut run = from_proto_duration(command.workflow_run_timeout.as_ref());
    let mut task = from_proto_duration(command.workflow_task_timeout.as_ref());
    if [execution, run, task]
        .into_iter()
        .any(|d| d < Duration::ZERO)
    {
        return Err(Error::invalid_argument("negative child workflow timeout"));
    }
    if !execution.is_zero() && (run.is_zero() || execution < run) {
        run = execution;
    }
    if task.is_zero() {
        task = Duration::from_secs(10);
    }
    if !run.is_zero() {
        task = task.min(run);
    }
    command.workflow_run_timeout = Some(to_proto_duration(run));
    command.workflow_task_timeout = Some(to_proto_duration(task.min(Duration::from_secs(120))));
    Ok(())
}

fn loader(shard: &dyn ShardContext) -> EventLoader {
    EventLoader {
        cache: shard.event_cache().clone(),
        shard_id: shard.shard_id(),
        shard_uuid: shard.owner().to_owned(),
    }
}

pub(super) async fn persist(lease: Lease, shard: &dyn ShardContext) -> Result<()> {
    lease
        .persist(
            shard,
            Write::Update(UpdateWorkflowMode::UpdateCurrent),
            TransactionPolicy::Active,
            None,
            WriteEffects::default(),
        )
        .await?
        .release()
}

fn schedule(
    namespace_id: String,
    execution: WorkflowExecution,
    child_clock: Option<VectorClock>,
    parent_clock: VectorClock,
) -> api::ScheduleWorkflowTaskRequest {
    api::ScheduleWorkflowTaskRequest {
        namespace_id,
        workflow_execution: Some(execution),
        child_clock,
        parent_clock: Some(parent_clock),
        is_first_workflow_task: true,
    }
}

impl WorkflowApi {
    pub async fn prepare_child_transfer(&self, task: &Task) -> Result<Option<ChildTransfer>> {
        let TaskKind::StartChildExecution {
            target_namespace_id,
            target_workflow_id,
            initiated_event_id,
            version,
        } = &task.kind
        else {
            return Err(Error::NotPorted("not a child transfer"));
        };
        let shard = self.shard()?;
        let parent = &task.workflow_key;
        let mut lease = self
            .cache
            .acquire_run(
                shard.as_ref(),
                parent.clone(),
                workflow_archetype_id(),
                Priority::Low,
            )
            .await?
            .load_ready(shard.clone(), (self.settings)(&parent.namespace_id))
            .await?;
        let state = lease.state().expect("loaded");
        require_active(state, shard.as_ref())?;
        let Some(child) = state.pending().child(*initiated_event_id) else {
            lease.release()?;
            return Ok(None);
        };
        // A parent may close after ChildWorkflowExecutionStarted but before
        // ScheduleWorkflowTask succeeds. An abandoned child still needs that task.
        if !state.is_running()
            && (child.started_event_id == EMPTY_EVENT_ID
                || child.parent_close_policy() != ParentClosePolicy::Abandon)
        {
            lease.release()?;
            return Ok(None);
        }
        if child.version != *version
            || child.started_workflow_id != *target_workflow_id
            || child.namespace_id != *target_namespace_id
        {
            lease.release()?;
            return Ok(None);
        }
        if child.started_event_id != EMPTY_EVENT_ID {
            let execution = WorkflowExecution {
                workflow_id: target_workflow_id.clone(),
                run_id: child.started_run_id.clone(),
            };
            let clock = child.clock;
            lease.release()?;
            return Ok(Some(ChildTransfer::Schedule(schedule(
                target_namespace_id.clone(),
                execution,
                clock,
                shard.new_vector_clock()?,
            ))));
        }
        let event = loader(shard.as_ref())
            .child_initiated_event(state, *initiated_event_id)
            .await?;
        let Some(Attributes::StartChildWorkflowExecutionInitiatedEventAttributes(a)) =
            &event.attributes
        else {
            return Err(Error::internal("invalid child initiation event"));
        };
        let info = state.execution_info();
        let request = api::StartWorkflowExecutionRequest {
            namespace_id: target_namespace_id.clone(),
            attempt: 1,
            start_request: Some(StartWorkflowExecutionRequest {
                namespace: child.namespace.clone(),
                workflow_id: target_workflow_id.clone(),
                workflow_type: a.workflow_type.clone(),
                task_queue: a.task_queue.clone(),
                input: a.input.clone(),
                header: a.header.clone(),
                workflow_execution_timeout: a.workflow_execution_timeout,
                workflow_run_timeout: a.workflow_run_timeout,
                workflow_task_timeout: a.workflow_task_timeout,
                request_id: child.create_request_id.clone(),
                workflow_id_reuse_policy: a.workflow_id_reuse_policy,
                workflow_id_conflict_policy: WorkflowIdConflictPolicy::Fail as i32,
                retry_policy: a.retry_policy.clone(),
                memo: a.memo.clone(),
                search_attributes: a.search_attributes.clone(),
                priority: a.priority.clone(),
                user_metadata: event.user_metadata.clone(),
                ..Default::default()
            }),
            parent_execution_info: Some(ParentExecutionInfo {
                namespace_id: parent.namespace_id.clone(),
                namespace: state.namespace().name().to_owned(),
                execution: Some(WorkflowExecution {
                    workflow_id: parent.workflow_id.clone(),
                    run_id: parent.run_id.clone(),
                }),
                initiated_id: *initiated_event_id,
                initiated_version: *version,
                clock: Some(VectorClock {
                    clock: task.task_id,
                    ..shard.current_vector_clock()
                }),
                ..Default::default()
            }),
            root_execution_info: Some(RootExecutionInfo {
                execution: Some(WorkflowExecution {
                    workflow_id: info.root_workflow_id.clone(),
                    run_id: info.root_run_id.clone(),
                }),
            }),
            ..Default::default()
        };
        lease.release()?;
        Ok(Some(ChildTransfer::Start(Box::new(request))))
    }

    pub async fn child_started(
        &self,
        task: &Task,
        response: api::StartWorkflowExecutionResponse,
    ) -> Result<Option<api::ScheduleWorkflowTaskRequest>> {
        let TaskKind::StartChildExecution {
            target_namespace_id,
            target_workflow_id,
            initiated_event_id,
            version,
        } = &task.kind
        else {
            return Err(Error::NotPorted("not a child transfer"));
        };
        let shard = self.shard()?;
        let mut lease = self
            .running(&shard, task.workflow_key.clone(), None)
            .await?;
        let state = lease.state().expect("loaded");
        require_active(state, shard.as_ref())?;
        let Some(child) = state.pending().child(*initiated_event_id) else {
            lease.release()?;
            return Ok(None);
        };
        if child.version != *version
            || child.started_workflow_id != *target_workflow_id
            || child.namespace_id != *target_namespace_id
        {
            lease.release()?;
            return Ok(None);
        }
        let execution = WorkflowExecution {
            workflow_id: target_workflow_id.clone(),
            run_id: response.run_id,
        };
        if child.started_event_id != EMPTY_EVENT_ID {
            if child.started_run_id != execution.run_id {
                return Err(Error::internal("child start returned another run"));
            }
            lease.release()?;
        } else {
            let event = loader(shard.as_ref())
                .child_initiated_event(state, *initiated_event_id)
                .await?;
            let Some(Attributes::StartChildWorkflowExecutionInitiatedEventAttributes(a)) =
                &event.attributes
            else {
                return Err(Error::internal("invalid child initiation event"));
            };
            state.add_child_workflow_started(
                *initiated_event_id,
                execution.clone(),
                a.workflow_type.clone(),
                a.header.clone(),
                response.clock,
            )?;
            state.schedule_workflow_task()?;
            persist(lease, shard.as_ref()).await?;
        }
        Ok(Some(schedule(
            target_namespace_id.clone(),
            execution,
            response.clock,
            shard.new_vector_clock()?,
        )))
    }

    pub async fn schedule_workflow_task(
        &self,
        req: api::ScheduleWorkflowTaskRequest,
    ) -> Result<api::ScheduleWorkflowTaskResponse> {
        let shard = self.shard()?;
        let mut lease = self
            .running(
                &shard,
                key(req.namespace_id, req.workflow_execution)?,
                req.child_clock,
            )
            .await?;
        let state = lease.state().expect("loaded");
        require_active(state, shard.as_ref())?;
        if req.is_first_workflow_task && !state.had_or_has_workflow_task() {
            let event = loader(shard.as_ref()).start_event(state).await?;
            state.add_first_workflow_task_scheduled(req.parent_clock, &event, false)?;
            persist(lease, shard.as_ref()).await?;
        } else if !req.is_first_workflow_task && !state.has_pending_workflow_task() {
            state.schedule_workflow_task()?;
            persist(lease, shard.as_ref()).await?;
        } else {
            lease.release()?;
        }
        Ok(api::ScheduleWorkflowTaskResponse {})
    }

    pub async fn terminate_workflow_execution(
        &self,
        req: api::TerminateWorkflowExecutionRequest,
    ) -> Result<api::TerminateWorkflowExecutionResponse> {
        let terminate = req
            .terminate_request
            .ok_or_else(|| Error::invalid_argument("missing terminate request"))?;
        let mut target = key(req.namespace_id, terminate.workflow_execution)?;
        if !terminate.first_execution_run_id.is_empty() {
            target.run_id.clear();
        }
        let shard = self.shard()?;
        let mut lease = self.running(&shard, target, None).await?;
        let state = lease.state().expect("loaded");
        require_active(state, shard.as_ref())?;
        let info = state.execution_info();
        if !terminate.first_execution_run_id.is_empty()
            && terminate.first_execution_run_id != info.first_execution_run_id
        {
            return Err(Error::not_found("child first run does not match"));
        }
        if req.child_workflow_only
            && (!state.has_parent()
                || req.external_workflow_execution.as_ref().is_none_or(|p| {
                    p.workflow_id != info.parent_workflow_id || p.run_id != info.parent_run_id
                }))
        {
            return Err(Error::not_found("workflow parent does not match"));
        }
        state.terminate_workflow(
            &terminate.reason,
            terminate.details,
            &terminate.identity,
            false,
            terminate.links,
        )?;
        self.close_terminated(&shard, lease).await?;
        Ok(api::TerminateWorkflowExecutionResponse {})
    }

    pub async fn prepare_parent_notification(&self, task: &Task) -> Result<Vec<CloseTransfer>> {
        let TaskKind::CloseExecution {
            version,
            delete_after_close,
            ..
        } = task.kind
        else {
            return Err(Error::NotPorted("not a workflow close task"));
        };
        let shard = self.shard()?;
        let child = &task.workflow_key;
        let mut lease = self
            .cache
            .acquire_run(
                shard.as_ref(),
                child.clone(),
                workflow_archetype_id(),
                Priority::Low,
            )
            .await?
            .load_ready(shard.clone(), (self.settings)(&child.namespace_id))
            .await?;
        let state = lease.state().expect("loaded");
        require_active(state, shard.as_ref())?;
        // A deletion goes on whatever version closed the run.
        if state.is_running() || (!delete_after_close && state.close_version()? != version) {
            lease.release()?;
            return Ok(Vec::new());
        }
        let mut actions = close_children(state)?;
        let info = state.execution_info();
        if !state.has_parent() || !info.new_execution_run_id.is_empty() {
            lease.release()?;
            return Ok(actions);
        }
        let event = loader(shard.as_ref()).completion_event(state).await?;
        let request = api::RecordChildExecutionCompletedRequest {
            namespace_id: info.parent_namespace_id.clone(),
            parent_execution: Some(WorkflowExecution {
                workflow_id: info.parent_workflow_id.clone(),
                run_id: info.parent_run_id.clone(),
            }),
            parent_initiated_id: info.parent_initiated_id,
            parent_initiated_version: info.parent_initiated_version,
            child_execution: Some(WorkflowExecution {
                workflow_id: child.workflow_id.clone(),
                run_id: child.run_id.clone(),
            }),
            child_first_execution_run_id: state.execution_state().first_execution_run_id.clone(),
            clock: info.parent_clock,
            completion_event: Some((*event).clone()),
        };
        lease.release()?;
        actions.push(CloseTransfer::Notify(Box::new(request)));
        Ok(actions)
    }

    pub async fn record_child_execution_completed(
        &self,
        req: api::RecordChildExecutionCompletedRequest,
    ) -> Result<api::RecordChildExecutionCompletedResponse> {
        let shard = self.shard()?;
        let mut lease = self
            .running(
                &shard,
                key(req.namespace_id, req.parent_execution)?,
                req.clock,
            )
            .await?;
        let state = lease.state().expect("loaded");
        require_active(state, shard.as_ref())?;
        let id = req.parent_initiated_id;
        let Some(pending) = state.pending().child(id) else {
            lease.release()?;
            return Ok(api::RecordChildExecutionCompletedResponse {});
        };
        let child = req
            .child_execution
            .ok_or_else(|| Error::invalid_argument("missing child execution"))?;
        // Like Go's recordStartedEventIfMissing, persist both events in one transaction
        // when a close notification wins the race with the start acknowledgement.
        if let Some(start) = completion_start(
            pending,
            &child,
            &req.child_first_execution_run_id,
            req.parent_initiated_version,
        )? {
            let clock = pending.clock;
            let event = loader(shard.as_ref())
                .child_initiated_event(state, id)
                .await?;
            let Some(Attributes::StartChildWorkflowExecutionInitiatedEventAttributes(a)) =
                &event.attributes
            else {
                return Err(Error::internal("invalid child initiation event"));
            };
            state.add_child_workflow_started(
                id,
                start,
                a.workflow_type.clone(),
                a.header.clone(),
                clock,
            )?;
        }
        match req.completion_event.and_then(|event| event.attributes) {
            Some(Attributes::WorkflowExecutionCompletedEventAttributes(a)) => {
                state.add_child_workflow_completed(id, child, a)?
            }
            Some(Attributes::WorkflowExecutionFailedEventAttributes(a)) => {
                state.add_child_workflow_failed(id, child, a)?
            }
            Some(Attributes::WorkflowExecutionCanceledEventAttributes(a)) => {
                state.add_child_workflow_canceled(id, child, a)?
            }
            Some(Attributes::WorkflowExecutionTerminatedEventAttributes(_)) => {
                state.add_child_workflow_terminated(id, child)?
            }
            Some(Attributes::WorkflowExecutionTimedOutEventAttributes(a)) => {
                state.add_child_workflow_timed_out(id, child, &a)?
            }
            _ => return Err(Error::invalid_argument("invalid child completion event")),
        };
        state.schedule_workflow_task()?;
        persist(lease, shard.as_ref()).await?;
        Ok(api::RecordChildExecutionCompletedResponse {})
    }
}

impl WorkflowApi {
    /// A conflicting workflow ID is a durable parent event, not a retryable transfer error.
    pub async fn child_already_exists(&self, task: &Task) -> Result<()> {
        use temporal_proto::temporal::api::enums::v1::StartChildWorkflowExecutionFailedCause;
        let TaskKind::StartChildExecution {
            initiated_event_id,
            version,
            target_workflow_id,
            target_namespace_id,
        } = &task.kind
        else {
            return Err(Error::NotPorted("not a child transfer"));
        };
        let shard = self.shard()?;
        let mut lease = self
            .running(&shard, task.workflow_key.clone(), None)
            .await?;
        let state = lease.state().expect("loaded");
        require_active(state, shard.as_ref())?;
        if !state.pending().child(*initiated_event_id).is_some_and(|c| {
            c.version == *version
                && c.started_event_id == EMPTY_EVENT_ID
                && c.started_workflow_id == *target_workflow_id
                && c.namespace_id == *target_namespace_id
        }) {
            return lease.release();
        }
        let event = loader(shard.as_ref())
            .child_initiated_event(state, *initiated_event_id)
            .await?;
        let Some(Attributes::StartChildWorkflowExecutionInitiatedEventAttributes(a)) =
            &event.attributes
        else {
            return Err(Error::internal("invalid child initiation event"));
        };
        state.add_start_child_workflow_failed(
            *initiated_event_id,
            StartChildWorkflowExecutionFailedCause::WorkflowAlreadyExists,
            a,
        )?;
        state.schedule_workflow_task()?;
        persist(lease, shard.as_ref()).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn child_timeouts_are_bounded_before_recording_initiation() {
        use crate::time::{Duration, to_proto_duration};
        let seconds = |n| Some(to_proto_duration(Duration::from_secs(n)));
        let mut command = StartChildWorkflowExecutionCommandAttributes {
            workflow_execution_timeout: seconds(4),
            workflow_run_timeout: seconds(9),
            ..Default::default()
        };
        normalize_timeouts(&mut command).unwrap();
        assert_eq!(command.workflow_run_timeout, seconds(4));
        assert_eq!(command.workflow_task_timeout, seconds(4));
        let mut unlimited = StartChildWorkflowExecutionCommandAttributes::default();
        normalize_timeouts(&mut unlimited).unwrap();
        assert_eq!(unlimited.workflow_run_timeout, seconds(0));
        assert_eq!(unlimited.workflow_task_timeout, seconds(10));
    }

    #[test]
    fn completion_recovers_only_the_matching_child_start() {
        let mut pending = ChildExecutionInfo {
            version: 7,
            started_workflow_id: "child".into(),
            ..Default::default()
        };
        let child = WorkflowExecution {
            workflow_id: "child".into(),
            run_id: "last".into(),
        };
        assert!(completion_start(&pending, &child, "first", 6).is_err());
        let other = WorkflowExecution {
            workflow_id: "other".into(),
            run_id: "first".into(),
        };
        assert!(completion_start(&pending, &other, "first", 7).is_err());
        assert_eq!(
            completion_start(&pending, &child, "", 7).unwrap(),
            Some(child.clone())
        );
        let start = completion_start(&pending, &child, "first", 7)
            .unwrap()
            .unwrap();
        assert_eq!(start.run_id, "first");
        pending.started_event_id = 8;
        pending.started_run_id = start.run_id;
        assert!(
            completion_start(&pending, &child, "first", 7)
                .unwrap()
                .is_none()
        );
        assert!(completion_start(&pending, &child, "unrelated", 7).is_err());
    }
}
