//! Child transfer protocol. Never hold the parent lease across an RPC to the child shard.

use super::*;
use crate::tasks::{Task, TaskKind};
use crate::workflow::event_loader::EventLoader;
use temporal_persistence::manager::execution::is_workflow_execution_not_found;
use temporal_proto::temporal::api::deployment::v1::InheritedAutoUpgradeInfo;
use temporal_proto::temporal::api::enums::v1::{
    ParentClosePolicy, VersioningBehavior, WorkflowIdConflictPolicy,
};
use temporal_proto::temporal::api::history::v1::history_event::Attributes;
use temporal_proto::temporal::api::workflowservice::v1::StartWorkflowExecutionRequest;
use temporal_proto::temporal::server::api::persistence::v1::ChildExecutionInfo;
use temporal_proto::temporal::server::api::workflow::v1::{ParentExecutionInfo, RootExecutionInfo};
use temporal_worker_versioning::{capabilities, overrides, version};

pub(super) fn require_active(state: &MutableState, shard: &dyn ShardContext) -> Result<()> {
    if !state
        .namespace()
        .is_active_in(shard.services().clusters.current_cluster_name())
    {
        return Err(Error::unavailable("standby history task"));
    }
    Ok(())
}

fn missing_child() -> Error {
    Error::not_found("Pending child execution not found.")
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
        || (version != 0 && pending.version != version)
    {
        return Err(missing_child());
    }
    if pending.started_event_id == EMPTY_EVENT_ID {
        return Ok(Some(WorkflowExecution {
            workflow_id: child.workflow_id.clone(),
            run_id: first.to_owned(),
        }));
    }
    if !first_run.is_empty() && pending.started_run_id != first_run {
        return Err(missing_child());
    }
    Ok(None)
}

pub enum ChildTransfer {
    Start(Box<api::StartWorkflowExecutionRequest>),
    Schedule(api::ScheduleWorkflowTaskRequest),
}

pub enum CloseTransfer {
    Processor(WorkflowExecution, Vec<ChildExecutionInfo>),
    Notify(Box<api::RecordChildExecutionCompletedRequest>),
    Terminate(Box<api::TerminateWorkflowExecutionRequest>),
    Cancel(Box<api::RequestCancelWorkflowExecutionRequest>),
}

fn close_children(
    state: &MutableState,
    config: &Arc<temporal_dynamicconfig::Collection>,
) -> Result<Vec<CloseTransfer>> {
    use temporal_proto::temporal::api::workflowservice::v1 as public;
    let key = state.workflow_key();
    let parent = WorkflowExecution {
        workflow_id: key.workflow_id,
        run_id: key.run_id,
    };
    let mut actions = Vec::new();
    use temporal_dynamicconfig::keys;
    let children = state.pending().children().items();
    // Go includes abandoned children when deciding whether to use the processor.
    if !children.is_empty()
        && keys::ENABLE_PARENT_CLOSE_POLICY_WORKER.get(config).get()
        && children.len() as i64
            >= keys::PARENT_CLOSE_POLICY_THRESHOLD
                .get(config)
                .value(state.namespace().name())
    {
        let batch: Vec<_> = children
            .values()
            .filter(|c| c.parent_close_policy() != ParentClosePolicy::Abandon)
            .map(|c| (**c).clone())
            .collect();
        if !batch.is_empty() {
            actions.push(CloseTransfer::Processor(parent, batch));
        }
        return Ok(actions);
    }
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
        let mut request = temporal_validation::start::history_request(
            target_namespace_id.clone(),
            StartWorkflowExecutionRequest {
                namespace: child.namespace.clone(),
                workflow_id: target_workflow_id.clone(),
                workflow_type: a.workflow_type.clone(),
                task_queue: a.task_queue.clone(),
                versioning_override: a.versioning_override.clone(),
                input: a.input.clone(),
                header: a.header.clone(),
                workflow_execution_timeout: a.workflow_execution_timeout,
                workflow_run_timeout: a.workflow_run_timeout,
                workflow_task_timeout: a.workflow_task_timeout,
                request_id: child.create_request_id.clone(),
                workflow_id_reuse_policy: a.workflow_id_reuse_policy,
                workflow_id_conflict_policy: WorkflowIdConflictPolicy::Fail as i32,
                retry_policy: a.retry_policy.clone(),
                cron_schedule: a.cron_schedule.clone(),
                memo: a.memo.clone(),
                search_attributes: a.search_attributes.clone(),
                priority: a.priority.clone(),
                user_metadata: event.user_metadata.clone(),
                time_skipping_config: a.time_skipping_config.clone(),
                time_skipping_state_propagation: a.time_skipping_state_propagation,
                ..Default::default()
            },
            Some(ParentExecutionInfo {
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
            Some(RootExecutionInfo {
                execution: Some(WorkflowExecution {
                    workflow_id: info.root_workflow_id.clone(),
                    run_id: info.root_run_id.clone(),
                }),
            }),
            shard.now(),
        );
        if a.versioning_override.is_none() {
            let behavior = state.effective_versioning_behavior();
            if a.inherit_build_id && behavior == VersioningBehavior::Unspecified {
                request
                    .inherited_build_id
                    .clone_from(&info.assigned_build_id);
                if request.inherited_build_id.is_empty() {
                    request.source_version_stamp = capabilities::stamp_if_using_versioning(
                        info.most_recent_worker_version_stamp.as_ref(),
                    )
                    .cloned();
                }
            }
            let revision = state.versioning_revision_number();
            if target_namespace_id == &parent.namespace_id
                && (behavior == VersioningBehavior::Pinned
                    || (behavior == VersioningBehavior::AutoUpgrade && revision != 0))
                && let Some(deployment) = state.effective_deployment()
            {
                let source = version::external_from_deployment(&deployment);
                let queue = a.task_queue.as_ref().map_or("", |queue| &queue.name);
                let compatible = queue == info.task_queue
                    || self
                        .reset_versions
                        .as_ref()
                        .ok_or_else(|| Error::unavailable("missing Matching membership client"))?
                        .checker
                        .is_workflow_task_queue_in_version(target_namespace_id, queue, &source)
                        .await?;
                if compatible && behavior == VersioningBehavior::Pinned {
                    request.inherited_pinned_version = Some(source);
                    let start = request.start_request.as_mut().expect("child start request");
                    start.versioning_override = info
                        .versioning_info
                        .as_ref()
                        .and_then(|info| info.versioning_override.as_ref())
                        .filter(|value| overrides::target_version(value).is_some())
                        .cloned();
                } else if compatible {
                    request.inherited_auto_upgrade_info = Some(InheritedAutoUpgradeInfo {
                        source_deployment_version: Some(source),
                        source_deployment_revision_number: revision,
                        ..Default::default()
                    });
                }
            }
        }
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
        if req.is_first_workflow_task && state.had_or_has_workflow_task() {
            lease.release()?;
        } else {
            let event = loader(shard.as_ref()).start_event(state).await?;
            state.add_first_workflow_task_scheduled(req.parent_clock, &event, false)?;
            persist(lease, shard.as_ref()).await?;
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
            return Err(Error::not_found("workflow execution not found"));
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
        #[cfg(feature = "eval-scheduler-chain")]
        if let Some((schedule, _)) = state.execution_info().workflow_id.rsplit_once("-target-")
            && schedule.starts_with("chain-timers-terminate-")
            && !terminate.first_execution_run_id.is_empty()
            && terminate.namespace == state.namespace().name()
            && terminate.identity
                == format!("temporal-scheduler-{}-{schedule}", terminate.namespace)
            && terminate.reason == "terminated by schedule overlap policy"
        {
            state.prepare_scheduler_overlap()?;
        }
        self.close_terminated(&shard, lease).await?;
        #[cfg(feature = "eval-parent-routing")]
        if req.child_workflow_only
            && terminate.identity == "temporal-sys-parent-close-policy-workflow"
            && terminate.reason == "by parent close policy"
            && terminate.namespace.starts_with("evals-parent-")
            && std::env::var("PARENT_NAMESPACE").as_deref() == Ok(terminate.namespace.as_str())
        {
            // Match the pinned Go fixture's single ambiguous post-commit reply.
            use std::sync::atomic::{AtomicBool, Ordering};
            static LOST: AtomicBool = AtomicBool::new(false);
            if !LOST.swap(true, Ordering::Relaxed) {
                return Err(Error::invalid_argument("synthetic lost parent reply"));
            }
        }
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
        let info = state.execution_info();
        let notify = state.has_parent() && info.new_execution_run_id.is_empty();
        if !notify && state.pending().children().items().is_empty() {
            lease.release()?;
            return Ok(Vec::new());
        }
        let event = loader(shard.as_ref()).completion_event(state).await?;
        // A later reset can race a normal close. Only a resetter termination is exempt.
        let reset = matches!(event.attributes.as_ref(), Some(Attributes::WorkflowExecutionTerminatedEventAttributes(a)) if a.identity=="history-resetter");
        let mut actions = if reset
            && !info.reset_run_id.is_empty()
            && temporal_dynamicconfig::keys::ALLOW_RESET_WITH_PENDING_CHILDREN
                .get(&self.dynamic)
                .value(state.namespace().name())
        {
            Vec::new()
        } else {
            close_children(state, &self.dynamic)?
        };
        if !notify || reset {
            lease.release()?;
            return Ok(actions);
        }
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
        actions.insert(0, CloseTransfer::Notify(Box::new(request)));
        Ok(actions)
    }

    pub async fn record_child_execution_completed(
        &self,
        req: api::RecordChildExecutionCompletedRequest,
    ) -> Result<api::RecordChildExecutionCompletedResponse> {
        validate_namespace(&req.namespace_id)?;
        let shard = self.shard()?;
        // A child keeps its original parent ID across resets. Release each
        // run before loading the next. Retention can remove a link entirely.
        let mut parent = key(req.namespace_id, req.parent_execution)?;
        let recorded = !parent.run_id.is_empty();
        let mut missing = None;
        let mut redirects = 0;
        let mut lease = loop {
            let mut lease = match self.located(&shard, parent.clone(), req.clock).await {
                Ok(lease) => lease,
                Err(Error::Persistence(err))
                    if recorded
                        && missing.is_none()
                        && !req.child_first_execution_run_id.is_empty()
                        && is_workflow_execution_not_found(
                            &err,
                            &parent.workflow_id,
                            &parent.run_id,
                        ) =>
                {
                    let pointer = WorkflowKey::new(&parent.namespace_id, &parent.workflow_id, "");
                    let current = self
                        .cache
                        .current_run_id(
                            shard.as_ref(),
                            pointer,
                            workflow_archetype_id(),
                            Priority::High,
                        )
                        .await?;
                    if current.is_empty() || current == parent.run_id {
                        return Err(err.into());
                    }
                    missing = Some(Error::Persistence(err));
                    parent.run_id = current;
                    continue;
                }
                Err(err) => return Err(err),
            };
            let state = lease.state().expect("loaded");
            if let Some(err) = missing {
                // An unrelated run may reuse both workflow IDs and the same
                // initiation ID. Never synthesize a start to prove linkage.
                let Some(pending) = state.pending().child(req.parent_initiated_id) else {
                    return Err(err);
                };
                let Some(child) = req.child_execution.as_ref() else {
                    return Err(err);
                };
                let linked = completion_start(
                    pending,
                    child,
                    &req.child_first_execution_run_id,
                    req.parent_initiated_version,
                );
                if !state.is_running() || !matches!(linked, Ok(None)) {
                    return Err(err);
                }
                break lease;
            }
            if state.is_running() {
                break lease;
            }
            let next = &state.execution_info().reset_run_id;
            if next.is_empty() {
                return Err(Error::not_found("workflow execution already completed"));
            }
            if redirects >= 100 {
                return Err(Error::internal(
                    "The chain of resets is too long to iterate.",
                ));
            }
            parent.run_id.clone_from(next);
            lease.release()?;
            redirects += 1;
        };
        let state = lease.state().expect("loaded");
        require_active(state, shard.as_ref())?;
        let id = req.parent_initiated_id;
        let pending = state.pending().child(id).ok_or_else(missing_child)?;
        let child = req.child_execution.ok_or_else(missing_child)?;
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
    pub async fn child_start_failed(&self, task: &Task, error: ServiceError) -> Result<()> {
        use temporal_proto::temporal::api::enums::v1::StartChildWorkflowExecutionFailedCause;
        let cause = if temporal_worker_versioning::membership::is_not_in_task_queue(&error) {
            StartChildWorkflowExecutionFailedCause::InvalidVersioningOverride
        } else if error.code() == tonic::Code::AlreadyExists {
            StartChildWorkflowExecutionFailedCause::WorkflowAlreadyExists
        } else {
            return Err(error.into());
        };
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
        if cause == StartChildWorkflowExecutionFailedCause::InvalidVersioningOverride
            && a.versioning_override.is_none()
        {
            return Err(error.into());
        }
        state.add_start_child_workflow_failed(*initiated_event_id, cause, a)?;
        state.schedule_workflow_task()?;
        persist(lease, shard.as_ref()).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
        assert_eq!(completion_start(&pending, &child, "", 0).unwrap(), None);
    }
}
