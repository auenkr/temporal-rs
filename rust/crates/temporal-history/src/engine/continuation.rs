//! Close the previous run and create its successor through one fenced shard update.
use super::*;
use crate::history_builder::EventAttributes;
use crate::time::{Duration, sub, time_value, to_proto_duration, to_proto_timestamp};
use crate::workflow::event_loader::EventLoader;
use crate::workflow::mutable_state::ContinueAsNew;
use temporal_proto::temporal::api::command::v1::ContinueAsNewWorkflowExecutionCommandAttributes;
use temporal_proto::temporal::api::common::v1::{Memo, SearchAttributes, WorkflowType};
use temporal_proto::temporal::api::enums::v1::{
    PendingActivityState, PendingWorkflowTaskState, TaskQueueKind,
};
use temporal_proto::temporal::api::history::v1::{
    ActivityTaskScheduledEventAttributes, WorkflowExecutionStartedEventAttributes,
};
use temporal_proto::temporal::api::taskqueue::v1::TaskQueue;
use temporal_proto::temporal::api::workflow::v1::pending_activity_info::{
    AssignedBuildId, PauseInfo,
    pause_info::{Manual, PausedBy, Rule},
};
use temporal_proto::temporal::api::workflow::v1::{
    PendingActivityInfo, PendingChildExecutionInfo, PendingWorkflowTaskInfo, RequestIdInfo,
    WorkflowExecutionConfig, WorkflowExecutionExtendedInfo, WorkflowExecutionInfo,
    WorkflowExecutionPauseInfo,
};
use temporal_proto::temporal::server::api::persistence::v1::activity_info::{
    BuildIdInfo, PauseInfo as StoredPause, pause_info::PausedBy as StoredBy,
};
use uuid::Uuid;

fn loader(shard: &dyn ShardContext) -> EventLoader {
    EventLoader {
        cache: shard.event_cache().clone(),
        shard_id: shard.shard_id(),
        shard_uuid: shard.owner().to_owned(),
    }
}

/// Returns the ID of the closing event and the next run. The command has its defaults already.
pub(super) async fn prepare(
    shard: &dyn ShardContext,
    state: &mut MutableState,
    completed: i64,
    command: ContinueAsNewWorkflowExecutionCommandAttributes,
    versions: Option<&super::reset_versions::ResetVersions>,
) -> Result<(i64, Box<MutableState>)> {
    let mut is_task_queue_in_version = None;
    if let Some(version) = state.version_to_check_for_continue_as_new(&command) {
        let versions = versions.ok_or_else(|| Error::unavailable("missing Matching client"))?;
        let queue = command.task_queue.as_ref().expect("changed task queue");
        let member = versions
            .checker
            .is_workflow_task_queue_in_version(state.namespace().id(), &queue.name, &version)
            .await?;
        is_task_queue_in_version = Some(member);
    }
    let parent_namespace = if state.has_parent() {
        let id = &state.execution_info().parent_namespace_id;
        let parent = shard.services().namespaces.by_id(id).await;
        // Like Go, continue without the name if the parent's namespace is gone.
        parent.map_or_else(|_| String::new(), |namespace| namespace.name().to_owned())
    } else {
        String::new()
    };
    let start_event = loader(shard).start_event(state).await?;
    let (event, next) = state.add_continued_as_new(ContinueAsNew {
        workflow_task_completed_event_id: completed,
        command,
        new_run_id: Uuid::new_v4().to_string(),
        request_id: Uuid::new_v4().to_string(),
        parent_namespace,
        start_event: (*start_event).clone(),
        is_task_queue_in_version,
    })?;
    Ok((event.event_id, Box::new(next)))
}

fn describe_pause(state: &MutableState, pause: &StoredPause) -> PauseInfo {
    let paused_by = match &pause.paused_by {
        Some(StoredBy::Manual(manual)) => PausedBy::Manual(Manual {
            identity: manual.identity.clone(),
            reason: manual.reason.clone(),
        }),
        other => {
            let rule_id = match other {
                Some(StoredBy::RuleId(id)) => id.clone(),
                _ => String::new(),
            };
            let mut rule = Rule::default();
            if let Some(source) = state.namespace().workflow_rule(&rule_id) {
                rule.identity.clone_from(&source.created_by_identity);
                rule.reason.clone_from(&source.description);
            }
            rule.rule_id = rule_id;
            PausedBy::Rule(rule)
        }
    };
    PauseInfo {
        pause_time: pause.pause_time,
        paused_by: Some(paused_by),
    }
}

async fn pending_activities(
    events: &EventLoader,
    state: &MutableState,
) -> Result<Vec<PendingActivityInfo>> {
    let now = state.now();
    let mut activities = Vec::new();
    for ai in state.pending().activities().items().values() {
        let activity_type = if let Some(kind) = &ai.activity_type {
            Some(kind.clone())
        } else {
            let event = events
                .activity_scheduled_event(state, ai.scheduled_event_id)
                .await?;
            ActivityTaskScheduledEventAttributes::of(&event)?
                .activity_type
                .clone()
        };
        let status = match (crate::workflow::activity::state(ai), ai.paused) {
            (PendingActivityState::Scheduled, true) => PendingActivityState::Paused,
            (PendingActivityState::Started, true) => PendingActivityState::PauseRequested,
            (status, _) => status,
        };
        let mut options = super::activity_options::current(ai);
        if let Some(queue) = &mut options.task_queue {
            queue.normal_name.clone_from(&queue.name);
        }
        let mut pending = PendingActivityInfo {
            activity_options: Some(options),
            pause_info: ai
                .pause_info
                .as_ref()
                .filter(|_| ai.paused)
                .map(|p| describe_pause(state, p)),
            last_worker_deployment_version: ai.last_worker_deployment_version.clone(),
            assigned_build_id: match &ai.build_id_info {
                Some(BuildIdInfo::UseWorkflowBuildIdInfo(_)) => {
                    Some(AssignedBuildId::UseWorkflowBuildId(()))
                }
                Some(BuildIdInfo::LastIndependentlyAssignedBuildId(id)) if !id.is_empty() => Some(
                    AssignedBuildId::LastIndependentlyAssignedBuildId(id.clone()),
                ),
                _ => None,
            },
            activity_id: ai.activity_id.clone(),
            activity_type,
            state: status as i32,
            scheduled_time: ai.scheduled_time,
            last_started_time: ai.started_time,
            last_worker_identity: ai.started_identity.clone(),
            last_attempt_complete_time: ai.last_attempt_complete_time,
            paused: ai.paused,
            priority: ai.priority.clone(),
            last_deployment_version: ai.last_deployment_version.clone(),
            attempt: 1,
            ..Default::default()
        };
        if !crate::time::is_zero(time_value(ai.last_heartbeat_update_time.as_ref())) {
            pending.last_heartbeat_time = ai.last_heartbeat_update_time;
            pending.heartbeat_details = ai.last_heartbeat_details.clone();
        }
        if ai.has_retry_policy {
            pending.attempt = ai.attempt.max(1);
            pending.maximum_attempts = ai.retry_maximum_attempts;
            pending.expiration_time = ai.retry_expiration_time;
            pending.last_failure = ai.retry_last_failure.clone();
            if pending.last_worker_identity.is_empty() {
                pending
                    .last_worker_identity
                    .clone_from(&ai.retry_last_worker_identity);
            }
            let scheduled = time_value(ai.scheduled_time.as_ref());
            if status == PendingActivityState::Scheduled && now < scheduled {
                pending.next_attempt_schedule_time = ai.scheduled_time;
                pending.current_retry_interval = Some(to_proto_duration(sub(
                    scheduled,
                    time_value(ai.last_attempt_complete_time.as_ref()),
                )));
            }
        }
        activities.push(pending);
    }
    Ok(activities)
}

impl WorkflowApi {
    pub async fn describe_workflow_execution(
        &self,
        input: api::DescribeWorkflowExecutionRequest,
    ) -> Result<api::DescribeWorkflowExecutionResponse> {
        let key = key(input.namespace_id, input.request.and_then(|r| r.execution))?;
        let shard = self.shard()?;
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
        let info = state.execution_info();
        let execution = state.execution_state();
        let events = loader(shard.as_ref());
        let start = events.start_event(state).await?;
        let close = if state.is_running() {
            None
        } else {
            Some(events.close_time(state).await?)
        };
        let attributes = WorkflowExecutionStartedEventAttributes::of(&start)?;
        let requests = execution.request_ids.iter().map(|(id, request)| {
            let buffered = request.event_id == crate::constants::BUFFERED_EVENT_ID;
            let info = RequestIdInfo {
                event_type: request.event_type,
                event_id: if buffered { 0 } else { request.event_id },
                buffered,
            };
            (id.clone(), info)
        });
        let response = api::DescribeWorkflowExecutionResponse {
            callbacks: state.describe_workflow_callbacks()?,
            pending_activities: pending_activities(&events, state).await?,
            pending_children: state
                .pending()
                .children()
                .items()
                .values()
                .map(|child| PendingChildExecutionInfo {
                    workflow_id: child.started_workflow_id.clone(),
                    run_id: child.started_run_id.clone(),
                    workflow_type_name: child.workflow_type_name.clone(),
                    initiated_id: child.initiated_event_id,
                    parent_close_policy: child.parent_close_policy,
                })
                .collect(),
            pending_workflow_task: state.pending_workflow_task().map(|task| {
                let started = task.started_event_id != EMPTY_EVENT_ID;
                let status = if started {
                    PendingWorkflowTaskState::Started
                } else {
                    PendingWorkflowTaskState::Scheduled
                };
                PendingWorkflowTaskInfo {
                    state: status as i32,
                    scheduled_time: Some(to_proto_timestamp(task.scheduled_time)),
                    original_scheduled_time: Some(to_proto_timestamp(task.original_scheduled_time)),
                    started_time: started.then(|| to_proto_timestamp(task.started_time)),
                    attempt: task.attempt,
                }
            }),
            execution_config: Some(WorkflowExecutionConfig {
                task_queue: Some(TaskQueue {
                    name: info.task_queue.clone(),
                    kind: TaskQueueKind::Normal as i32,
                    ..Default::default()
                }),
                workflow_execution_timeout: info.workflow_execution_timeout,
                workflow_run_timeout: info.workflow_run_timeout,
                default_workflow_task_timeout: info.default_workflow_task_timeout,
                user_metadata: start.user_metadata.clone(),
            }),
            workflow_execution_info: Some(WorkflowExecutionInfo {
                execution: Some(WorkflowExecution {
                    workflow_id: info.workflow_id.clone(),
                    run_id: execution.run_id.clone(),
                }),
                r#type: Some(WorkflowType {
                    name: info.workflow_type_name.clone(),
                }),
                start_time: execution.start_time,
                close_time: close.map(to_proto_timestamp),
                execution_time: info.execution_time,
                execution_duration: close.map(|time| {
                    // A delayed workflow can close before its first scheduled execution.
                    let duration = match info.execution_time.as_ref() {
                        Some(start) if !crate::time::is_zero(time) => {
                            sub(time, time_value(Some(start)))
                        }
                        _ => Duration::ZERO,
                    };
                    to_proto_duration(duration)
                }),
                status: execution.status,
                history_length: state.next_event_id() - 1,
                task_queue: info.task_queue.clone(),
                state_transition_count: info.state_transition_count,
                history_size_bytes: info.execution_stats.as_ref().map_or(0, |s| s.history_size),
                first_run_id: info.first_execution_run_id.clone(),
                root_execution: Some(WorkflowExecution {
                    workflow_id: info.root_workflow_id.clone(),
                    run_id: info.root_run_id.clone(),
                }),
                parent_namespace_id: info.parent_namespace_id.clone(),
                parent_execution: state.has_parent().then(|| WorkflowExecution {
                    workflow_id: info.parent_workflow_id.clone(),
                    run_id: info.parent_run_id.clone(),
                }),
                memo: Some(Memo {
                    fields: info.memo.clone(),
                }),
                search_attributes: Some(SearchAttributes {
                    indexed_fields: info.search_attributes.clone(),
                }),
                auto_reset_points: info.auto_reset_points.clone(),
                most_recent_worker_version_stamp: info.most_recent_worker_version_stamp.clone(),
                assigned_build_id: info.assigned_build_id.clone(),
                inherited_build_id: info.inherited_build_id.clone(),
                versioning_info: info.versioning_info.clone(),
                worker_deployment_name: info.worker_deployment_name.clone(),
                priority: info.priority.clone(),
                ..Default::default()
            }),
            workflow_extended_info: Some(WorkflowExecutionExtendedInfo {
                time_skipping_info: info.time_skipping_info.as_ref().map(|ts| {
                    temporal_proto::temporal::api::common::v1::TimeSkippingInfo {
                        current_time: Some(to_proto_timestamp(state.now())),
                        effective_config: ts.config.clone(),
                        fast_forward_info: super::time_skipping::fast_forward_info(Some(ts)),
                        current_session_skip_count: ts.session_skip_count,
                    }
                }),
                execution_expiration_time: info.workflow_execution_expiration_time,
                run_expiration_time: info.workflow_run_expiration_time,
                original_start_time: start.event_time,
                cancel_requested: info.cancel_requested,
                propagated_nexus_serialization_context: attributes
                    .propagated_nexus_serialization_context
                    .clone(),
                reset_run_id: info.reset_run_id.clone(),
                last_reset_time: state
                    .is_reset_run()
                    .then_some(execution.start_time)
                    .flatten(),
                request_id_infos: requests.collect(),
                pause_info: info
                    .pause_info
                    .as_ref()
                    .map(|pause| WorkflowExecutionPauseInfo {
                        paused_time: pause.pause_time,
                        identity: pause.identity.clone(),
                        reason: pause.reason.clone(),
                    }),
            }),
            ..Default::default()
        };
        lease.release()?;
        Ok(response)
    }
}
