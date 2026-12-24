//! Embedded, unversioned activity tasks.
use super::*;
use crate::history_builder::factory;
use crate::tasks::{Task, TaskKind};
use crate::time::{Duration, from_proto_duration, to_proto_duration};
use crate::workflow::activity::clear_started_state;
use crate::workflow::event_loader::EventLoader;
use crate::workflow::mutable_state::{ActivityStart, is_session_activity};
use temporal_common::error::ErrorKind;
use temporal_proto::temporal::api::command::v1::ScheduleActivityTaskCommandAttributes;
use temporal_proto::temporal::api::common::v1::{RetryPolicy, WorkflowType};
use temporal_proto::temporal::api::enums::v1::TaskQueueKind;
use temporal_proto::temporal::api::history::v1::ActivityTaskCompletedEventAttributes;
use temporal_proto::temporal::server::api::enums::v1::WorkflowTaskType;
use temporal_proto::temporal::server::api::matchingservice::v1::AddActivityTaskRequest;
use temporal_proto::temporal::server::api::token::v1::Task as Token;

use temporal_proto::temporal::server::api::persistence::v1::ActivityInfo;
use temporal_proto::temporal::server::api::persistence::v1::activity_info::BuildIdInfo;
use temporal_proto::temporal::server::api::taskqueue::v1::TaskVersionDirective;
use temporal_validation::priorities;
use temporal_worker_versioning::{capabilities, version};

fn compatible_queue(
    use_workflow: bool,
    assigned: &str,
    workflow_queue: &str,
    activity_queue: &str,
) -> bool {
    !use_workflow
        || !assigned.is_empty()
        || activity_queue.is_empty()
        || workflow_queue == activity_queue
}

fn build_directive(compatible: bool, assigned: &str, legacy: &str) -> Option<TaskVersionDirective> {
    if !compatible {
        return Some(capabilities::use_assignment_rules_directive());
    }
    let id = if assigned.is_empty() {
        legacy
    } else {
        assigned
    };
    (!id.is_empty()).then(|| capabilities::build_id_directive(id))
}

pub(super) fn schedule(
    state: &mut MutableState,
    completed: i64,
    mut command: ScheduleActivityTaskCommandAttributes,
) -> Result<()> {
    if command.activity_id.is_empty()
        || command
            .activity_type
            .as_ref()
            .is_none_or(|t| t.name.is_empty())
    {
        return Err(Error::invalid_argument("Activity ID and type are required"));
    }
    let in_session = command
        .session_options
        .as_ref()
        .is_some_and(|options| options.placement.is_some());
    if in_session && state.session_worker_queue().is_empty() {
        return Err(Error::invalid_argument(
            "Workflow-session activities require the workflow to be bound to a worker servicing \
             sessions, and it is not bound now",
        ));
    }
    let queue = command.task_queue.get_or_insert_default();
    if queue.name.is_empty() {
        queue.name.clone_from(&state.execution_info().task_queue);
    }
    let on_workflow_queue = queue.name == state.execution_info().task_queue;
    if in_session && !on_workflow_queue {
        return Err(Error::invalid_argument(
            "Workflow-session activities must use the workflow task queue",
        ));
    }
    // Such a worker polls only its own queue, so the activity would wait for another worker.
    if !in_session && on_workflow_queue && state.has_exclusive_binding() {
        return Err(Error::invalid_argument(
            "Activities on the task queue of a workflow bound to a single-session worker require \
             workflow-session placement",
        ));
    }
    if !compatible_queue(
        command.use_workflow_build_id,
        &state.execution_info().assigned_build_id,
        &state.execution_info().task_queue,
        &queue.name,
    ) {
        return Err(Error::invalid_argument(
            "Activity with UseCompatibleVersion cannot run on different task queue.",
        ));
    }
    queue.kind = TaskQueueKind::Normal as i32;
    let run = from_proto_duration(state.execution_info().workflow_run_timeout.as_ref());
    let total = from_proto_duration(command.schedule_to_close_timeout.as_ref());
    let start = from_proto_duration(command.schedule_to_start_timeout.as_ref());
    let execution = from_proto_duration(command.start_to_close_timeout.as_ref());
    let heartbeat = from_proto_duration(command.heartbeat_timeout.as_ref());
    if [total, start, execution, heartbeat]
        .into_iter()
        .any(|d| d < Duration::ZERO)
        || (total.is_zero() && execution.is_zero())
    {
        return Err(Error::invalid_argument("Invalid activity timeout"));
    }
    let bounded = |value: Duration, max: Duration| {
        if value.is_zero() || (!max.is_zero() && value > max) {
            max
        } else {
            value
        }
    };
    let total = bounded(total, run);
    let execution = bounded(execution, total);
    command.schedule_to_close_timeout = Some(to_proto_duration(total));
    command.schedule_to_start_timeout = Some(to_proto_duration(bounded(start, total)));
    command.start_to_close_timeout = Some(to_proto_duration(execution));
    command.heartbeat_timeout = Some(to_proto_duration(heartbeat.min(execution)));
    let retry = command.retry_policy.get_or_insert_default();
    if from_proto_duration(retry.initial_interval.as_ref()).is_zero() {
        retry.initial_interval = Some(to_proto_duration(Duration::from_secs(1)));
    }
    if retry.backoff_coefficient == 0.0 {
        retry.backoff_coefficient = 2.0;
    }
    if from_proto_duration(retry.maximum_interval.as_ref()).is_zero() {
        let initial = from_proto_duration(retry.initial_interval.as_ref());
        retry.maximum_interval = Some(to_proto_duration(initial * 100));
    }
    state
        .add_activity_task_scheduled(factory::activity_task_scheduled(completed, command), false)?;
    Ok(())
}

pub(super) async fn persist_active(lease: Lease, shard: &dyn ShardContext) -> Result<Lease> {
    lease
        .persist(
            shard,
            Write::Update(UpdateWorkflowMode::UpdateCurrent),
            TransactionPolicy::Active,
            None,
            WriteEffects::default(),
        )
        .await
}

/// The task for Matching. Its clock tells which shard owner sent it.
fn dispatch(
    shard: &dyn ShardContext,
    state: &MutableState,
    ai: &ActivityInfo,
    task: &Task,
) -> AddActivityTaskRequest {
    let task_queue = state.activity_task_queue(ai);
    let key = &task.workflow_key;
    let info = state.execution_info();
    let behavior = state.effective_versioning_behavior();
    let version_directive = if behavior as i32 != 0 {
        Some(TaskVersionDirective {
            behavior: behavior as i32,
            deployment_version: state
                .effective_deployment()
                .as_ref()
                .map(version::from_deployment),
            revision_number: state.versioning_revision_number(),
            ..Default::default()
        })
    } else {
        build_directive(
            ai.use_compatible_version
                || matches!(
                    ai.build_id_info,
                    Some(BuildIdInfo::UseWorkflowBuildIdInfo(_))
                ),
            &info.assigned_build_id,
            capabilities::build_id_if_using_versioning(
                info.most_recent_worker_version_stamp.as_ref(),
            ),
        )
    };
    AddActivityTaskRequest {
        version_directive,
        session_directive: state.session_directive(&task_queue),
        namespace_id: key.namespace_id.clone(),
        execution: Some(WorkflowExecution {
            workflow_id: key.workflow_id.clone(),
            run_id: key.run_id.clone(),
        }),
        task_queue: Some(task_queue),
        scheduled_event_id: ai.scheduled_event_id,
        schedule_to_start_timeout: ai.schedule_to_start_timeout,
        clock: Some(VectorClock {
            clock: task.task_id,
            ..shard.current_vector_clock()
        }),
        priority: priorities::merge(info.priority.as_ref(), ai.priority.as_ref()),
        stamp: ai.stamp,
        ..Default::default()
    }
}

impl WorkflowApi {
    pub async fn prepare_activity_transfer(
        &self,
        task: &Task,
    ) -> Result<Option<AddActivityTaskRequest>> {
        let TaskKind::Activity {
            scheduled_event_id,
            version,
            stamp,
            ..
        } = &task.kind
        else {
            return Err(Error::invalid_argument("Expected an activity transfer"));
        };
        let shard = self.shard()?;
        let key = &task.workflow_key;
        let mut lease = self.running(&shard, key.clone(), None).await?;
        let state = lease.state().expect("loaded");
        if !state
            .namespace()
            .is_active_in(shard.services().clusters.current_cluster_name())
        {
            return Err(Error::unavailable("standby activity transfer"));
        }
        let Some(ai) = state.pending().activity(*scheduled_event_id).filter(|ai| {
            ai.version == *version
                && ai.stamp == *stamp
                && ai.started_event_id == EMPTY_EVENT_ID
                && !ai.paused
                && !state.waits_for_session_binding(ai)
        }) else {
            lease.release()?;
            return Ok(None);
        };
        let request = dispatch(shard.as_ref(), state, ai, task);
        lease.release()?;
        Ok(Some(request))
    }

    /// The next attempt of an activity, after its backoff.
    pub async fn prepare_activity_retry(
        &self,
        task: &Task,
    ) -> Result<Option<AddActivityTaskRequest>> {
        let TaskKind::ActivityRetry {
            event_id,
            version,
            attempt,
            stamp,
        } = task.kind
        else {
            return Err(Error::invalid_argument("Expected an activity retry"));
        };
        let shard = self.shard()?;
        let mut lease = self
            .running(&shard, task.workflow_key.clone(), None)
            .await?;
        let state = lease.state().expect("loaded");
        super::child::require_active(state, shard.as_ref())?;
        let is_global = state.namespace().is_global();
        let is_due = state.pending().activity(event_id).is_some_and(|ai| {
            ai.stamp == stamp
                && !ai.paused
                && ai.attempt <= attempt
                && ai.started_event_id == EMPTY_EVENT_ID
                && (!is_global || ai.version == version)
        });
        if !is_due {
            lease.release()?;
            return Ok(None);
        }
        if state.pause_activity_by_rules(event_id)? {
            state.update_activity(event_id, clear_started_state)?;
            persist_active(lease, shard.as_ref()).await?.release()?;
            return Ok(None);
        }
        let ai = state.pending().activity(event_id).expect("still pending");
        let waits = state.waits_for_session_binding(ai);
        let request = (!waits).then(|| dispatch(shard.as_ref(), state, ai, task));
        lease.release()?;
        Ok(request)
    }

    pub async fn record_activity_task_started(
        &self,
        req: api::RecordActivityTaskStartedRequest,
    ) -> Result<api::RecordActivityTaskStartedResponse> {
        let shard = self.shard()?;
        let poll = req
            .poll_request
            .ok_or_else(|| Error::invalid_argument("Missing activity poll"))?;
        if poll
                .worker_version_capabilities
                .as_ref()
                .is_some_and(|v| v.use_versioning)
        {
            return Err(Error::NotPorted("versioned activity poll"));
        }
        let mut lease = self
            .running(
                &shard,
                key(req.namespace_id, req.workflow_execution)?,
                req.clock,
            )
            .await?;
        let state = lease.state().expect("loaded");
        let id = req.scheduled_event_id;
        let ai = state
            .pending()
            .activity(id)
            .ok_or_else(|| Error::not_found("Activity task not found"))?;
        let duplicate = ai.started_event_id != EMPTY_EVENT_ID;
        if duplicate && ai.request_id != req.request_id {
            return Err(ServiceError::task_already_started("Activity").into());
        }
        if !duplicate && ai.stamp != req.stamp {
            return Err(ServiceError::new(
                ErrorKind::ObsoleteMatchingTask,
                "Activity stamp mismatch",
            )
            .into());
        }
        if !state
            .namespace()
            .is_active_in(shard.services().clusters.current_cluster_name())
        {
            return Err(Error::unavailable("standby activity poll"));
        }
        // The rules are applied to later attempts when these are scheduled.
        if !duplicate && ai.attempt <= 1 && state.pause_activity_by_rules(id)? {
            state.update_activity(id, clear_started_state)?;
            persist_active(lease, shard.as_ref()).await?.release()?;
            return Err(Error::not_found(format!(
                "Activity task with this stamp not found: {}",
                req.stamp
            )));
        }
        let ai = state.pending().activity(id).expect("still pending");
        let polled = poll.task_queue.as_ref().map_or("", |queue| &*queue.name);
        if !duplicate && is_session_activity(ai) && polled != state.session_worker_queue() {
            return Err(ServiceError::new(
                ErrorKind::ObsoleteMatchingTask,
                "session activity started off its bound worker's sticky queue",
            )
            .into());
        }
        let loader = EventLoader {
            cache: shard.event_cache().clone(),
            shard_id: shard.shard_id(),
            shard_uuid: shard.owner().to_owned(),
        };
        let event = loader.activity_scheduled_event(state, id).await?;
        if !duplicate {
            // Keep the original slots when Matching redelivers a start request.
            state.update_activity(id, |ai| ai.limiters = req.limiters)?;
            state.add_activity_task_started(ActivityStart {
                scheduled_event_id: id,
                request_id: req.request_id,
                identity: poll.identity,
                worker_control_task_queue: poll.worker_control_task_queue,
                started_clock: Some(shard.new_vector_clock()?),
                ..Default::default()
            })?;
        }
        let ai = state.pending().activity(id).expect("activity started");
        let response = api::RecordActivityTaskStartedResponse {
            scheduled_event: Some((*event).clone()),
            current_attempt_scheduled_time: ai.scheduled_time,
            started_time: ai.started_time,
            attempt: ai.attempt,
            clock: ai.started_clock,
            heartbeat_details: ai.last_heartbeat_details.clone(),
            version: ai.version,
            start_version: ai.start_version,
            workflow_type: Some(WorkflowType {
                name: state.execution_info().workflow_type_name.clone(),
            }),
            workflow_namespace: state.namespace().name().to_owned(),
            priority: ai
                .priority
                .clone()
                .or_else(|| state.execution_info().priority.clone()),
            retry_policy: Some(RetryPolicy {
                initial_interval: ai.retry_initial_interval,
                backoff_coefficient: ai.retry_backoff_coefficient,
                maximum_interval: ai.retry_maximum_interval,
                maximum_attempts: ai.retry_maximum_attempts,
                non_retryable_error_types: ai.retry_non_retryable_error_types.clone(),
            }),
            nexus_serialization_context: state
                .execution_info()
                .propagated_nexus_serialization_context
                .clone(),
            ..Default::default()
        };
        if !duplicate {
            lease = persist_active(lease, shard.as_ref()).await?;
        }
        lease.release()?;
        Ok(response)
    }

    pub async fn record_activity_task_heartbeat(
        &self,
        mut token: Token,
        req: api::RecordActivityTaskHeartbeatRequest,
    ) -> Result<api::RecordActivityTaskHeartbeatResponse> {
        let request = req
            .heartbeat_request
            .ok_or_else(|| Error::invalid_argument("Missing activity heartbeat"))?;
        if !token.component_ref.is_empty() || req.namespace_id != token.namespace_id {
            return Err(Error::invalid_argument("Invalid activity token"));
        }
        let shard = self.shard()?;
        let key = WorkflowKey::new(&token.namespace_id, &token.workflow_id, &token.run_id);
        let mut lease = self.running(&shard, key, token.clock.take()).await?;
        let state = lease.state().expect("loaded");
        let ai = if token.scheduled_event_id == EMPTY_EVENT_ID {
            state.pending().activity_by_id(&token.activity_id)
        } else {
            state.pending().activity(token.scheduled_event_id)
        }
        .filter(|ai| valid_attempt(&token, ai))
        .ok_or_else(|| Error::not_found("Activity task not found"))?;
        let response = api::RecordActivityTaskHeartbeatResponse {
            cancel_requested: ai.cancel_requested,
            activity_paused: ai.paused,
            activity_reset: ai.activity_reset,
        };
        let version = state.current_version();
        let now = crate::time::to_proto_timestamp(state.now());
        state.update_activity(ai.scheduled_event_id, |ai| {
            ai.version = version;
            ai.last_heartbeat_details = request.details;
            ai.last_heartbeat_update_time = Some(now);
            if !request.identity.is_empty() {
                ai.retry_last_worker_identity = request.identity;
            }
        })?;
        lease
            .persist(
                shard.as_ref(),
                Write::Update(UpdateWorkflowMode::UpdateCurrent),
                TransactionPolicy::Active,
                None,
                WriteEffects::default(),
            )
            .await?
            .release()?;
        Ok(response)
    }

    pub async fn respond_activity_task_completed(
        &self,
        mut token: Token,
        req: api::RespondActivityTaskCompletedRequest,
    ) -> Result<api::RespondActivityTaskCompletedResponse> {
        let request = req
            .complete_request
            .ok_or_else(|| Error::invalid_argument("Missing activity completion"))?;
        if !token.component_ref.is_empty()
            || token.run_id.is_empty()
            || req.namespace_id != token.namespace_id
        {
            return Err(Error::invalid_argument("Invalid activity token"));
        }
        let shard = self.shard()?;
        let key = WorkflowKey::new(&token.namespace_id, &token.workflow_id, &token.run_id);
        let mut lease = self.running(&shard, key, token.clock.take()).await?;
        let state = lease.state().expect("loaded");
        let ai = state
            .pending()
            .activity(token.scheduled_event_id)
            .filter(|ai| ai.activity_id == token.activity_id && valid_attempt(&token, ai))
            .ok_or_else(|| Error::not_found("Activity task not found"))?;
        let attributes = ActivityTaskCompletedEventAttributes {
            scheduled_event_id: token.scheduled_event_id,
            started_event_id: ai.started_event_id,
            result: request.result,
            identity: request.identity,
            worker_version: request.worker_version.clone(),
        };
        state.add_activity_task_completed(attributes, request.worker_version)?;
        if !state.has_pending_workflow_task() {
            state.add_workflow_task_scheduled(false, WorkflowTaskType::Normal)?;
        }
        lease
            .persist(
                shard.as_ref(),
                Write::Update(UpdateWorkflowMode::UpdateCurrent),
                TransactionPolicy::Active,
                None,
                WriteEffects::default(),
            )
            .await?
            .release()?;
        Ok(api::RespondActivityTaskCompletedResponse::default())
    }
}

fn valid_attempt(
    token: &Token,
    ai: &temporal_proto::temporal::server::api::persistence::v1::ActivityInfo,
) -> bool {
    ai.started_event_id != EMPTY_EVENT_ID
        && (token.scheduled_event_id == EMPTY_EVENT_ID || ai.attempt == token.attempt)
        && if token.start_version != 0 && ai.start_version != 0 {
            ai.start_version == token.start_version
        } else {
            token.version == 0 || ai.version == token.version
        }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn activity_queue_and_directive_match_go() {
        for (assigned, legacy) in [("", ""), ("", "old"), ("assigned", "old")] {
            for queue in ["", "workflow", "other"] {
                for compatible in [true, false] {
                    let valid = compatible_queue(compatible, assigned, "workflow", queue);
                    assert_eq!(
                        valid,
                        !(compatible && assigned.is_empty() && queue == "other")
                    );
                    let expected = match (compatible, assigned, legacy) {
                        (false, _, _) => Some(capabilities::use_assignment_rules_directive()),
                        (true, "", "") => None,
                        (true, "", "old") => Some(capabilities::build_id_directive("old")),
                        _ => Some(capabilities::build_id_directive("assigned")),
                    };
                    assert_eq!(build_directive(compatible, assigned, legacy), expected);
                }
            }
        }
    }
}
