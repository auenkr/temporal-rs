//! Workflow-backed activity dispatch and completion.
use super::*;
use crate::tasks::{Task, TaskKind};
use crate::workflow::activity::clear_started_state;
use crate::workflow::activity_metrics::{self, Attempt, Outcome};
use crate::workflow::event_loader::EventLoader;
use crate::workflow::mutable_state::{ActivityStart, is_session_activity};
use temporal_common::error::ErrorKind;
use temporal_common::metrics::defs::names;
use temporal_dynamicconfig::keys;
use temporal_proto::temporal::api::common::v1::{RetryPolicy, WorkflowType};
use temporal_proto::temporal::api::enums::v1::VersioningBehavior;
use temporal_proto::temporal::api::history::v1::ActivityTaskCompletedEventAttributes;
use temporal_proto::temporal::server::api::matchingservice::v1::AddActivityTaskRequest;
use temporal_proto::temporal::server::api::token::v1::Task as Token;

use temporal_proto::temporal::server::api::persistence::v1::ActivityInfo;
use temporal_proto::temporal::server::api::persistence::v1::activity_info::BuildIdInfo;
use temporal_proto::temporal::server::api::taskqueue::v1::TaskVersionDirective;
use temporal_validation::{priorities, size};
use temporal_worker_versioning::{capabilities, version};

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
        if !req.component_ref.is_empty() {
            let mut lease = self.standalone_lease(&req.component_ref).await?;
            let (reply, changed) = lease
                .state()
                .expect("loaded")
                .start_standalone_attempt(req)?;
            if changed {
                lease = persist_active(lease, shard.as_ref()).await?;
            }
            lease.release()?;
            return Ok(reply);
        }
        let poll = req
            .poll_request
            .ok_or_else(|| Error::invalid_argument("Missing activity poll"))?;
        let id = req.scheduled_event_id;
        let namespace_id = req.namespace_id.clone();
        let key = key(req.namespace_id, req.workflow_execution)?;
        let mut lease = self
            .running_activity(
                &shard,
                key,
                req.clock,
                id,
                names::HISTORY_RECORD_ACTIVITY_TASK_STARTED_SCOPE,
            )
            .await?;
        let state = lease.state().expect("loaded");
        let ai = state.pending().activity(id).ok_or_else(|| {
            Error::not_found(
                "invalid activityID or activity already timed out or invoking workflow is completed",
            )
        })?;
        let duplicate = ai.started_event_id != EMPTY_EVENT_ID;
        if duplicate && ai.request_id != req.request_id {
            return Err(ServiceError::task_already_started("Activity").into());
        }
        if !duplicate && ai.stamp != req.stamp {
            return Err(ServiceError::new(
                ErrorKind::ObsoleteMatchingTask,
                format!(
                    "Activity task rejected; stamp has changed. Id: {},: type: {}, current stamp: {}",
                    ai.activity_id,
                    ai.activity_type.as_ref().map_or("", |t| t.name.as_str()),
                    ai.stamp
                ),
            )
            .into());
        }
        // Matching drops obsolete tasks, so these errors come first whichever cluster is active.
        Self::active_namespace(&shard, &namespace_id).await?;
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
            if state.deployment_transition().is_some() {
                return Err(ServiceError::activity_start_during_transition().into());
            }
            if worker != current && behavior != VersioningBehavior::Pinned {
                let versions = self
                    .reset_versions
                    .as_ref()
                    .ok_or_else(|| Error::unavailable("missing Matching routing client"))?;
                let info = state.execution_info();
                let (target, revision) = versions
                    .workflow_target(state.namespace().id(), &info.task_queue, &info.workflow_id)
                    .await?;
                let newer = keys::USE_REVISION_NUMBER_FOR_WORKER_VERSIONING
                    .get(&self.dynamic)
                    .value(state.namespace().name())
                    && req.task_dispatch_revision_number > revision
                    && worker.as_ref().map_or("", |d| d.series_name.as_str())
                        == target.as_ref().map_or("", |d| d.series_name.as_str());
                if worker == target || newer {
                    state.start_deployment_transition(
                        worker.as_ref(),
                        req.task_dispatch_revision_number,
                    )?;
                    Self::persist_request(shard.as_ref(), lease, true).await?;
                    return Err(ServiceError::activity_start_during_transition().into());
                }
            }
            // Keep the original slots when Matching redelivers a start request.
            state.update_activity(id, |ai| ai.limiters = req.limiters)?;
            state.add_activity_task_started(ActivityStart {
                scheduled_event_id: id,
                request_id: req.request_id,
                identity: poll.identity,
                version_stamp: capabilities::stamp(
                    poll.worker_version_capabilities.as_ref(),
                    poll.deployment_options.as_ref(),
                )
                .filter(|stamp| stamp.use_versioning),
                redirect_info: req.build_id_redirect_info,
                worker_control_task_queue: poll.worker_control_task_queue,
                deployment: worker,
                started_clock: Some(shard.new_vector_clock()?),
            })?;
        }
        let ai = state.pending().activity(id).expect("activity started");
        let mut response = api::RecordActivityTaskStartedResponse {
            scheduled_event: Some((*event).clone()),
            current_attempt_scheduled_time: ai.scheduled_time,
            started_time: ai.started_time,
            attempt: ai.attempt,
            clock: ai.started_clock,
            priority: priorities::merge(
                state.execution_info().priority.as_ref(),
                ai.priority.as_ref(),
            ),
            ..Default::default()
        };
        if duplicate {
            if response.clock.is_none() {
                response.clock = Some(shard.new_vector_clock()?);
            }
        } else {
            response.heartbeat_details = ai.last_heartbeat_details.clone();
            response.version = ai.version;
            response.start_version = ai.start_version;
            response.workflow_type = Some(WorkflowType {
                name: state.execution_info().workflow_type_name.clone(),
            });
            response.workflow_namespace = state.namespace().name().to_owned();
            response.retry_policy = Some(RetryPolicy {
                initial_interval: ai.retry_initial_interval,
                backoff_coefficient: ai.retry_backoff_coefficient,
                maximum_interval: ai.retry_maximum_interval,
                maximum_attempts: ai.retry_maximum_attempts,
                non_retryable_error_types: ai.retry_non_retryable_error_types.clone(),
            });
            response.nexus_serialization_context = state
                .execution_info()
                .propagated_nexus_serialization_context
                .clone();
        }
        // Go commits the workflow update even on a same-request replay. The
        // activity itself retains its original clock, routing and start time.
        persist_active(lease, shard.as_ref()).await?.release()?;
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
        Self::active_namespace(&shard, &req.namespace_id).await?;
        let key = WorkflowKey::new(&token.namespace_id, &token.workflow_id, &token.run_id);
        let mut lease = self
            .running_activity(
                &shard,
                key,
                token.clock.take(),
                token.scheduled_event_id,
                names::HISTORY_RECORD_ACTIVITY_TASK_HEARTBEAT_SCOPE,
            )
            .await?;
        let state = lease.state().expect("loaded");
        let ai = super::activity_failure::find(state, &token)?;
        let response = api::RecordActivityTaskHeartbeatResponse {
            cancel_requested: ai.cancel_requested,
            activity_paused: ai.paused,
            activity_reset: ai.activity_reset,
        };
        let version = state.current_version();
        let now = crate::time::to_proto_timestamp(state.now());
        activity_metrics::record_heartbeat(
            &shard.services().metrics,
            state.namespace().name(),
            request.details.as_ref(),
        );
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
        let operation = names::HISTORY_RESPOND_ACTIVITY_TASK_COMPLETED_SCOPE;
        let shard = self.shard()?;
        let mut lease = self
            .activity_lease(&shard, &mut token, &req.namespace_id, operation)
            .await?;
        let state = lease.state().expect("loaded");
        let ai = super::activity_failure::find_for_completion(state, &token)?;
        let scheduled_event_id = ai.scheduled_event_id;
        // Taken before the start is made up, so that it has no latency.
        let attempt = Attempt::new(
            state,
            &ai,
            &token.activity_type,
            capabilities::deployment_version(request.deployment_options.as_ref()),
        );
        activity_metrics::record_payload(
            &shard.services().metrics,
            state.namespace().name(),
            operation,
            size::optional_payloads(request.result.as_ref()),
        );
        if ai.started_event_id == EMPTY_EVENT_ID {
            state.add_activity_task_started(ActivityStart {
                scheduled_event_id,
                identity: request.identity.clone(),
                ..Default::default()
            })?;
        }
        let ai = state
            .pending()
            .activity(scheduled_event_id)
            .expect("activity started");
        let attributes = ActivityTaskCompletedEventAttributes {
            scheduled_event_id,
            started_event_id: ai.started_event_id,
            result: request.result,
            identity: request.identity,
            worker_version: request.worker_version.clone(),
        };
        state.add_activity_task_completed(attributes, request.worker_version)?;
        self.persist_activity(&shard, lease, true).await?;
        self.record_attempt(&shard, &attempt, operation, Outcome::Succeeded, true);
        Ok(api::RespondActivityTaskCompletedResponse::default())
    }
}

pub(super) fn valid_attempt(
    token: &Token,
    ai: &temporal_proto::temporal::server::api::persistence::v1::ActivityInfo,
) -> bool {
    (token.scheduled_event_id == EMPTY_EVENT_ID || ai.attempt == token.attempt)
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
    fn activity_directive_matches_go() {
        for (assigned, legacy) in [("", ""), ("", "old"), ("assigned", "old")] {
            for compatible in [true, false] {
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
