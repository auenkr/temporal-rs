//! Convert classic activity replication tasks from the latest persisted attempt.
use super::*;
use crate::workflow::event_loader::is_not_found;
use temporal_proto::temporal::server::api::enums::v1::WorkflowExecutionState as State;
use temporal_proto::temporal::server::api::persistence::v1::activity_info::BuildIdInfo;
use temporal_proto::temporal::server::api::replication::v1::SyncActivityTaskAttributes;

impl Sender {
    pub(super) async fn activity_task(
        &self,
        task: &Task,
        event_id: i64,
        version: i64,
    ) -> Result<Option<ReplicationTask>> {
        let key = &task.workflow_key;
        let request = WorkflowKeyRequest {
            shard_id: self.shard.shard_id(),
            namespace_id: key.namespace_id.clone(),
            workflow_id: key.workflow_id.clone(),
            run_id: key.run_id.clone(),
            archetype_id: workflow_archetype_id(),
        };
        let state = match self.shard.get_workflow_execution(request).await {
            Ok(record) => record.state,
            Err(error) if is_not_found(&error) => return Ok(None),
            Err(error) => return Err(error),
        };
        // Completion or a newer activity version can supersede a queued sync.
        if !matches!(
            state.execution_state.state(),
            State::Created | State::Running
        ) {
            return Ok(None);
        }
        let Some(ai) = state
            .activity_infos
            .get(&event_id)
            .filter(|ai| ai.version == version)
        else {
            return Ok(None);
        };
        let info = &state.execution_info;
        let histories = info
            .version_histories
            .as_ref()
            .ok_or_else(|| Error::internal("activity replication missing version histories"))?;
        let (build, redirect) = match &ai.build_id_info {
            Some(BuildIdInfo::UseWorkflowBuildIdInfo(data)) => {
                (data.last_used_build_id.clone(), data.last_redirect_counter)
            }
            Some(BuildIdInfo::LastIndependentlyAssignedBuildId(id)) => (id.clone(), 0),
            None => (String::new(), 0),
        };
        let attributes = SyncActivityTaskAttributes {
            namespace_id: key.namespace_id.clone(),
            workflow_id: key.workflow_id.clone(),
            run_id: key.run_id.clone(),
            version,
            scheduled_event_id: event_id,
            scheduled_time: ai.scheduled_time,
            started_event_id: ai.started_event_id,
            start_version: ai.start_version,
            started_time: ai.started_time.filter(|_| ai.started_event_id != 0),
            last_heartbeat_time: ai.last_heartbeat_update_time,
            details: ai.last_heartbeat_details.clone(),
            attempt: ai.attempt,
            last_failure: ai.retry_last_failure.clone(),
            last_worker_identity: ai.retry_last_worker_identity.clone(),
            last_started_build_id: build,
            last_started_redirect_counter: redirect,
            base_execution_info: info.base_execution_info.clone(),
            version_history: Some(version_history::current(histories)?.clone()),
            first_scheduled_time: ai.first_scheduled_time,
            last_attempt_complete_time: ai.last_attempt_complete_time,
            stamp: ai.stamp,
            paused: ai.paused,
            // Go distinguishes a zero interval from older senders omitting the policy.
            retry_initial_interval: Some(ai.retry_initial_interval.unwrap_or_default()),
            retry_maximum_interval: ai.retry_maximum_interval,
            retry_maximum_attempts: ai.retry_maximum_attempts,
            retry_backoff_coefficient: ai.retry_backoff_coefficient,
        };
        Ok(Some(ReplicationTask {
            task_type: ReplicationTaskType::SyncActivityTask as i32,
            source_task_id: task.task_id,
            visibility_time: Some(to_proto_timestamp(task.visibility_time)),
            attributes: Some(Attributes::SyncActivityTaskAttributes(attributes)),
            ..Default::default()
        }))
    }
}
