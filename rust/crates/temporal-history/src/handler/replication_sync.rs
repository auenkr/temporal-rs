use crate::engine::describe::record_to_proto;
use crate::error::{Error, Result};
use crate::queues::convert::is_task_acked;
use crate::shard::ShardContext;
use crate::tasks::{Category, Task, TaskKind, WorkflowKey};
use crate::time::{Time, to_proto_timestamp};
use crate::workflow::event_loader::is_not_found;
use std::collections::BTreeMap;
use temporal_persistence::types::{WorkflowKeyRequest, workflow_archetype_id};
use temporal_persistence::version_history;
use temporal_proto::temporal::server::api::{
    enums::v1::{ReplicationTaskType, TaskType, WorkflowExecutionState},
    persistence::v1::{self as pb, activity_info::BuildIdInfo},
    replication::v1::{
        ReplicationTask, ReplicationTaskInfo, SyncActivityTaskAttributes, SyncHsmAttributes,
        SyncWorkflowStateTaskAttributes, replication_task::Attributes,
    },
};

fn sanitize_children(children: &mut BTreeMap<String, pb::StateMachineMap>) {
    for group in children.values_mut() {
        for node in group.machines_by_id.values_mut() {
            node.transition_count = 1;
            sanitize_children(&mut node.children);
        }
    }
}

fn sanitize(state: &mut pb::WorkflowMutableState) {
    if let Some(info) = &mut state.execution_info {
        info.workflow_execution_timer_task_status = 0;
        info.last_first_event_txn_id = 0;
        info.close_visibility_task_id = 0;
        info.close_transfer_task_id = 0;
        info.parent_clock = None;
        info.state_machine_timers.clear();
        info.task_generation_shard_clock_timestamp = 0;
        info.persistence_metadata = Default::default();
        if let Some(stats) = &mut info.execution_stats {
            stats.storage_usage = None;
        }
        sanitize_children(&mut info.sub_state_machines_by_type);
    }
    for child in state.child_execution_infos.values_mut() {
        child.clock = None;
    }
}

pub(super) async fn convert(
    shard: &dyn ShardContext,
    info: ReplicationTaskInfo,
    visibility: Time,
) -> Result<Option<ReplicationTask>> {
    let kind = info.task_type();
    if !matches!(
        kind,
        TaskType::ReplicationSyncActivity
            | TaskType::ReplicationSyncWorkflowState
            | TaskType::ReplicationSyncHsm
    ) {
        return Err(Error::internal("unknown replication task type"));
    }
    let request = WorkflowKeyRequest {
        shard_id: shard.shard_id(),
        namespace_id: info.namespace_id.clone(),
        workflow_id: info.workflow_id.clone(),
        run_id: info.run_id.clone(),
        archetype_id: workflow_archetype_id(),
    };
    let mut state = match shard.get_workflow_execution(request).await {
        Ok(record) => record.state,
        Err(err) if is_not_found(&err) => return Ok(None),
        Err(err) => return Err(err),
    };
    let execution = &state.execution_info;
    let current = || {
        let versions = execution
            .version_histories
            .as_ref()
            .ok_or_else(|| Error::internal("replication missing version histories"))?;
        Ok::<_, Error>(version_history::current(versions)?.clone())
    };
    let mut task = ReplicationTask {
        source_task_id: info.task_id,
        visibility_time: Some(to_proto_timestamp(visibility)),
        ..Default::default()
    };
    let attributes = match kind {
        TaskType::ReplicationSyncActivity => {
            if !matches!(
                state.execution_state.state(),
                WorkflowExecutionState::Created | WorkflowExecutionState::Running
            ) {
                return Ok(None);
            }
            let Some(activity) = state.activity_infos.remove(&info.scheduled_event_id) else {
                return Ok(None);
            };
            if activity.version != info.version {
                return Ok(None);
            }
            let activity = activity.into_message();
            let (build, redirects) = match activity.build_id_info {
                Some(BuildIdInfo::UseWorkflowBuildIdInfo(build)) => {
                    (build.last_used_build_id, build.last_redirect_counter)
                }
                Some(BuildIdInfo::LastIndependentlyAssignedBuildId(build)) => (build, 0),
                None => (String::new(), 0),
            };
            task.task_type = ReplicationTaskType::SyncActivityTask as i32;
            Attributes::SyncActivityTaskAttributes(SyncActivityTaskAttributes {
                namespace_id: info.namespace_id,
                workflow_id: info.workflow_id,
                run_id: info.run_id,
                version: activity.version,
                scheduled_event_id: activity.scheduled_event_id,
                scheduled_time: activity.scheduled_time,
                started_event_id: activity.started_event_id,
                start_version: activity.start_version,
                started_time: activity
                    .started_time
                    .filter(|_| activity.started_event_id != 0),
                last_heartbeat_time: activity.last_heartbeat_update_time,
                details: activity.last_heartbeat_details,
                attempt: activity.attempt,
                last_failure: activity.retry_last_failure,
                last_worker_identity: activity.retry_last_worker_identity,
                last_started_build_id: build,
                last_started_redirect_counter: redirects,
                base_execution_info: execution.base_execution_info.clone(),
                version_history: Some(current()?),
                first_scheduled_time: activity.first_scheduled_time,
                last_attempt_complete_time: activity.last_attempt_complete_time,
                stamp: activity.stamp,
                paused: activity.paused,
                retry_initial_interval: Some(activity.retry_initial_interval.unwrap_or_default()),
                retry_maximum_interval: activity.retry_maximum_interval,
                retry_maximum_attempts: activity.retry_maximum_attempts,
                retry_backoff_coefficient: activity.retry_backoff_coefficient,
            })
        }
        TaskType::ReplicationSyncHsm => {
            if !state.buffered_events.is_empty() {
                return Ok(None);
            }
            let mut root = pb::StateMachineNode {
                transition_count: 1,
                initial_versioned_transition: Some(Default::default()),
                last_update_versioned_transition: Some(Default::default()),
                children: execution.sub_state_machines_by_type.clone(),
                ..Default::default()
            };
            sanitize_children(&mut root.children);
            task.task_type = ReplicationTaskType::SyncHsmTask as i32;
            Attributes::SyncHsmAttributes(SyncHsmAttributes {
                namespace_id: info.namespace_id,
                workflow_id: info.workflow_id,
                run_id: info.run_id,
                version_history: Some(current()?),
                state_machine_node: Some(root),
            })
        }
        TaskType::ReplicationSyncWorkflowState => {
            if state.execution_state.state() != WorkflowExecutionState::Completed {
                return Ok(None);
            }
            let close = Task {
                workflow_key: WorkflowKey::new(info.namespace_id, info.workflow_id, info.run_id),
                visibility_time: crate::time::EPOCH,
                task_id: execution.close_transfer_task_id,
                kind: TaskKind::CloseExecution {
                    version: 0,
                    skip_parent_verification: false,
                    delete_after_close: false,
                    delete_stage: Default::default(),
                },
            };
            let acked = match shard.queue_state(Category::TRANSFER) {
                Some(queue) if close.task_id != 0 => is_task_acked(&close, &queue)?,
                _ => false,
            };
            let mut snapshot = record_to_proto(state);
            sanitize(&mut snapshot);
            task.task_type = ReplicationTaskType::SyncWorkflowStateTask as i32;
            task.priority = info.priority;
            Attributes::SyncWorkflowStateTaskAttributes(SyncWorkflowStateTaskAttributes {
                workflow_state: Some(snapshot),
                is_force_replication: false,
                is_close_transfer_task_acked: acked,
            })
        }
        _ => unreachable!(),
    };
    task.attributes = Some(attributes);
    Ok(Some(task))
}
