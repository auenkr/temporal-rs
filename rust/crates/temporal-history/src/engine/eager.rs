//! Resolve eager activity requests after the last command, before persisting the workflow task.
use super::*;
use crate::workflow::mutable_state::ActivityStart;
pub(super) use matching::matching_service_server::MatchingService;
use prost::Message;
use std::collections::BTreeMap;
use temporal_proto::temporal::api::command::v1::ScheduleActivityTaskCommandAttributes as Schedule;
use temporal_proto::temporal::api::common::v1::{RetryPolicy, WorkerVersionStamp, WorkflowType};
use temporal_proto::temporal::api::enums::v1::{TaskQueueType, VersioningBehavior};
use temporal_proto::temporal::api::workflowservice::v1::{
    PollActivityTaskQueueResponse, RespondWorkflowTaskCompletedRequest,
};
use temporal_proto::temporal::server::api::matchingservice::v1 as matching;
use temporal_proto::temporal::server::api::taskqueue::v1::TaskQueuePartition;
use temporal_proto::temporal::server::api::token::v1::Task;
use temporal_worker_versioning::{capabilities, version};

pub(super) fn eligible(state: &MutableState, command: &Schedule) -> bool {
    let info = state.execution_info();
    let legacy = info
        .most_recent_worker_version_stamp
        .as_ref()
        .is_some_and(|s| s.use_versioning)
        && state.effective_versioning_behavior() == VersioningBehavior::Unspecified;
    command.request_eager_execution
        && !state.is_paused()
        && (command.use_workflow_build_id || (!legacy && info.assigned_build_id.is_empty()))
}

pub(super) async fn dispatch(
    state: &mut MutableState,
    shard: &dyn ShardContext,
    request: &RespondWorkflowTaskCompletedRequest,
    mut candidates: Vec<(i64, Schedule)>,
    check: bool,
    client: Option<&dyn MatchingService>,
) -> Result<Vec<PollActivityTaskQueueResponse>> {
    // A later command may have canceled an activity in this same transaction.
    candidates.retain(|(id, _)| state.pending().activity(*id).is_some());
    let key = state.workflow_key();
    let deployment = version::deployment_or_version(
        None,
        capabilities::deployment_version(request.deployment_options.as_ref()).as_ref(),
    );
    let mut granted = vec![!check; candidates.len()];
    if check && let Some(client) = client {
        let mut queues = BTreeMap::<String, Vec<usize>>::new();
        for (index, (_, attr)) in candidates.iter().enumerate() {
            let queue = attr
                .task_queue
                .as_ref()
                .map(|q| q.name.clone())
                .unwrap_or_default();
            queues.entry(queue).or_default().push(index);
        }
        for (task_queue, indexes) in queues {
            let grant = matching::GrantEagerDispatchRequest {
                namespace_id: key.namespace_id.clone(),
                task_queue_partition: Some(TaskQueuePartition {
                    task_queue,
                    task_queue_type: TaskQueueType::Activity as i32,
                    partition_id: None,
                }),
                items: indexes
                    .iter()
                    .map(|&i| matching::grant_eager_dispatch_request::Item {
                        count: 1,
                        priority: candidates[i].1.priority.clone(),
                        version: deployment.as_ref().map(version::from_deployment),
                    })
                    .collect(),
            };
            // On error or a malformed batch, leave the whole queue on normal dispatch.
            if let Ok(response) = client
                .grant_eager_dispatch(tonic::Request::new(grant))
                .await
            {
                let items = response.into_inner().items;
                if items.len() == indexes.len() {
                    for (index, item) in indexes.into_iter().zip(items) {
                        granted[index] = item.granted_count == 1;
                    }
                }
            }
        }
    }
    let mut tasks = Vec::new();
    for ((id, attr), granted) in candidates.into_iter().zip(granted) {
        if !granted {
            state.generate_activity_tasks(id)?;
            continue;
        }
        let build_id = state.execution_info().assigned_build_id.clone();
        let clock = shard.new_vector_clock()?;
        state.add_activity_task_started(ActivityStart {
            scheduled_event_id: id,
            request_id: uuid::Uuid::new_v4().to_string(),
            identity: request.identity.clone(),
            version_stamp: Some(WorkerVersionStamp {
                use_versioning: !build_id.is_empty(),
                build_id,
            }),
            deployment: deployment.clone(),
            worker_control_task_queue: request.worker_control_task_queue.clone(),
            started_clock: Some(clock),
            ..Default::default()
        })?;
        let ai = state.pending().activity(id).expect("started activity");
        let token = Task {
            namespace_id: key.namespace_id.clone(),
            workflow_id: key.workflow_id.clone(),
            run_id: key.run_id.clone(),
            scheduled_event_id: id,
            activity_id: attr.activity_id.clone(),
            activity_type: attr
                .activity_type
                .as_ref()
                .map(|t| t.name.clone())
                .unwrap_or_default(),
            attempt: ai.attempt,
            clock: Some(clock),
            version: ai.version,
            start_version: ai.start_version,
            ..Default::default()
        };
        tasks.push(PollActivityTaskQueueResponse {
            task_token: token.encode_to_vec().into(),
            workflow_execution: Some(WorkflowExecution {
                workflow_id: key.workflow_id.clone(),
                run_id: key.run_id.clone(),
            }),
            workflow_type: Some(WorkflowType {
                name: state.execution_info().workflow_type_name.clone(),
            }),
            workflow_namespace: state.namespace().name().to_owned(),
            activity_id: attr.activity_id,
            activity_type: attr.activity_type,
            input: attr.input,
            header: attr.header,
            scheduled_time: ai.scheduled_time,
            current_attempt_scheduled_time: ai.scheduled_time,
            started_time: ai.started_time,
            attempt: ai.attempt,
            schedule_to_close_timeout: attr.schedule_to_close_timeout,
            start_to_close_timeout: attr.start_to_close_timeout,
            heartbeat_timeout: attr.heartbeat_timeout,
            heartbeat_details: ai.last_heartbeat_details.clone(),
            priority: ai.priority.clone(),
            retry_policy: Some(RetryPolicy {
                initial_interval: ai.retry_initial_interval,
                backoff_coefficient: ai.retry_backoff_coefficient,
                maximum_interval: ai.retry_maximum_interval,
                maximum_attempts: ai.retry_maximum_attempts,
                non_retryable_error_types: ai.retry_non_retryable_error_types.clone(),
            }),
            ..Default::default()
        });
    }
    Ok(tasks)
}
