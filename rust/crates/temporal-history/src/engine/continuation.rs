//! Close the previous run and create its successor through one fenced shard update.
use super::*;
use crate::time::{
    Duration, from_proto_duration, sub, time_value, to_proto_duration, to_proto_timestamp,
};
use crate::workflow::event_loader::EventLoader;
use crate::workflow::mutable_state::ContinueAsNew;
use temporal_proto::temporal::api::command::v1::ContinueAsNewWorkflowExecutionCommandAttributes;
use temporal_proto::temporal::api::common::v1::{Memo, SearchAttributes, WorkflowType};
use temporal_proto::temporal::api::enums::v1::TaskQueueKind;
use temporal_proto::temporal::api::taskqueue::v1::TaskQueue;
use temporal_proto::temporal::api::workflow::v1::{
    WorkflowExecutionConfig, WorkflowExecutionExtendedInfo, WorkflowExecutionInfo,
};
use uuid::Uuid;

fn loader(shard: &dyn ShardContext) -> EventLoader {
    EventLoader {
        cache: shard.event_cache().clone(),
        shard_id: shard.shard_id(),
        shard_uuid: shard.owner().to_owned(),
    }
}

pub(super) async fn prepare(
    shard: &dyn ShardContext,
    state: &mut MutableState,
    completed: i64,
    mut command: ContinueAsNewWorkflowExecutionCommandAttributes,
) -> Result<Write> {
    let info = state.execution_info();
    if command
        .task_queue
        .as_ref()
        .is_none_or(|q| q.name.is_empty())
    {
        command.task_queue = Some(TaskQueue {
            name: info.task_queue.clone(),
            kind: TaskQueueKind::Normal as i32,
            ..Default::default()
        });
    }
    if command
        .workflow_type
        .as_ref()
        .is_none_or(|t| t.name.is_empty())
    {
        command.workflow_type = Some(WorkflowType {
            name: info.workflow_type_name.clone(),
        });
    }
    if from_proto_duration(command.workflow_run_timeout.as_ref()) == Duration::ZERO {
        command.workflow_run_timeout = info.workflow_run_timeout;
    }
    if state
        .version_to_check_for_continue_as_new(&command)
        .is_some()
    {
        return Err(Error::NotPorted(
            "versioned continuation across task queues",
        ));
    }
    let parent_namespace = if state.has_parent() {
        shard
            .services()
            .namespaces
            .by_id(&info.parent_namespace_id)
            .await?
            .name()
            .to_owned()
    } else {
        String::new()
    };
    let start_event = loader(shard).start_event(state).await?;
    let (_, next) = state.add_continued_as_new(ContinueAsNew {
        workflow_task_completed_event_id: completed,
        command,
        new_run_id: Uuid::new_v4().to_string(),
        request_id: Uuid::new_v4().to_string(),
        parent_namespace,
        start_event: (*start_event).clone(),
        is_task_queue_in_version: None,
    })?;
    Ok(Write::ContinueAsNew(Box::new(next)))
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
        let response = api::DescribeWorkflowExecutionResponse {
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
                    to_proto_duration(
                        sub(time, time_value(info.execution_time.as_ref())).max(Duration::ZERO),
                    )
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
                priority: info.priority.clone(),
                ..Default::default()
            }),
            workflow_extended_info: Some(WorkflowExecutionExtendedInfo {
                execution_expiration_time: info.workflow_execution_expiration_time,
                run_expiration_time: info.workflow_run_expiration_time,
                original_start_time: start.event_time,
                cancel_requested: info.cancel_requested,
                ..Default::default()
            }),
            ..Default::default()
        };
        lease.release()?;
        Ok(response)
    }
}
