//! Workflow reset target selection, including build IDs from prior runs.

use std::time::SystemTime;

use super::{WorkflowExecution, api};
use temporalio_common::protos::temporal::api::{
    batch::v1::BatchOperationReset,
    common::v1::reset_options::Target,
    enums::v1::{EventType, ResetType},
    history::v1::HistoryEvent,
};
use tonic::{IntoRequest, Status};

fn event_id(events: &[HistoryEvent], reverse: bool, fallback: &mut Option<i64>) -> Option<i64> {
    for event in events {
        match event.event_type() {
            EventType::WorkflowTaskCompleted => return Some(event.event_id),
            EventType::WorkflowTaskScheduled if reverse || fallback.is_none() => {
                *fallback = Some(event.event_id + 1)
            }
            _ => {}
        }
    }
    None
}

async fn history(
    client: &temporalio_client::Connection,
    namespace: &str,
    execution: &WorkflowExecution,
    reverse: bool,
) -> Result<i64, Status> {
    let mut token = Default::default();
    let mut fallback = None;
    loop {
        let (history, next) = if reverse {
            let page = client
                .workflow_service()
                .get_workflow_execution_history_reverse(
                    api::GetWorkflowExecutionHistoryReverseRequest {
                        namespace: namespace.into(),
                        execution: Some(execution.clone()),
                        maximum_page_size: 1000,
                        next_page_token: token,
                        ..Default::default()
                    }
                    .into_request(),
                )
                .await
                .map_err(|_| Status::unknown("failed to get workflow execution history"))?
                .into_inner();
            (page.history, page.next_page_token)
        } else {
            let page = client
                .workflow_service()
                .get_workflow_execution_history(
                    api::GetWorkflowExecutionHistoryRequest {
                        namespace: namespace.into(),
                        execution: Some(execution.clone()),
                        maximum_page_size: 1000,
                        next_page_token: token,
                        ..Default::default()
                    }
                    .into_request(),
                )
                .await
                .map_err(|_| Status::unknown("GetWorkflowExecutionHistory failed"))?
                .into_inner();
            (page.history, page.next_page_token)
        };
        if let Some(id) = event_id(&history.unwrap_or_default().events, reverse, &mut fallback) {
            return Ok(id);
        }
        if next.is_empty() {
            return fallback.ok_or_else(|| {
                Status::invalid_argument("unable to find any scheduled or completed task")
            });
        }
        token = next;
    }
}

#[allow(deprecated)]
pub(super) async fn run(
    client: &temporalio_client::Connection,
    request: &api::StartBatchOperationRequest,
    execution: &WorkflowExecution,
    op: &BatchOperationReset,
) -> Result<(), Status> {
    let mut execution = execution.clone();
    let ns = &request.namespace;
    let (event, reapply, exclude) = if let Some(options) = op.options.as_ref() {
        let event = match options.target.as_ref() {
            Some(Target::FirstWorkflowTask(_)) => history(client, ns, &execution, false).await?,
            Some(Target::LastWorkflowTask(_)) => history(client, ns, &execution, true).await?,
            Some(Target::WorkflowTaskId(id)) => *id,
            Some(Target::BuildId(build)) => {
                let info = client
                    .workflow_service()
                    .describe_workflow_execution(
                        api::DescribeWorkflowExecutionRequest {
                            namespace: ns.clone(),
                            execution: Some(execution.clone()),
                        }
                        .into_request(),
                    )
                    .await?
                    .into_inner()
                    .workflow_execution_info;
                let point = info
                    .and_then(|i| i.auto_reset_points)
                    .and_then(|points| points.points.into_iter().find(|p| p.build_id == *build))
                    .ok_or_else(|| {
                        Status::unknown(format!("Can't find reset point for {build}"))
                    })?;
                if !point.resettable {
                    return Err(Status::unknown(format!(
                        "Reset point for {build} is not resettable"
                    )));
                }
                if point
                    .expire_time
                    .and_then(|t| SystemTime::try_from(t).ok())
                    .is_some_and(|t| t < SystemTime::now())
                {
                    return Err(Status::unknown(format!(
                        "Reset point for {build} is expired"
                    )));
                }
                if options.current_run_only && point.run_id != execution.run_id {
                    return Err(Status::unknown(format!(
                        "Reset point for {build} points to previous run and CurrentRunOnly is set"
                    )));
                }
                execution.run_id = point.run_id;
                point.first_workflow_task_completed_id
            }
            None => return Err(Status::invalid_argument("missing reset target")),
        };
        (
            event,
            options.reset_reapply_type,
            options.reset_reapply_exclude_types.clone(),
        )
    } else {
        let reverse = match op.reset_type() {
            ResetType::FirstWorkflowTask => false,
            ResetType::LastWorkflowTask => true,
            _ => return Err(Status::invalid_argument("unsupported reset type")),
        };
        (
            history(client, ns, &execution, reverse).await?,
            op.reset_reapply_type,
            Vec::new(),
        )
    };
    let key = format!(
        "{}:reset:{}:{}",
        request.job_id, execution.workflow_id, execution.run_id
    );
    client
        .workflow_service()
        .reset_workflow_execution(
            api::ResetWorkflowExecutionRequest {
                namespace: ns.clone(),
                workflow_execution: Some(execution),
                reason: request.reason.clone(),
                workflow_task_finish_event_id: event,
                request_id: uuid::Uuid::new_v5(&uuid::Uuid::nil(), key.as_bytes()).to_string(),
                reset_reapply_type: reapply,
                reset_reapply_exclude_types: exclude,
                post_reset_operations: op.post_reset_operations.clone(),
                identity: op.identity.clone(),
                ..Default::default()
            }
            .into_request(),
        )
        .await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn completed_task_overrides_earliest_schedule_across_pages() {
        let scheduled = |event_id| HistoryEvent {
            event_id,
            event_type: EventType::WorkflowTaskScheduled as i32,
            ..Default::default()
        };
        let completed = |event_id| HistoryEvent {
            event_id,
            event_type: EventType::WorkflowTaskCompleted as i32,
            ..Default::default()
        };
        for reverse in [false, true] {
            let mut page = [scheduled(2), scheduled(7)];
            if reverse {
                page.reverse()
            }
            let mut fallback = None;
            assert_eq!(event_id(&page, reverse, &mut fallback), None);
            assert_eq!(fallback, Some(3));
            assert_eq!(
                event_id(&[completed(9), completed(12)], reverse, &mut fallback),
                Some(9)
            );
        }
    }
}
