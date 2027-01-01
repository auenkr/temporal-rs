//! Finds the event that a batch resets a workflow to.

use chrono::Utc;
use temporal_common::{error::ServiceError, timestamp::from_proto_timestamp};
use temporal_proto::temporal::api::{
    batch::v1::BatchOperationReset,
    common::v1::{ResetOptions, WorkflowExecution, reset_options},
    enums::v1::{EventType, ResetType},
    history::v1::HistoryEvent,
    workflowservice::v1::{
        DescribeWorkflowExecutionRequest, GetWorkflowExecutionHistoryRequest,
        GetWorkflowExecutionHistoryReverseRequest, ResetWorkflowExecutionRequest,
    },
};

use super::{
    operations::{Caller, Failed, Retry},
    targets::Target,
};

/// The first completed workflow task among the events. `scheduled` becomes the event after the
/// scheduled task that is the earliest one, for a workflow without a completed task.
fn completed_task(events: &[HistoryEvent], reverse: bool, scheduled: &mut i64) -> Option<i64> {
    for event in events {
        match event.event_type() {
            EventType::WorkflowTaskCompleted => return Some(event.event_id),
            EventType::WorkflowTaskScheduled if reverse || *scheduled == 0 => {
                *scheduled = event.event_id + 1;
            }
            _ => {}
        }
    }
    None
}

impl Caller<'_> {
    /// `getFirstWorkflowTaskEventID`, or in reverse `getLastWorkflowTaskEventID`.
    async fn workflow_task(
        &self,
        execution: &WorkflowExecution,
        reverse: bool,
    ) -> Result<i64, Failed> {
        let (namespace, execution) = (self.namespace.to_owned(), Some(execution.clone()));
        let mut next_page_token = Default::default();
        let mut scheduled = 0;
        loop {
            let (history, next) = if reverse {
                let request = GetWorkflowExecutionHistoryReverseRequest {
                    namespace: namespace.clone(),
                    execution: execution.clone(),
                    maximum_page_size: 1000,
                    next_page_token,
                };
                let response = self
                    .frontend
                    .get_workflow_execution_history_reverse(self.request(request))
                    .await;
                let page = response.map_err(|error| {
                    tracing::error!(%error, "failed to run GetWorkflowExecutionHistoryReverse");
                    ServiceError::unknown("failed to get workflow execution history")
                })?;
                let page = page.into_inner();
                (page.history, page.next_page_token)
            } else {
                let request = GetWorkflowExecutionHistoryRequest {
                    namespace: namespace.clone(),
                    execution: execution.clone(),
                    maximum_page_size: 1000,
                    next_page_token,
                    ..Default::default()
                };
                let response = self
                    .frontend
                    .get_workflow_execution_history(self.request(request))
                    .await;
                let page = response.map_err(|error| {
                    tracing::error!(%error, "failed to run GetWorkflowExecutionHistory");
                    ServiceError::unknown("GetWorkflowExecutionHistory failed")
                })?;
                let page = page.into_inner();
                (page.history, page.next_page_token)
            };
            let events = history.unwrap_or_default().events;
            if let Some(event_id) = completed_task(&events, reverse, &mut scheduled) {
                return Ok(event_id);
            }
            if next.is_empty() {
                break;
            }
            next_page_token = next;
        }
        if scheduled == 0 {
            let message = "unable to find any scheduled or completed task";
            return Err(Failed {
                error: ServiceError::unknown(message),
                retry: Retry::Never,
            });
        }
        Ok(scheduled)
    }

    /// `getResetPoint`: the first workflow task that a build completed. That can be in a run before
    /// this one, which then is the one to reset.
    async fn reset_point(
        &self,
        execution: &mut WorkflowExecution,
        build_id: &str,
        current_run_only: bool,
    ) -> Result<i64, Failed> {
        let describe = DescribeWorkflowExecutionRequest {
            namespace: self.namespace.to_owned(),
            execution: Some(execution.clone()),
        };
        let response = self
            .frontend
            .describe_workflow_execution(self.request(describe))
            .await?;
        let info = response.into_inner().workflow_execution_info;
        let points = info.and_then(|info| info.auto_reset_points);
        let mut points = points.unwrap_or_default().points.into_iter();
        let Some(point) = points.find(|point| point.build_id == build_id) else {
            let message = format!("Can't find reset point for {build_id}");
            return Err(ServiceError::unknown(message).into());
        };
        let is_expired = (point.expire_time.as_ref())
            .is_some_and(|time| from_proto_timestamp(Some(time)) < Utc::now());
        let problem = if !point.resettable {
            "is not resettable"
        } else if is_expired {
            "is expired"
        } else if current_run_only && execution.run_id != point.run_id {
            "points to previous run and CurrentRunOnly is set"
        } else {
            execution.run_id = point.run_id;
            return Ok(point.first_workflow_task_completed_id);
        };
        let message = format!("Reset point for {build_id} {problem}");
        Err(ServiceError::unknown(message).into())
    }

    async fn event_by_options(
        &self,
        execution: &mut WorkflowExecution,
        options: &ResetOptions,
    ) -> Result<i64, Failed> {
        use reset_options::Target;
        match &options.target {
            Some(Target::FirstWorkflowTask(_)) => self.workflow_task(execution, false).await,
            Some(Target::LastWorkflowTask(_)) => self.workflow_task(execution, true).await,
            Some(Target::WorkflowTaskId(event_id)) => Ok(*event_id),
            Some(Target::BuildId(build_id)) => {
                self.reset_point(execution, build_id, options.current_run_only)
                    .await
            }
            None => {
                let message = "provided reset target (<nil>) is not supported.";
                Err(ServiceError::invalid_argument(message).into())
            }
        }
    }

    #[allow(deprecated)] // The fields besides the options are those of old clients.
    pub(super) async fn reset(
        &self,
        operation: &BatchOperationReset,
        target: &mut Target,
    ) -> Result<(), Failed> {
        let execution = &mut target.execution;
        let (event_id, reapply_type, exclude_types) = if let Some(options) = &operation.options {
            (
                self.event_by_options(execution, options).await?,
                options.reset_reapply_type,
                options.reset_reapply_exclude_types.clone(),
            )
        } else {
            let event_id = match operation.reset_type() {
                ResetType::FirstWorkflowTask => self.workflow_task(execution, false).await?,
                ResetType::LastWorkflowTask => self.workflow_task(execution, true).await?,
                other => {
                    let message = format!("provided reset type ({other:?}) is not supported.");
                    return Err(ServiceError::invalid_argument(message).into());
                }
            };
            (event_id, operation.reset_reapply_type, Vec::new())
        };
        let request = ResetWorkflowExecutionRequest {
            namespace: self.namespace.to_owned(),
            workflow_execution: Some(target.execution.clone()),
            reason: self.batch.reason.clone(),
            workflow_task_finish_event_id: event_id,
            request_id: self.id("reset", target),
            reset_reapply_type: reapply_type,
            reset_reapply_exclude_types: exclude_types,
            post_reset_operations: operation.post_reset_operations.clone(),
            identity: operation.identity.clone(),
        };
        let request = self.request(request);
        self.frontend.reset_workflow_execution(request).await?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_completed_task_is_preferred_over_the_earliest_scheduled_one() {
        let event = |event_id, event_type: EventType| HistoryEvent {
            event_id,
            event_type: event_type.into(),
            ..Default::default()
        };
        for reverse in [false, true] {
            let mut page = [2, 7].map(|id| event(id, EventType::WorkflowTaskScheduled));
            if reverse {
                page.reverse();
            }
            let mut scheduled = 0;
            assert_eq!(completed_task(&page, reverse, &mut scheduled), None);
            assert_eq!(scheduled, 3);
            let page = [9, 12].map(|id| event(id, EventType::WorkflowTaskCompleted));
            assert_eq!(completed_task(&page, reverse, &mut scheduled), Some(9));
        }
    }
}
