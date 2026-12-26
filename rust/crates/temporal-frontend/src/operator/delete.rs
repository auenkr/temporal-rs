//! The system Worker owns validation, the durable rename and resource reclamation.
use super::*;
use temporal_common::{
    payload,
    primitives::{DEFAULT_WORKER_TASK_QUEUE, SYSTEM_LOCAL_NAMESPACE},
    timestamp,
};
use temporal_dynamicconfig::keys;
use temporal_proto::temporal::api::{
    common::v1::{WorkflowExecution, WorkflowType},
    enums::v1::{HistoryEventFilterType, WorkflowIdConflictPolicy},
    failure::v1::{Failure, failure::FailureInfo},
    history::v1::history_event::Attributes,
    taskqueue::v1::TaskQueue,
    workflowservice::v1::{GetWorkflowExecutionHistoryRequest, StartWorkflowExecutionRequest},
};

const WORKFLOW: &str = "temporal-sys-delete-namespace-workflow";

fn workflow_error(execution: WorkflowExecution, failure: Option<&Failure>) -> ServiceError {
    let mut current = failure;
    while let Some(cause) = current {
        if let Some(FailureInfo::ApplicationFailureInfo(info)) = &cause.failure_info {
            match info.r#type.as_str() {
                "InvalidArgument" => return ServiceError::invalid_argument(cause.message.clone()),
                "FailedPrecondition" => {
                    return ServiceError::failed_precondition(cause.message.clone());
                }
                _ => break,
            }
        }
        current = cause.cause.as_deref();
    }
    ServiceError::system_workflow(
        execution,
        failure.map_or("workflow execution failed", |f| f.message.as_str()),
    )
}

impl Operator {
    pub(super) async fn run_delete(
        &self,
        context: &Context,
        request: DeleteNamespaceRequest,
    ) -> Result<DeleteNamespaceResponse, Status> {
        let config = &self.dynamic_config;
        let delay = match request.namespace_delete_delay.as_ref() {
            Some(value) => timestamp::from_proto_duration(Some(value)),
            None => keys::DELETE_NAMESPACE_NAMESPACE_DELETE_DELAY
                .get(config)
                .get(),
        };
        let input = payload::encode(&serde_json::json!({
            "NamespaceID":request.namespace_id,
            "Namespace":request.namespace,
            "NamespaceDeleteDelay":delay.as_nanos(),
            "DeleteExecutionsConfig":{
                "DeleteActivityRPS":keys::DELETE_NAMESPACE_DELETE_ACTIVITY_RPS.get(config).get(),
                "PageSize":keys::DELETE_NAMESPACE_PAGE_SIZE.get(config).get(),
                "PagesPerExecution":keys::DELETE_NAMESPACE_PAGES_PER_EXECUTION.get(config).get(),
                "ConcurrentDeleteExecutionsActivities":keys::DELETE_NAMESPACE_CONCURRENT_DELETE_EXECUTIONS_ACTIVITIES.get(config).get(),
            }
        })).map_err(|e| Status::internal(e.to_string()))?;
        let workflow_id = format!("{WORKFLOW}/{}", request.namespace);
        let started = self
            .frontend
            .start_workflow_execution(context.call(StartWorkflowExecutionRequest {
                namespace: SYSTEM_LOCAL_NAMESPACE.into(),
                workflow_id: workflow_id.clone(),
                workflow_type: Some(WorkflowType {
                    name: WORKFLOW.into(),
                }),
                task_queue: Some(TaskQueue {
                    name: DEFAULT_WORKER_TASK_QUEUE.into(),
                    ..Default::default()
                }),
                input: Some(payload::payloads([input])),
                workflow_id_conflict_policy: WorkflowIdConflictPolicy::UseExisting.into(),
                request_id: uuid::Uuid::new_v4().to_string(),
                identity: "temporal-system".into(),
                ..Default::default()
            }))
            .await
            .map_err(|e| {
                ServiceError::unavailable(format!(
                    "Unable to start {WORKFLOW} workflow: {}.",
                    e.message()
                ))
            })?
            .into_inner();
        let execution = WorkflowExecution {
            workflow_id,
            run_id: started.run_id,
        };
        let mut poll = GetWorkflowExecutionHistoryRequest {
            namespace: SYSTEM_LOCAL_NAMESPACE.into(),
            execution: Some(execution.clone()),
            wait_new_event: true,
            history_event_filter_type: HistoryEventFilterType::CloseEvent.into(),
            ..Default::default()
        };
        loop {
            let page = self
                .frontend
                .get_workflow_execution_history(context.call(poll.clone()))
                .await?
                .into_inner();
            poll.next_page_token = page.next_page_token;
            let Some(event) = page.history.and_then(|mut history| history.events.pop()) else {
                continue;
            };
            match event.attributes {
                Some(Attributes::WorkflowExecutionCompletedEventAttributes(done)) => {
                    let result = done
                        .result
                        .and_then(|mut p| p.payloads.pop())
                        .ok_or_else(|| Status::internal("missing delete result"))?;
                    let value: serde_json::Value =
                        payload::decode(&result).map_err(|e| Status::internal(e.to_string()))?;
                    let deleted = value["DeletedNamespace"]
                        .as_str()
                        .filter(|s| !s.is_empty())
                        .ok_or_else(|| Status::internal("missing deleted namespace"))?;
                    return Ok(DeleteNamespaceResponse {
                        deleted_namespace: deleted.into(),
                    });
                }
                Some(Attributes::WorkflowExecutionFailedEventAttributes(failed)) => {
                    return Err(workflow_error(execution, failed.failure.as_ref()).into());
                }
                _ => {
                    return Err(ServiceError::system_workflow(
                        execution,
                        "delete workflow closed unexpectedly",
                    )
                    .into());
                }
            }
        }
    }
}
