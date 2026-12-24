//! Results of workflow, query and Nexus tasks.

use prost::{Message, bytes::Bytes};
use serde::de::IgnoredAny;
use temporal_common::{
    error::ServiceError, go::semver::Version, headers,
    metrics::defs::SERVICE_ERR_NON_DETERMINISTIC_COUNTER,
};
use temporal_proto::temporal::{
    api::{
        command::v1::command::Attributes,
        common::v1::WorkflowExecution,
        enums::v1::{QueryResultType, TaskQueueKind, WorkflowTaskFailedCause},
        failure::v1::failure::FailureInfo,
        nexus::v1::{response, start_operation_response},
        taskqueue::v1::TaskQueue,
        workflowservice::v1::*,
    },
    server::api::{
        historyservice::v1 as history,
        matchingservice::v1 as matching,
        token::v1::{NexusTask, QueryTask, Task},
    },
};
use temporal_validation::size;
use tonic::{Status, metadata::MetadataMap};

use super::{Context, WorkflowHandler, log_tags, validate_execution};
use crate::errors;

/// Whether the client has an SDK that handles eager activities wrongly.
fn is_eager_dispatch_broken(metadata: &MetadataMap) -> bool {
    let version = headers::get(metadata, headers::CLIENT_VERSION);
    match &*headers::get(metadata, headers::CLIENT_NAME) {
        headers::client_name::PYTHON_SDK => {
            matches!(&*version, "0.1a1" | "0.1a2" | "0.1b1" | "0.1b2")
        }
        headers::client_name::TYPESCRIPT_SDK => {
            let fixed = Version::parse("1.4.4");
            // Go ignores versions that it cannot parse as well.
            matches!((Version::parse(&version), fixed), (Ok(version), Ok(fixed)) if version < fixed)
        }
        _ => false,
    }
}

fn disable_eager_dispatch(request: &mut RespondWorkflowTaskCompletedRequest) {
    for command in &mut request.commands {
        if let Some(Attributes::ScheduleActivityTaskCommandAttributes(attributes)) =
            &mut command.attributes
        {
            attributes.request_eager_execution = false;
        }
    }
}

/// Go also skips the check if there are no details.
fn validate_details(details: &[u8]) -> Result<(), ServiceError> {
    if !details.is_empty() && serde_json::from_slice::<IgnoredAny>(details).is_err() {
        let message = "failure details must be JSON serializable";
        return Err(ServiceError::invalid_argument(message));
    }
    Ok(())
}

fn nexus_task(token: &Bytes) -> Result<NexusTask, ServiceError> {
    let mut task = NexusTask::decode(token.clone()).map_err(|_| errors::deserializing_token())?;
    if task.task_queue.is_empty() || task.task_id.is_empty() {
        return Err(errors::invalid_task_token());
    }
    if task.task_queue_kind() == TaskQueueKind::Unspecified {
        task.set_task_queue_kind(TaskQueueKind::Normal);
    }
    Ok(task)
}

impl WorkflowHandler {
    pub(super) async fn respond_workflow_task_completed(
        &self,
        context: Context,
        mut request: RespondWorkflowTaskCompletedRequest,
    ) -> Result<RespondWorkflowTaskCompletedResponse, Status> {
        self.validate_identity(&request.identity)?;
        let sticky = request.sticky_attributes.as_ref();
        #[allow(deprecated)]
        let stamp = request.worker_version_stamp.as_ref();
        self.validate_versioning(
            &request.namespace,
            stamp.into(),
            request.deployment_options.as_ref(),
            sticky.and_then(|sticky| sticky.worker_task_queue.as_ref()),
        )?;
        if is_eager_dispatch_broken(&context.metadata) {
            disable_eager_dispatch(&mut request);
        }
        let request = history::RespondWorkflowTaskCompletedRequest {
            namespace_id: self.namespace_id(&request.namespace).await?,
            complete_request: Some(request),
        };
        let response = self
            .history
            .respond_workflow_task_completed(context.call(request))
            .await?
            .into_inner();
        Ok(RespondWorkflowTaskCompletedResponse {
            workflow_task: response.new_workflow_task,
            activity_tasks: response.activity_tasks,
            reset_history_event_id: response.reset_history_event_id,
        })
    }

    pub(super) async fn respond_workflow_task_failed(
        &self,
        context: Context,
        mut request: RespondWorkflowTaskFailedRequest,
    ) -> Result<RespondWorkflowTaskFailedResponse, Status> {
        let task =
            Task::decode(request.task_token.clone()).map_err(|_| errors::deserializing_token())?;
        let namespace = self.registry.by_id(&task.namespace_id).await?;
        self.validate_identity(&request.identity)?;
        let execution = WorkflowExecution {
            workflow_id: task.workflow_id,
            run_id: task.run_id,
        };
        let size = request.failure.as_ref().map_or(0, Message::encoded_len);
        let operation = "RespondWorkflowTaskFailed";
        let names = (namespace.name(), &*task.namespace_id);
        if self
            .check_blob_size(&context, operation, names, &execution, size)
            .is_err()
        {
            let shorter = self.shorten_failure(namespace.name(), request.failure.as_ref());
            request.failure = Some(shorter);
        }
        if request.cause() == WorkflowTaskFailedCause::NonDeterministicError {
            tracing::info!(
                { log_tags::WORKFLOW_NAMESPACE_ID } = task.namespace_id,
                { log_tags::WORKFLOW_ID } = execution.workflow_id,
                { log_tags::WORKFLOW_RUN_ID } = execution.run_id,
                "Non-Deterministic Error"
            );
            if let Some(info) = context.info() {
                SERVICE_ERR_NON_DETERMINISTIC_COUNTER
                    .with(&info.metrics)
                    .record(1);
            }
        }
        let request = history::RespondWorkflowTaskFailedRequest {
            namespace_id: task.namespace_id,
            failed_request: Some(request),
        };
        self.history
            .respond_workflow_task_failed(context.call(request))
            .await?;
        Ok(RespondWorkflowTaskFailedResponse::default())
    }

    pub(super) async fn respond_query_task_completed(
        &self,
        context: Context,
        mut request: RespondQueryTaskCompletedRequest,
    ) -> Result<RespondQueryTaskCompletedResponse, Status> {
        let task = QueryTask::decode(request.task_token.clone())
            .map_err(|_| errors::deserializing_token())?;
        if task.task_queue.is_empty() || task.task_id.is_empty() {
            return Err(errors::invalid_task_token().into());
        }
        let namespace = self.registry.by_id(&task.namespace_id).await?;
        let size = size::optional_payloads(request.query_result.as_ref());
        let operation = "RespondQueryTaskCompleted";
        let names = (namespace.name(), &*task.namespace_id);
        let execution = WorkflowExecution::default();
        if let Err(error) = self.check_blob_size(&context, operation, names, &execution, size) {
            request = RespondQueryTaskCompletedRequest {
                task_token: request.task_token,
                completed_type: QueryResultType::Failed.into(),
                error_message: error.message().into(),
                ..Default::default()
            };
        }
        let request = matching::RespondQueryTaskCompletedRequest {
            namespace_id: task.namespace_id,
            task_queue: Some(TaskQueue {
                name: task.task_queue,
                kind: TaskQueueKind::Normal.into(),
                ..Default::default()
            }),
            task_id: task.task_id,
            completed_request: Some(request),
        };
        self.matching
            .respond_query_task_completed(context.call(request))
            .await?;
        Ok(RespondQueryTaskCompletedResponse::default())
    }

    pub(super) async fn reset_sticky_task_queue(
        &self,
        context: Context,
        request: ResetStickyTaskQueueRequest,
    ) -> Result<ResetStickyTaskQueueResponse, Status> {
        validate_execution(request.execution.as_ref())?;
        let request = history::ResetStickyTaskQueueRequest {
            namespace_id: self.namespace_id(&request.namespace).await?,
            execution: request.execution,
        };
        self.history
            .reset_sticky_task_queue(context.call(request))
            .await?;
        Ok(ResetStickyTaskQueueResponse::default())
    }

    pub(super) async fn respond_nexus_task_completed(
        &self,
        context: Context,
        request: RespondNexusTaskCompletedRequest,
    ) -> Result<RespondNexusTaskCompletedResponse, Status> {
        let response = request.response.as_ref();
        let started = response.and_then(|response| match &response.variant {
            Some(response::Variant::StartOperation(started)) => started.variant.as_ref(),
            _ => None,
        });
        if let Some(start_operation_response::Variant::AsyncSuccess(success)) = started {
            // Old clients set the ID.
            #[allow(deprecated)]
            let operation_id = &success.operation_id;
            let token = if success.operation_token.is_empty() {
                operation_id
            } else {
                &success.operation_token
            };
            if token.is_empty() {
                // The typo is Go's.
                let message = "missing opration token in response";
                return Err(ServiceError::invalid_argument(message).into());
            }
            let limit = self
                .limits
                .max_operation_token_length
                .value(&request.namespace);
            if i64::try_from(token.len()).unwrap_or(i64::MAX) > limit {
                return Err(ServiceError::invalid_argument(format!(
                    "operation token length exceeds allowed limit ({}/{limit})",
                    token.len()
                ))
                .into());
            }
        }
        // The chain has checked that the namespace of the request is the one in the token.
        let task = nexus_task(&request.task_token)?;
        #[allow(deprecated)]
        if let Some(start_operation_response::Variant::OperationError(error)) = started
            && let Some(failure) = &error.failure
        {
            validate_details(&failure.details)?;
        }
        let kind = task.task_queue_kind;
        let request = matching::RespondNexusTaskCompletedRequest {
            namespace_id: task.namespace_id,
            task_queue: Some(TaskQueue {
                name: task.task_queue,
                kind,
                ..Default::default()
            }),
            task_id: task.task_id,
            request: Some(request),
        };
        self.matching
            .respond_nexus_task_completed(context.call(request))
            .await?;
        Ok(RespondNexusTaskCompletedResponse::default())
    }

    pub(super) async fn respond_nexus_task_failed(
        &self,
        context: Context,
        request: RespondNexusTaskFailedRequest,
    ) -> Result<RespondNexusTaskFailedResponse, Status> {
        let task = nexus_task(&request.task_token)?;
        #[allow(deprecated)]
        let error = request.error.as_ref();
        if error.is_none() && request.failure.is_none() {
            let message = "request must contain error or failure";
            return Err(ServiceError::invalid_argument(message).into());
        }
        if let Some(failure) = error.and_then(|error| error.failure.as_ref()) {
            validate_details(&failure.details)?;
        }
        if let Some(failure) = &request.failure
            && !matches!(
                failure.failure_info,
                Some(FailureInfo::NexusHandlerFailureInfo(_))
            )
        {
            let message =
                "request Failure must contain error or failure with NexusHandlerFailureInfo";
            return Err(ServiceError::invalid_argument(message).into());
        }
        let kind = task.task_queue_kind;
        let request = matching::RespondNexusTaskFailedRequest {
            namespace_id: task.namespace_id,
            task_queue: Some(TaskQueue {
                name: task.task_queue,
                kind,
                ..Default::default()
            }),
            task_id: task.task_id,
            request: Some(request),
        };
        self.matching
            .respond_nexus_task_failed(context.call(request))
            .await?;
        Ok(RespondNexusTaskFailedResponse::default())
    }
}
