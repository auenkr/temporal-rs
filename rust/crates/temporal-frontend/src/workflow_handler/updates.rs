//! Workflow updates, alone and together with a start.

use std::time::Duration;

use chrono::Utc;
use temporal_common::{
    error::{ErrorKind, ServiceError},
    go,
    metrics::{
        Tag,
        defs::{
            EVENT_BLOB_SIZE, HEADER_SIZE, WORKFLOW_EXECUTION_UPDATE_WAIT_STAGE_ACCEPTED,
            WORKFLOW_EXECUTION_UPDATE_WAIT_STAGE_COMPLETED,
        },
    },
    timestamp::from_proto_duration,
};
use temporal_proto::temporal::{
    api::{
        enums::v1::UpdateWorkflowExecutionLifecycleStage as Stage,
        update::v1::Input,
        workflowservice::v1::{
            execute_multi_operation_request::operation::Operation,
            execute_multi_operation_response::{self, response::Response as OperationResponse},
            *,
        },
    },
    server::api::historyservice::v1::{
        self as history, execute_multi_operation_request as history_request,
        execute_multi_operation_response as history_response,
    },
};
use temporal_validation::{defaults, size, start};
use tonic::Status;
use uuid::Uuid;

use super::{Context, WorkflowHandler, start::remove_links_of_callbacks, validate_execution};
use crate::errors;

const OPERATION: &str = "UpdateWorkflowExecution";

/// How long a poll for an update may take, whatever the caller asks for.
pub(super) const LONG_POLL_TIMEOUT: Duration = Duration::from_secs(3 * 60);

const NOT_EXECUTED: &str = "Update-with-Start could not be executed.";

fn to_len(size: usize) -> i64 {
    i64::try_from(size).unwrap_or(i64::MAX)
}

fn record_size_of_arguments(context: &Context, input: Option<&Input>) {
    let Some(info) = context.info() else {
        return;
    };
    let size = input.and_then(|input| input.args.as_ref());
    let size = size.map_or(0, size::payloads);
    EVENT_BLOB_SIZE.with(&info.metrics).record_with(
        to_len(size),
        &[
            Tag::new("commandType", "Unspecified"),
            Tag::new("operation", OPERATION),
        ],
    );
}

fn record_update(context: &Context, request: &UpdateWorkflowExecutionRequest) {
    let input = request.request.as_ref().and_then(|r| r.input.as_ref());
    if let Some(info) = context.info() {
        let header = input.and_then(|input| input.header.as_ref());
        HEADER_SIZE.with(&info.metrics).record_with(
            to_len(header.map_or(0, size::header)),
            &[Tag::new("header_callsite", OPERATION)],
        );
        let stage = request.wait_policy.as_ref().map(|p| p.lifecycle_stage());
        let counter = match stage {
            Some(Stage::Accepted) => Some(&WORKFLOW_EXECUTION_UPDATE_WAIT_STAGE_ACCEPTED),
            Some(Stage::Completed) => Some(&WORKFLOW_EXECUTION_UPDATE_WAIT_STAGE_COMPLETED),
            _ => None,
        };
        if let Some(counter) = counter {
            counter.with(&info.metrics).record_with(1, &[]);
        }
    }
    record_size_of_arguments(context, input);
}

/// Clients know the pair of operations by another name than the services.
fn rename_multi_operation(status: Status) -> Status {
    let error = ServiceError::from(status.clone());
    match error.kind() {
        ErrorKind::MultiOperationExecution(errors) => {
            ServiceError::multi_operation_execution(NOT_EXECUTED, errors.clone()).into()
        }
        _ => status,
    }
}

impl WorkflowHandler {
    /// `prepareUpdateWorkflowRequest`: checks a request and fills in defaults. The namespace is
    /// missing on a request that is part of another one.
    async fn prepare_update(
        &self,
        context: &Context,
        namespace: &str,
        request: &mut UpdateWorkflowExecutionRequest,
    ) -> Result<(), ServiceError> {
        validate_execution(request.workflow_execution.as_ref())?;
        let Some(update) = request.request.as_mut() else {
            return Err(errors::update_meta_not_set());
        };
        let Some(meta) = update.meta.as_mut() else {
            return Err(errors::update_meta_not_set());
        };
        if self.is_too_long(&meta.update_id) {
            return Err(errors::update_id_too_long());
        }
        self.validate_serialization_context(
            update.propagated_nexus_serialization_context.as_ref(),
        )?;
        if meta.update_id.is_empty() {
            meta.update_id = context
                .extensions
                .get::<crate::chain::GeneratedUpdateId>()
                .map_or_else(Uuid::new_v4, |id| id.0)
                .to_string();
        }
        let Some(input) = &update.input else {
            return Err(errors::update_input_not_set());
        };
        if input.name.is_empty() {
            return Err(errors::update_name_not_set());
        }
        if !self.limits.enable_updates.value(&request.namespace) {
            return Err(errors::updates_not_allowed());
        }
        let policy = request.wait_policy.get_or_insert_default();
        defaults::update_lifecycle_stage(&mut policy.lifecycle_stage);
        if policy.lifecycle_stage == Stage::Admitted as i32 {
            return Err(errors::updates_waiting_for_admission_not_allowed());
        }
        if policy.lifecycle_stage == Stage::Accepted as i32
            && !self.limits.enable_async_updates.value(&request.namespace)
        {
            return Err(errors::updates_waiting_for_acceptance_not_allowed());
        }
        if !update.completion_callbacks.is_empty() {
            let kinds = self.limits.callback_kinds.value(namespace);
            self.callbacks
                .validate(namespace, &mut update.completion_callbacks, &kinds)
                .await?;
        }
        remove_links_of_callbacks(&mut update.links, &update.completion_callbacks);
        self.links
            .validate(namespace, &update.links, &update.completion_callbacks)
    }

    pub(super) async fn update_workflow_execution(
        &self,
        context: Context,
        mut request: UpdateWorkflowExecutionRequest,
    ) -> Result<UpdateWorkflowExecutionResponse, Status> {
        let namespace = request.namespace.clone();
        self.prepare_update(&context, &namespace, &mut request)
            .await?;
        let namespace_id = self.namespace_id(&namespace).await?;
        record_update(&context, &request);
        let request = history::UpdateWorkflowExecutionRequest {
            namespace_id,
            request: Some(request),
        };
        let response = self
            .history
            .update_workflow_execution(context.call(request))
            .await?;
        Ok(response.into_inner().response.unwrap_or_default())
    }

    pub(super) async fn poll_workflow_execution_update(
        &self,
        context: Context,
        mut request: PollWorkflowExecutionUpdateRequest,
    ) -> Result<PollWorkflowExecutionUpdateResponse, Status> {
        if request.update_ref.is_none() {
            return Err(errors::update_ref_not_set().into());
        }
        request.wait_policy.get_or_insert_default();
        let namespace_id = self.namespace_id(&request.namespace).await?;
        if !self.limits.enable_updates.value(&request.namespace) {
            return Err(errors::updates_not_allowed().into());
        }
        let request = history::PollWorkflowExecutionUpdateRequest {
            namespace_id,
            request: Some(request),
        };
        let response = self
            .history
            .poll_workflow_execution_update(context.call_within(LONG_POLL_TIMEOUT, request))
            .await?;
        Ok(response.into_inner().response.unwrap_or_default())
    }

    async fn convert_start(
        &self,
        context: &Context,
        (namespace, namespace_id): (&str, &str),
        mut request: StartWorkflowExecutionRequest,
    ) -> Result<history::StartWorkflowExecutionRequest, ServiceError> {
        if !request.namespace.is_empty() && request.namespace != namespace {
            return Err(errors::multi_operation_namespace_mismatch());
        }
        self.prepare_start(context, &mut request).await?;
        if !request.cron_schedule.is_empty() {
            return Err(errors::multi_operation_cron_schedule());
        }
        if request.request_eager_execution {
            return Err(errors::multi_operation_eager_workflow());
        }
        if from_proto_duration(request.workflow_start_delay.as_ref()) > go::Duration::ZERO {
            return Err(errors::multi_operation_start_delay());
        }
        let namespace_id = namespace_id.to_owned();
        Ok(start::history_request(
            namespace_id,
            request,
            None,
            None,
            Utc::now(),
        ))
    }

    async fn convert_update(
        &self,
        context: &Context,
        (namespace, namespace_id): (&str, &str),
        mut request: UpdateWorkflowExecutionRequest,
    ) -> Result<history::UpdateWorkflowExecutionRequest, ServiceError> {
        if !request.namespace.is_empty() && request.namespace != namespace {
            return Err(errors::multi_operation_namespace_mismatch());
        }
        self.prepare_update(context, namespace, &mut request)
            .await?;
        if !request.first_execution_run_id.is_empty() {
            return Err(errors::multi_operation_first_execution_run_id());
        }
        let execution = request.workflow_execution.as_ref();
        if execution.is_some_and(|execution| !execution.run_id.is_empty()) {
            return Err(errors::multi_operation_run_id());
        }
        Ok(history::UpdateWorkflowExecutionRequest {
            namespace_id: namespace_id.to_owned(),
            request: Some(request),
        })
    }

    pub(super) async fn execute_multi_operation(
        &self,
        context: Context,
        request: ExecuteMultiOperationRequest,
    ) -> Result<ExecuteMultiOperationResponse, Status> {
        let namespace_id = self.namespace_id(&request.namespace).await?;
        let operations = request.operations.into_iter().map(|o| o.operation);
        let operations: Vec<_> = operations.collect();
        let Ok(
            [
                Some(Operation::StartWorkflow(start)),
                Some(Operation::UpdateWorkflow(update)),
            ],
        ) = <[_; 2]>::try_from(operations)
        else {
            return Err(errors::multi_operation_not_start_and_update().into());
        };
        let input = update.request.as_ref().and_then(|r| r.input.as_ref());
        record_size_of_arguments(&context, input);

        let workflow_id = start.workflow_id.clone();
        let execution = update.workflow_execution.as_ref();
        let same_workflow = execution.is_some_and(|e| e.workflow_id == workflow_id);
        let namespace = (request.namespace.as_str(), namespace_id.as_str());
        let start = self.convert_start(&context, namespace, start).await;
        let mut update = self.convert_update(&context, namespace, update).await;
        if start.is_ok() && update.is_ok() && !same_workflow {
            update = Err(errors::multi_operation_workflow_id_inconsistent());
        }
        let (start, update) = match (start, update) {
            (Ok(start), Ok(update)) => (start, update),
            (start, update) => {
                // Each operation has an error, if only that the other one is invalid.
                let aborted = || ServiceError::multi_operation_aborted("Operation was aborted.");
                let errors = [start.err(), update.err()];
                let errors = errors.map(|error| Some(error.unwrap_or_else(aborted)));
                let error = ServiceError::multi_operation_execution(NOT_EXECUTED, errors.into());
                return Err(error.into());
            }
        };
        let operations = [
            history_request::operation::Operation::StartWorkflow(start),
            history_request::operation::Operation::UpdateWorkflow(update),
        ];
        let operations = operations.map(|operation| history_request::Operation {
            operation: Some(operation),
        });
        let message = history::ExecuteMultiOperationRequest {
            namespace_id: namespace_id.clone(),
            workflow_id,
            operations: operations.into(),
        };
        let response = self
            .history
            .execute_multi_operation(context.call(message))
            .await
            .map_err(rename_multi_operation)?;
        let mut responses = Vec::new();
        for response in response.into_inner().responses {
            let response = match response.response {
                Some(history_response::response::Response::StartWorkflow(start)) => {
                    let start = self
                        .convert_start_response(&request.namespace, start)
                        .await?;
                    OperationResponse::StartWorkflow(start)
                }
                Some(history_response::response::Response::UpdateWorkflow(update)) => {
                    OperationResponse::UpdateWorkflow(update.response.unwrap_or_default())
                }
                None => {
                    let message = "unexpected operation result: <nil>";
                    return Err(ServiceError::internal(message).into());
                }
            };
            responses.push(execute_multi_operation_response::Response {
                response: Some(response),
            });
        }
        Ok(ExecuteMultiOperationResponse { responses })
    }
}
