//! Questions about executions, and about the server.

use chrono::Utc;
use temporal_common::{
    error::{ErrorKind, ServiceError},
    headers,
    metrics::{Tag, defs::HEADER_SIZE},
};
use temporal_proto::temporal::{
    api::workflowservice::v1::*, server::api::historyservice::v1 as history,
};
use temporal_validation::{defaults, size};
use tonic::{Code, Status};

use super::{Context, WorkflowHandler, updates::LONG_POLL_TIMEOUT, validate_execution};
use crate::errors;

impl WorkflowHandler {
    pub(super) async fn query_workflow(
        &self,
        context: Context,
        mut request: QueryWorkflowRequest,
    ) -> Result<QueryWorkflowResponse, Status> {
        if self.limits.disallow_query.value(&request.namespace) {
            return Err(errors::queries_not_allowed().into());
        }
        let execution = validate_execution(request.execution.as_ref())?;
        let query = request.query.as_ref().ok_or_else(errors::query_not_set)?;
        if query.query_type.is_empty() {
            return Err(errors::query_type_not_set().into());
        }
        let namespace_id = self.namespace_id(&request.namespace).await?;
        if let Some(info) = context.info() {
            let size = query.header.as_ref().map_or(0, size::header);
            HEADER_SIZE.with(&info.metrics).record_with(
                i64::try_from(size).unwrap_or(i64::MAX),
                &[Tag::new("header_callsite", "QueryWorkflow")],
            );
        }
        self.check_blob_size(
            &context,
            "QueryWorkflow",
            (&request.namespace, &namespace_id),
            execution,
            size::optional_payloads(query.query_args.as_ref()),
        )?;
        defaults::query_reject_condition(&mut request.query_reject_condition);
        let request = history::QueryWorkflowRequest {
            namespace_id,
            request: Some(request),
        };
        match self.history.query_workflow(context.call(request)).await {
            Ok(response) => Ok(response.into_inner().response.unwrap_or_default()),
            Err(status) => {
                // tonic reports its own timeouts as cancelled calls.
                let expired = status.code() == Code::Cancelled
                    && context
                        .deadline()
                        .is_some_and(|deadline| deadline <= Utc::now());
                let error = ServiceError::from(status.clone());
                if expired || *error.kind() == ErrorKind::DeadlineExceeded {
                    let message = "query timed out before a worker could process it";
                    return Err(ServiceError::deadline_exceeded(message).into());
                }
                Err(status)
            }
        }
    }

    pub(super) async fn poll_workflow_execution_time_skipping(
        &self,
        context: Context,
        request: PollWorkflowExecutionTimeSkippingRequest,
    ) -> Result<PollWorkflowExecutionTimeSkippingResponse, Status> {
        let execution = request.workflow_execution.as_ref();
        if execution.is_some_and(|execution| !execution.run_id.is_empty()) {
            let message =
                "polling workflow execution time skipping for a specific run ID is not supported";
            return Err(ServiceError::invalid_argument(message).into());
        }
        validate_execution(execution)?;
        let namespace_id = self.namespace_id(&request.namespace).await?;
        if !self
            .time_skipping
            .workflow_enabled
            .value(&request.namespace)
        {
            return Err(errors::workflow_time_skipping_not_enabled().into());
        }
        if request.fast_forward_id.trim().is_empty() {
            return Err(errors::fast_forward_id_not_set().into());
        }
        let request = history::PollWorkflowExecutionTimeSkippingRequest {
            namespace_id,
            request: Some(request),
        };
        let response = self
            .history
            .poll_workflow_execution_time_skipping(context.call_within(LONG_POLL_TIMEOUT, request))
            .await?;
        Ok(response.into_inner().response.unwrap_or_default())
    }

    pub(super) async fn get_system_info(
        &self,
        _: Context,
        _: GetSystemInfoRequest,
    ) -> Result<GetSystemInfoResponse, Status> {
        Ok(GetSystemInfoResponse {
            server_version: headers::SERVER_VERSION.into(),
            capabilities: Some(get_system_info_response::Capabilities {
                signal_and_query_header: true,
                internal_error_differentiation: true,
                activity_failure_include_heartbeat: true,
                supports_schedules: true,
                encoded_failure_attributes: true,
                build_id_based_versioning: true,
                upsert_memo: true,
                eager_workflow_start: true,
                sdk_metadata: true,
                count_group_by_execution_status: true,
                nexus: self.http_enabled,
                server_scaled_deployments: true,
                // Go does not set it.
                server_scaled_provider_cloud_run: false,
            }),
        })
    }
}
