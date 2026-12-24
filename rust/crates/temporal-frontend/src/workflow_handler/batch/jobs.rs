//! Inspect and stop only workflows owned by the Temporal batcher.
use super::{BatchOperationInput, Context, Target, WorkflowHandler, internal, targets};
use prost::Message;
use temporal_common::{error::ServiceError, payload};
use temporal_persistence::{
    DataBlob,
    serialization::{deserialize_events, json},
};
use temporal_proto::temporal::api::{
    batch::v1::BatchOperationInfo,
    common::v1::{Execution, Payload, WorkflowExecution},
    enums::v1::{
        BatchOperationState as State, BatchOperationType as Kind, WorkflowExecutionStatus,
    },
    history::v1::history_event::Attributes,
    workflow::v1::WorkflowExecutionInfo,
    workflowservice::v1::*,
};
use temporal_searchattribute::sadefs;
use tonic::Status;

fn kind(label: &str) -> Kind {
    match label {
        "signal" | "signal_workflows" => Kind::SignalWorkflow,
        "terminate" | "terminate_workflows" => Kind::TerminateWorkflow,
        "cancel" | "cancel_workflows" => Kind::CancelWorkflow,
        "delete" | "delete_workflows" => Kind::DeleteWorkflow,
        "reset" | "reset_workflows" => Kind::ResetWorkflow,
        "update_options" | "update_workflow_options" => Kind::UpdateWorkflowExecutionOptions,
        "unpause_activities" => Kind::UnpauseActivity,
        "reset_activities" => Kind::ResetActivity,
        "update_activity_options" => Kind::UpdateActivityOptions,
        "terminate_activities" => Kind::TerminateActivity,
        "cancel_activities" => Kind::CancelActivity,
        "delete_activities" => Kind::DeleteActivity,
        "terminate_nexus_operations" => Kind::TerminateNexusOperation,
        "cancel_nexus_operations" => Kind::CancelNexusOperation,
        "delete_nexus_operations" => Kind::DeleteNexusOperation,
        _ => Kind::Unspecified,
    }
}

fn string(value: Option<&Payload>) -> Result<String, ServiceError> {
    value
        .map(payload::decode)
        .transpose()
        .map_err(internal)
        .map(Option::unwrap_or_default)
}

fn summary(info: &WorkflowExecutionInfo) -> Result<BatchOperationInfo, ServiceError> {
    let state = match info.status() {
        WorkflowExecutionStatus::Running => State::Running,
        WorkflowExecutionStatus::Completed => State::Completed,
        _ => State::Failed,
    };
    let label = string(
        info.memo
            .as_ref()
            .and_then(|m| m.fields.get("batch_operation_type")),
    )?;
    Ok(BatchOperationInfo {
        job_id: info
            .execution
            .as_ref()
            .map(|e| e.workflow_id.clone())
            .unwrap_or_default(),
        operation_type: kind(&label).into(),
        state: state.into(),
        start_time: info.start_time,
        close_time: info.close_time,
    })
}

fn validate_job(ns: &str, id: &str, reason: Option<&str>) -> Result<(), ServiceError> {
    if id.is_empty() {
        return Err(ServiceError::invalid_argument(
            "JobId is not set on request.",
        ));
    }
    if ns.is_empty() {
        return Err(ServiceError::invalid_argument(
            "Namespace is not set on request.",
        ));
    }
    if reason == Some("") {
        return Err(ServiceError::invalid_argument(
            "Reason is not set on request.",
        ));
    }
    Ok(())
}

fn verified(
    response: &DescribeWorkflowExecutionResponse,
) -> Result<&WorkflowExecutionInfo, ServiceError> {
    let invalid = || ServiceError::invalid_argument("JobId does not refer to a batch operation.");
    let info = response
        .workflow_execution_info
        .as_ref()
        .ok_or_else(invalid)?;
    let name = info.r#type.as_ref().map(|ty| ty.name.as_str());
    let queue = response
        .execution_config
        .as_ref()
        .and_then(|c| c.task_queue.as_ref());
    if !matches!(
        name,
        Some("temporal-sys-batch-workflow" | "temporal-sys-batch-workflow-protobuf")
    ) || queue.is_none_or(|q| q.name != "temporal-sys-per-ns-tq")
        || info.execution.as_ref().is_none_or(|e| e.run_id.is_empty())
    {
        return Err(invalid());
    }
    let division = string(
        info.search_attributes
            .as_ref()
            .and_then(|sa| sa.indexed_fields.get(sadefs::TEMPORAL_NAMESPACE_DIVISION)),
    )?;
    if !matches!(
        division.as_str(),
        "TemporalBatcher" | "TemporalAdminBatcher"
    ) {
        return Err(invalid());
    }
    Ok(info)
}

#[derive(Default, serde::Deserialize)]
#[serde(default, rename_all = "PascalCase")]
struct Progress {
    #[serde(alias = "NumSuccess")]
    success_count: i64,
    #[serde(alias = "NumFailure")]
    error_count: i64,
    total_estimate: i64,
}

fn input_targets(
    response: GetWorkflowExecutionHistoryResponse,
) -> Result<Vec<Execution>, ServiceError> {
    let mut events = response.history.unwrap_or_default().events;
    if events.is_empty()
        && let Some(blob) = response.raw_history.into_iter().next()
    {
        events = deserialize_events(&DataBlob::try_from(blob)?)?;
    }
    let event = events
        .into_iter()
        .next()
        .ok_or_else(|| internal("batch operation history has no events"))?;
    let Some(Attributes::WorkflowExecutionStartedEventAttributes(start)) = event.attributes else {
        return Err(internal(
            "batch operation history does not start with workflow execution started",
        ));
    };
    let Some(input) = start.input.and_then(|p| p.payloads.into_iter().next()) else {
        return Ok(Vec::new());
    };
    let decoded = decode_input(&input)?;
    Ok(decoded.request.as_ref().map(targets).unwrap_or_default())
}

fn decode_input(input: &Payload) -> Result<BatchOperationInput, ServiceError> {
    let error = |message: String| internal(format!("payload item 0: {message}"));
    if input.metadata.is_empty() {
        return Err(error(payload::PayloadError::NoMetadata.to_string()));
    }
    let encoding = input
        .metadata
        .get(payload::ENCODING)
        .ok_or_else(|| error(payload::PayloadError::NoEncoding.to_string()))?;
    match String::from_utf8_lossy(encoding).as_ref() {
        payload::encoding::NIL => Ok(Default::default()),
        payload::encoding::PROTO => BatchOperationInput::decode(input.data.as_ref())
            .map_err(|e| error(format!("unable to decode: {e}"))),
        payload::encoding::PROTO_JSON if input.data.as_ref() == b"null" => Ok(Default::default()),
        payload::encoding::PROTO_JSON => {
            json::decode(&input.data, false).map_err(|e| error(format!("unable to decode: {e}")))
        }
        payload::encoding::BINARY => Err(error(
            "type *batch.BatchOperationInput: type is not *[]byte".into(),
        )),
        other => Err(error(
            payload::PayloadError::UnsupportedEncoding(other.into()).to_string(),
        )),
    }
}

impl WorkflowHandler {
    pub(super) fn check_batch(&self, ns: &str) -> Result<(), ServiceError> {
        if !self.limits.batch_enabled.value(ns) {
            return Err(ServiceError::permission_denied(
                "Batch operation feature are disabled on this namespace.",
                "",
            ));
        }
        Ok(())
    }

    async fn batch_job(
        &self,
        context: Context,
        ns: &str,
        id: String,
    ) -> Result<DescribeWorkflowExecutionResponse, Status> {
        self.check_batch(ns)?;
        self.describe_workflow_execution(
            context,
            DescribeWorkflowExecutionRequest {
                namespace: ns.into(),
                execution: Some(WorkflowExecution {
                    workflow_id: id,
                    ..Default::default()
                }),
            },
        )
        .await
    }

    pub(in crate::workflow_handler) async fn stop_batch_operation(
        &self,
        context: Context,
        request: StopBatchOperationRequest,
    ) -> Result<StopBatchOperationResponse, Status> {
        validate_job(&request.namespace, &request.job_id, Some(&request.reason))?;
        let response = self
            .batch_job(context.clone(), &request.namespace, request.job_id)
            .await?;
        let info = verified(&response)?;
        self.terminate_workflow_execution(
            context,
            TerminateWorkflowExecutionRequest {
                namespace: request.namespace,
                workflow_execution: info.execution.clone(),
                reason: request.reason,
                identity: request.identity,
                ..Default::default()
            },
        )
        .await?;
        Ok(StopBatchOperationResponse::default())
    }

    pub(in crate::workflow_handler) async fn list_batch_operations(
        &self,
        context: Context,
        request: ListBatchOperationsRequest,
    ) -> Result<ListBatchOperationsResponse, Status> {
        if request.namespace.is_empty() {
            return Err(ServiceError::invalid_argument("Namespace is not set on request.").into());
        }
        self.check_batch(&request.namespace)?;
        let result = self
            .list_workflow_executions(
                context,
                ListWorkflowExecutionsRequest {
                    namespace: request.namespace,
                    query: "TemporalNamespaceDivision = 'TemporalBatcher'".into(),
                    page_size: request.page_size,
                    next_page_token: request.next_page_token,
                },
            )
            .await?;
        Ok(ListBatchOperationsResponse {
            operation_info: result
                .executions
                .iter()
                .map(summary)
                .collect::<Result<_, _>>()?,
            next_page_token: result.next_page_token,
        })
    }

    pub(in crate::workflow_handler) async fn describe_batch_operation(
        &self,
        context: Context,
        request: DescribeBatchOperationRequest,
    ) -> Result<DescribeBatchOperationResponse, Status> {
        validate_job(&request.namespace, &request.job_id, None)?;
        let response = self
            .batch_job(context.clone(), &request.namespace, request.job_id)
            .await?;
        let info = verified(&response)?;
        let job = summary(info)?;
        let memo = |key: &str| info.memo.as_ref().and_then(|m| m.fields.get(key));
        let executions = if let Some(list) = memo("batch_operation_executions") {
            payload::decode::<Vec<Target>>(list)
                .map_err(internal)?
                .into_iter()
                .map(|t| Execution {
                    r#type: t.r#type,
                    business_id: t.business_id,
                    run_id: t.run_id,
                })
                .collect()
        } else if memo("batch_operation_execution_count").is_some() {
            input_targets(
                self.get_workflow_execution_history(
                    context,
                    GetWorkflowExecutionHistoryRequest {
                        namespace: request.namespace,
                        execution: info.execution.clone(),
                        maximum_page_size: 1,
                        ..Default::default()
                    },
                )
                .await?,
            )?
        } else {
            Vec::new()
        };
        let progress = if job.state() == State::Completed {
            let stats = memo("batch_operation_stats")
                .ok_or_else(|| internal("batch operation stats are not present in the memo"))?;
            let mut p: Progress = payload::decode(stats).map_err(internal)?;
            p.total_estimate = p.success_count.saturating_add(p.error_count);
            p
        } else {
            response
                .pending_activities
                .first()
                .and_then(|a| a.heartbeat_details.as_ref())
                .and_then(|d| d.payloads.first())
                .map(payload::decode::<Progress>)
                .transpose()
                .map_err(internal)?
                .unwrap_or_default()
        };
        Ok(DescribeBatchOperationResponse {
            job_id: job.job_id,
            operation_type: job.operation_type,
            state: job.state,
            start_time: job.start_time,
            close_time: job.close_time,
            reason: string(memo("batch_operation_reason"))?,
            query: string(memo("batch_operation_visibility_query"))?,
            identity: string(
                info.search_attributes
                    .as_ref()
                    .and_then(|sa| sa.indexed_fields.get(sadefs::BATCHER_USER)),
            )?,
            executions,
            total_operation_count: progress.total_estimate,
            complete_operation_count: progress.success_count,
            failure_operation_count: progress.error_count,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn invalid_metadata_never_falls_back_to_protobuf() {
        let mut p = Payload::default();
        assert_eq!(
            decode_input(&p).unwrap_err().message(),
            "payload item 0: metadata is not set"
        );
        p.metadata
            .insert(payload::MESSAGE_TYPE.into(), "batch".into());
        assert_eq!(
            decode_input(&p).unwrap_err().message(),
            "payload item 0: payload encoding metadata is not set"
        );
        p.metadata.insert(payload::ENCODING.into(), "other".into());
        assert_eq!(
            decode_input(&p).unwrap_err().message(),
            "payload item 0: encoding other: payload encoding is not supported"
        );
        for encoding in [payload::encoding::PROTO, payload::encoding::PROTO_JSON] {
            p.metadata.insert(payload::ENCODING.into(), encoding.into());
            p.data = vec![0xff].into();
            assert!(
                decode_input(&p)
                    .unwrap_err()
                    .message()
                    .starts_with("payload item 0: unable to decode:")
            );
        }
        assert_eq!(
            decode_input(&payload::nil()).unwrap(),
            BatchOperationInput::default()
        );
    }
}
