//! Start a per-namespace batch workflow for Go worker/batcher.
use chrono::Utc;
use prost::Name;
use temporal_common::{error::ServiceError, payload};
use temporal_persistence::serialization::json;
use temporal_persistence_visibility_manager::CountWorkflowExecutionsRequest;
use temporal_proto::temporal::{
    api::{
        common::v1::{Memo, Payload, Payloads, SearchAttributes, WorkflowType},
        enums::v1::{BatchOperationType, ResourceExhaustedCause, ResourceExhaustedScope, WorkflowIdConflictPolicy, WorkflowIdReusePolicy},
        taskqueue::v1::TaskQueue,
        workflowservice::v1::{StartBatchOperationRequest, StartBatchOperationResponse, StartWorkflowExecutionRequest, start_batch_operation_request::Operation},
    },
    server::api::batch::v1::BatchOperationInput,
};
use temporal_searchattribute::{encode_keyword, sadefs};
use temporal_validation::start;
use tonic::Status;
use uuid::Uuid;

use super::{Context, WorkflowHandler};

const OPEN_BATCHES: &str = "TemporalNamespaceDivision = 'TemporalBatcher' AND ExecutionStatus = 1";

#[allow(deprecated)]
fn batch_start(namespace_id: &str, request: StartBatchOperationRequest) -> Result<StartWorkflowExecutionRequest, ServiceError> {
    let query = &request.visibility_query;
    let selectors = [!query.is_empty(), !request.executions.is_empty(), !request.target_executions.is_empty()];
    let count = selectors.into_iter().filter(|set| *set).count();
    if request.operation.is_none() || request.reason.is_empty() || request.namespace.is_empty() || count == 0 {
        return Err(ServiceError::invalid_argument("must provide required parameters: BatchType,Reason,Namespace, AND one of (Query OR Executions OR TargetExecutions)"));
    }
    if request.job_id.is_empty() {
        return Err(ServiceError::invalid_argument("JobId is not set on request."));
    }
    if count > 1 {
        return Err(ServiceError::invalid_argument("visibility query, executions, and target executions are mutually exclusive"));
    }
    if query.is_empty() {
        return Err(ServiceError::unimplemented("explicit batch execution lists"));
    }
    let (kind, label, identity) = match request.operation.as_ref() {
        Some(Operation::SignalOperation(op)) => {
            if op.signal.is_empty() {
                return Err(ServiceError::invalid_argument("must provide signal name"));
            }
            (BatchOperationType::Signal, "signal", op.identity.clone())
        }
        Some(Operation::TerminationOperation(op)) => (BatchOperationType::Terminate, "terminate", op.identity.clone()),
        Some(Operation::CancellationOperation(op)) => (BatchOperationType::Cancel, "cancel", op.identity.clone()),
        Some(Operation::DeletionOperation(op)) => (BatchOperationType::Delete, "delete", op.identity.clone()),
        _ => return Err(ServiceError::unimplemented("unsupported batch operation")),
    };
    temporal_sqlparser::parse(&format!("select * from dummy where {query}"))
        .map_err(|e| ServiceError::invalid_argument(format!("invalid visibility query: {e}")))?;
    let memo = Memo {
        fields: [
            ("batch_operation_type".into(), payload::from_string(label)),
            ("batch_operation_reason".into(), payload::from_string(&request.reason)),
            ("batch_operation_visibility_query".into(), payload::from_string(query)),
        ].into(),
    };
    let attributes = SearchAttributes {
        indexed_fields: [
            (sadefs::BATCHER_USER.into(), encode_keyword(&identity)),
            (sadefs::TEMPORAL_NAMESPACE_DIVISION.into(), encode_keyword("TemporalBatcher")),
        ].into(),
    };
    let namespace = request.namespace.clone();
    let workflow_id = request.job_id.clone();
    let input = BatchOperationInput {
        namespace_id: namespace_id.into(),
        batch_type: kind.into(),
        request: Some(request),
        ..Default::default()
    };
    let encoded = Payload {
        metadata: [
            (payload::ENCODING.into(), payload::encoding::PROTO_JSON.into()),
            (payload::MESSAGE_TYPE.into(), BatchOperationInput::full_name().into()),
        ].into(),
        data: json::encode(&input)?.into(),
        ..Default::default()
    };
    Ok(StartWorkflowExecutionRequest {
        namespace,
        workflow_id,
        workflow_type: Some(WorkflowType { name: "temporal-sys-batch-workflow-protobuf".into() }),
        task_queue: Some(TaskQueue { name: "temporal-sys-per-ns-tq".into(), ..Default::default() }),
        input: Some(Payloads { payloads: vec![encoded] }),
        identity,
        request_id: Uuid::new_v4().to_string(),
        workflow_id_conflict_policy: WorkflowIdConflictPolicy::Fail.into(),
        workflow_id_reuse_policy: WorkflowIdReusePolicy::RejectDuplicate.into(),
        memo: Some(memo),
        search_attributes: Some(attributes),
        priority: Some(Default::default()),
        ..Default::default()
    })
}

impl WorkflowHandler {
    pub(super) async fn start_batch_operation(&self, context: Context, request: StartBatchOperationRequest) -> Result<StartBatchOperationResponse, Status> {
        if !self.limits.batch_enabled.value(&request.namespace) {
            return Err(ServiceError::permission_denied("Batch operation feature are disabled on this namespace.", "").into());
        }
        let namespace_id = self.namespace_id(&request.namespace).await?;
        let start_request = batch_start(&namespace_id, request)?;
        let count = self.stores.visibility.count_workflow_executions(&CountWorkflowExecutionsRequest {
            namespace: start_request.namespace.clone(),
            namespace_id: namespace_id.clone(),
            query: OPEN_BATCHES.into(),
        }).await.map_err(ServiceError::from)?;
        if count.count >= self.limits.max_batches.value(&start_request.namespace) {
            return Err(ServiceError::resource_exhausted(ResourceExhaustedCause::ConcurrentLimit, ResourceExhaustedScope::Namespace, "Max concurrent batch operations is reached").into());
        }
        let request = start::history_request(namespace_id, start_request, None, None, Utc::now());
        self.history.start_workflow_execution(context.call(request)).await?;
        Ok(StartBatchOperationResponse::default())
    }
}

#[cfg(test)]
mod tests {
    use temporal_proto::temporal::api::batch::v1::BatchOperationSignal;

    use super::*;

    fn signal() -> StartBatchOperationRequest {
        StartBatchOperationRequest {
            namespace: "ns".into(),
            job_id: "job".into(),
            reason: "testing".into(),
            visibility_query: "WorkflowId = 'wf'".into(),
            operation: Some(Operation::SignalOperation(BatchOperationSignal {
                signal: "finish".into(),
                identity: "caller".into(),
                ..Default::default()
            })),
            ..Default::default()
        }
    }

    #[test]
    fn encodes_the_go_batch_workflow_input() {
        let start = batch_start("ns-id", signal()).unwrap();
        assert_eq!(start.workflow_id, "job");
        assert_eq!(start.task_queue.unwrap().name, "temporal-sys-per-ns-tq");
        let input = start.input.unwrap();
        let payload = &input.payloads[0];
        assert_eq!(payload.metadata["encoding"].as_ref(), b"json/protobuf");
        let decoded: BatchOperationInput = json::decode(&payload.data, false).unwrap();
        assert_eq!(decoded.namespace_id, "ns-id");
        assert_eq!(decoded.batch_type, 3);
        assert_eq!(decoded.request, Some(signal()));
    }

    #[test]
    fn rejects_bad_query_and_missing_signal() {
        let mut request = signal();
        request.visibility_query = "()".into();
        assert!(batch_start("ns-id", request).is_err());
        let mut request = signal();
        request.operation = Some(Operation::SignalOperation(Default::default()));
        assert_eq!(batch_start("ns-id", request).unwrap_err().message(), "must provide signal name");
    }
}
