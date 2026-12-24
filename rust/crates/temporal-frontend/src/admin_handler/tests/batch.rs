use start_admin_batch_operation_request::Operation;
use temporal_common::{
    payload,
    primitives::{SYSTEM_LOCAL_NAMESPACE, SYSTEM_NAMESPACE_ID},
};
use temporal_persistence::serialization::json;
use temporal_proto::temporal::{
    api::enums::v1::BatchOperationType, server::api::batch::v1::BatchOperationInput,
};

use super::*;

fn refresh() -> StartAdminBatchOperationRequest {
    StartAdminBatchOperationRequest {
        namespace: NAMESPACE.into(),
        visibility_query: "WorkflowType='w'".into(),
        job_id: "repair".into(),
        reason: "reason".into(),
        identity: "identity".into(),
        operation: Some(Operation::RefreshTasksOperation(Default::default())),
        ..Default::default()
    }
}

/// The ID of the workflow, the type in its memo, and its input.
fn started(peers: &Peers) -> (String, String, BatchOperationInput) {
    let sent: history::StartWorkflowExecutionRequest = peers.sent();
    assert_eq!(sent.namespace_id, SYSTEM_NAMESPACE_ID);
    let start = sent.start_request.unwrap();
    assert_eq!(start.namespace, SYSTEM_LOCAL_NAMESPACE);
    assert_eq!(
        start.workflow_type.unwrap().name,
        "temporal-sys-batch-workflow-protobuf"
    );
    assert_eq!(start.task_queue.unwrap().name, "temporal-sys-per-ns-tq");
    assert_eq!(start.identity, "identity");
    assert_eq!(start.priority, None);
    let attributes = start.search_attributes.unwrap().indexed_fields;
    let text = |payload| payload::decode::<String>(payload).unwrap();
    assert_eq!(text(&attributes["BatcherUser"]), "identity");
    assert_eq!(
        text(&attributes["TemporalNamespaceDivision"]),
        "TemporalAdminBatcher"
    );
    let memo = start.memo.unwrap().fields;
    assert_eq!(text(&memo["batch_operation_reason"]), "reason");
    let input = &start.input.unwrap().payloads[0];
    assert_eq!(input.metadata["encoding"], "json/protobuf");
    let input = json::decode(&input.data, false).unwrap();
    (
        start.workflow_id,
        text(&memo["batch_operation_type"]),
        input,
    )
}

#[tokio::test]
async fn starts_batches() {
    let visibility = Arc::<Visibility>::default();
    let (handler, peers) = handler_of(&[], visibility.clone());
    let start = |request| handler.start_admin_batch_operation(Request::new(request));
    let response = start(refresh()).await.unwrap().into_inner();
    assert_eq!(response.workflow_id, "test-namespace:repair");
    let (id, label, input) = started(&peers);
    assert_eq!((id, &*label), (response.workflow_id, "refresh_tasks"));
    let expected = BatchOperationInput {
        namespace_id: NAMESPACE_ID.into(),
        admin_request: Some(refresh()),
        ..Default::default()
    };
    assert_eq!(input, expected);
    let count = lock(&visibility.counts).pop().unwrap();
    assert_eq!(count.namespace_id, SYSTEM_NAMESPACE_ID);
    assert_eq!(count.namespace, SYSTEM_LOCAL_NAMESPACE);
    assert_eq!(
        count.query,
        "TemporalNamespaceDivision = 'TemporalAdminBatcher' AND ExecutionStatus = 1"
    );

    let everywhere = StartAdminBatchOperationRequest {
        namespace: String::new(),
        all_namespaces: true,
        ..refresh()
    };
    start(everywhere).await.unwrap();
    let (id, _, input) = started(&peers);
    assert_eq!((&*id, &*input.namespace_id), ("all-namespaces-repair", ""));

    let kind = BatchOperationType::TerminateWorkflow.into();
    let terminate = StartAdminBatchOperationRequest {
        operation: Some(Operation::DelegationOperation(kind)),
        ..refresh()
    };
    start(terminate.clone()).await.unwrap();
    let (_, label, input) = started(&peers);
    assert_eq!((&*label, input.batch_type), ("terminate", kind));
    let request = input.request.unwrap();
    assert_eq!(request.namespace, NAMESPACE);
    assert_eq!(request.visibility_query, "WorkflowType='w'");

    // Only batches that change workflows need an active namespace.
    let passive = |request| StartAdminBatchOperationRequest {
        namespace: "passive".into(),
        ..request
    };
    let error = start(passive(terminate)).await.unwrap_err();
    let error = ServiceError::from(error);
    assert!(matches!(error.kind(), ErrorKind::NamespaceNotActive(_)));
    assert!(peers.is_unused());
    start(passive(refresh())).await.unwrap();
}

#[tokio::test]
async fn limits_open_batches() {
    let key = keys::FRONTEND_MAX_CONCURRENT_ADMIN_BATCH_OPERATION.key();
    // Five are open.
    for (limit, allowed) in [(5, false), (6, true)] {
        let (handler, peers) = handler_with(&[(key, Value::from(limit))]);
        let result = handler.start_admin_batch_operation(Request::new(refresh()));
        let result = result.await;
        assert_eq!(result.is_ok(), allowed);
        assert_eq!(peers.is_unused(), !allowed);
        if let Err(error) = result {
            assert_eq!(
                error.message(),
                "Max concurrent admin batch operations is reached"
            );
        }
    }
}
