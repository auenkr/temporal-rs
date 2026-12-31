use temporal_common::metrics::Capture;
use temporal_proto::temporal::api::{
    common::v1::Header, enums::v1::QueryRejectCondition, query::v1::WorkflowQuery,
};

use super::*;

fn query() -> QueryWorkflowRequest {
    QueryWorkflowRequest {
        namespace: NAMESPACE.into(),
        execution: execution(RUN_ID),
        query: Some(WorkflowQuery {
            query_type: "query".into(),
            header: Some(Header {
                fields: [("key".to_owned(), Payload::default())].into(),
            }),
            ..Default::default()
        }),
        ..Default::default()
    }
}

pub(super) fn info(deadline: Option<DateTime<Utc>>, metrics: Handler) -> RequestInfo {
    RequestInfo {
        method: "QueryWorkflow",
        namespace: NAMESPACE.into(),
        routing_key: Default::default(),
        deadline,
        metrics,
        claims: None,
    }
}

#[tokio::test]
async fn queries_workflows() {
    let (handler, history) = handler(&[]);
    let capture = std::sync::Arc::new(Capture::default());
    let mut request = Request::new(query());
    let info = info(None, capture.handler());
    request.extensions_mut().insert(info);
    let response = handler.query_workflow(request).await.unwrap();
    assert!(response.into_inner().query_result.is_some());
    let expected = QueryWorkflowRequest {
        query_reject_condition: QueryRejectCondition::None.into(),
        ..query()
    };
    let sent = lock(&history.requests).query.pop().unwrap();
    assert_eq!(sent.namespace_id, "test-namespace-id");
    assert_eq!(sent.request, Some(expected));
    assert_eq!(capture.named("header_size").len(), 1);
}

#[tokio::test]
async fn rejects_invalid_queries() {
    let limit = (keys::BLOB_SIZE_LIMIT_ERROR.key(), Value::from(10));
    let warning = (keys::BLOB_SIZE_LIMIT_WARN.key(), Value::from(5));
    let (service, history) = handler(&[limit, warning]);
    let change = |change: fn(&mut QueryWorkflowRequest)| {
        let mut request = query();
        change(&mut request);
        service.query_workflow(Request::new(request))
    };
    let result = change(|r| r.execution = None).await;
    assert_invalid(result, "Execution is not set on request.");
    let result = change(|r| r.query = None).await;
    assert_invalid(result, "WorkflowQuery is not set on request.");
    let result = change(|r| r.query.as_mut().unwrap().query_type.clear()).await;
    assert_invalid(result, "QueryType is not set on request.");
    let result = change(|r| {
        r.query.as_mut().unwrap().query_args = Some(Payloads {
            payloads: vec![Payload {
                data: vec![1; 20].into(),
                ..Default::default()
            }],
        });
    });
    assert_invalid(result.await, "Blob data size exceeds limit.");
    assert!(lock(&history.requests).query.is_empty());

    let disallowed = (keys::DISALLOW_QUERY.key(), Value::from(true));
    let (service, _) = handler(&[disallowed]);
    let result = service
        .query_workflow(Request::new(Default::default()))
        .await;
    let error = ServiceError::from(result.unwrap_err());
    let message =
        "Namespace is not allowed to query, please contact temporal team to re-enable queries.";
    assert_eq!(error.message(), message);
}

#[tokio::test]
async fn explains_timeouts_of_queries() {
    let past = Utc::now() - chrono::TimeDelta::seconds(1);
    let future = Utc::now() + chrono::TimeDelta::hours(1);
    for (error, deadline, timed_out) in [
        (Status::deadline_exceeded("late"), None, true),
        (Status::deadline_exceeded("late"), Some(past), true),
        (Status::cancelled("Timeout expired"), Some(past), false),
        (Status::cancelled("peer cancelled"), Some(past), false),
        (Status::cancelled("cancelled"), Some(future), false),
        (Status::unavailable("unavailable"), Some(past), false),
    ] {
        let record = testing::namespace(NAMESPACE, CURRENT);
        let (handler, _) = handler_for(record, &[], Some(error.clone()));
        let mut request = Request::new(query());
        let info = info(deadline, Handler::noop());
        request.extensions_mut().insert(info);
        let result = handler.query_workflow(request).await;
        if timed_out {
            let message = "query timed out before a worker could process it";
            assert_error(result, &ErrorKind::DeadlineExceeded, message);
        } else {
            let actual = result.unwrap_err();
            assert_eq!(actual.code(), error.code());
            assert_eq!(actual.message(), error.message());
        }
    }
}

#[tokio::test]
async fn polls_for_skipped_time() {
    let request = |run_id: &str, id: &str| {
        Request::new(PollWorkflowExecutionTimeSkippingRequest {
            namespace: NAMESPACE.into(),
            workflow_execution: execution(run_id),
            fast_forward_id: id.into(),
        })
    };
    let enabled = (
        keys::WORKFLOW_TIME_SKIPPING_ENABLED.key(),
        Value::from(true),
    );
    let (service, history) = handler(&[enabled]);
    let empty = PollWorkflowExecutionTimeSkippingRequest {
        namespace: NAMESPACE.into(),
        workflow_execution: Some(WorkflowExecution::default()),
        fast_forward_id: "ff-id".into(),
    };
    let result = service.poll_workflow_execution_time_skipping(Request::new(empty));
    assert_invalid(result.await, "WorkflowId is not set on request.");
    for run_id in [RUN_ID, "invalid-run-id"] {
        let result = service.poll_workflow_execution_time_skipping(request(run_id, "ff-id"));
        let message =
            "polling workflow execution time skipping for a specific run ID is not supported";
        assert_invalid(result.await, message);
    }
    for id in ["", " \t"] {
        let result = service.poll_workflow_execution_time_skipping(request("", id));
        let message = "time-skipping config invalid: fast_forward_id must be set";
        assert_invalid(result.await, message);
    }
    assert!(lock(&history.requests).metadata.is_empty());
    let result = service.poll_workflow_execution_time_skipping(request("", "ff-id"));
    assert_eq!(result.await.unwrap().into_inner().failed_reason, "reason");
    {
        let requests = lock(&history.requests);
        let sent = &requests.poll_time_skipping[0];
        assert_eq!(sent.namespace_id, "test-namespace-id");
        assert_eq!(sent.request, Some(request("", "ff-id").into_inner()));
        assert_eq!(
            headers::get(&requests.metadata[0], "grpc-timeout"),
            "180000m"
        );
    }

    let disabled = (
        keys::WORKFLOW_TIME_SKIPPING_ENABLED.key(),
        Value::from(false),
    );
    let (service, _) = handler(&[disabled]);
    let result = service.poll_workflow_execution_time_skipping(request("", "ff-id"));
    let error = ServiceError::from(result.await.unwrap_err());
    assert!(matches!(error.kind(), ErrorKind::PermissionDenied(_)));
    let message = "workflow time skipping is not enabled for the namespace";
    assert_eq!(error.message(), message);
}

#[tokio::test]
async fn pauses_workflows() {
    let pause = PauseWorkflowExecutionRequest {
        namespace: NAMESPACE.into(),
        workflow_id: "workflow-id".into(),
        ..Default::default()
    };
    let unpause = UnpauseWorkflowExecutionRequest {
        namespace: NAMESPACE.into(),
        workflow_id: "workflow-id".into(),
        ..Default::default()
    };
    let limit = (keys::MAX_ID_LENGTH_LIMIT.key(), Value::from(20));
    let (service, history) = handler(&[limit]);
    let result = service.pause_workflow_execution(Request::new(pause.clone()));
    let message = format!("workflow pause is not enabled for namespace: {NAMESPACE}");
    assert_error(result.await, &ErrorKind::Unimplemented, &message);
    let long = || "x".repeat(21);
    let change = |change: &dyn Fn(&mut UnpauseWorkflowExecutionRequest)| {
        let mut request = unpause.clone();
        change(&mut request);
        service.unpause_workflow_execution(Request::new(request))
    };
    assert_invalid(change(&|r| r.reason = long()).await, "reason is too long.");
    let result = change(&|r| r.request_id = long()).await;
    assert_invalid(result, "request id is too long.");
    let result = change(&|r| r.identity = long()).await;
    assert_invalid(result, "identity is too long.");
    change(&|_| {}).await.unwrap();
    let sent = lock(&history.requests).unpause_workflow.pop().unwrap();
    assert_eq!(sent.unpause_request, Some(unpause.clone()));

    let enabled = (keys::WORKFLOW_PAUSE_ENABLED.key(), Value::from(true));
    let (service, history) = handler(&[enabled]);
    let result = service.pause_workflow_execution(Request::new(pause.clone()));
    result.await.unwrap();
    let sent = lock(&history.requests).pause_workflow.pop().unwrap();
    assert_eq!(sent.namespace_id, "test-namespace-id");
    assert_eq!(sent.pause_request, Some(pause));
}

#[tokio::test]
async fn describes_the_system() {
    let (handler, _) = handler(&[]);
    let result = handler
        .get_system_info(Request::new(Default::default()))
        .await;
    let info = result.unwrap().into_inner();
    assert_eq!(info.server_version, headers::SERVER_VERSION);
    let capabilities = info.capabilities.unwrap();
    assert!(capabilities.nexus && capabilities.server_scaled_deployments);
}
