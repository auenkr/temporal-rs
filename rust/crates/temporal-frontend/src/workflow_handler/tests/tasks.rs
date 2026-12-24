use prost::{Message, bytes::Bytes};
use temporal_proto::temporal::{
    api::{
        command::v1::{Command, ScheduleActivityTaskCommandAttributes, command::Attributes},
        enums::v1::{QueryResultType, TaskQueueKind},
        failure::v1::{Failure, NexusHandlerFailureInfo, failure::FailureInfo},
        nexus::v1::{
            self as nexus, HandlerError, StartOperationResponse, response,
            start_operation_response::{self, Async},
        },
    },
    server::api::token::v1::{NexusTask, QueryTask, Task},
};

use super::*;

fn namespace_id() -> String {
    format!("{NAMESPACE}-id")
}

fn setup(settings: &[(&str, Value)]) -> (Arc<dyn WorkflowService>, Arc<History>, Arc<Matching>) {
    let history = Arc::new(History::default());
    let matching = Arc::new(Matching::default());
    let registry = testing::Store::new(vec![testing::namespace(NAMESPACE, CURRENT)]).registry();
    let config = testing::config(settings);
    let handler = new_handler(&config, registry, history.clone(), matching.clone());
    (handler, history, matching)
}

fn payloads(size: usize) -> Option<Payloads> {
    Some(Payloads {
        payloads: vec![Payload {
            data: vec![1; size].into(),
            ..Default::default()
        }],
    })
}

fn nexus_token(kind: TaskQueueKind) -> Bytes {
    let task = NexusTask {
        namespace_id: namespace_id(),
        task_queue: "test-tq".into(),
        task_id: "test-task-id".into(),
        task_queue_kind: kind.into(),
    };
    task.encode_to_vec().into()
}

fn async_success(operation_id: &str, operation_token: &str) -> Option<nexus::Response> {
    #[allow(deprecated)]
    let success = Async {
        operation_id: operation_id.into(),
        operation_token: operation_token.into(),
        ..Default::default()
    };
    Some(nexus::Response {
        variant: Some(response::Variant::StartOperation(StartOperationResponse {
            variant: Some(start_operation_response::Variant::AsyncSuccess(success)),
        })),
    })
}

fn handler_failure() -> Failure {
    let info = NexusHandlerFailureInfo::default();
    Failure {
        message: "test failure".into(),
        failure_info: Some(FailureInfo::NexusHandlerFailureInfo(info)),
        ..Default::default()
    }
}

const KINDS: [(TaskQueueKind, TaskQueueKind); 3] = [
    (TaskQueueKind::WorkerCommands, TaskQueueKind::WorkerCommands),
    (TaskQueueKind::Normal, TaskQueueKind::Normal),
    (TaskQueueKind::Unspecified, TaskQueueKind::Normal),
];

#[tokio::test]
async fn completes_nexus_tasks() {
    let (handler, _, matching) = setup(&[]);
    for (kind, expected) in KINDS {
        let request = RespondNexusTaskCompletedRequest {
            namespace: NAMESPACE.into(),
            task_token: nexus_token(kind),
            ..Default::default()
        };
        let result = handler.respond_nexus_task_completed(Request::new(request.clone()));
        result.await.unwrap();
        let sent = lock(&matching.requests).nexus_completed.pop().unwrap();
        assert_eq!(sent.namespace_id, namespace_id());
        assert_eq!(sent.task_id, "test-task-id");
        let queue = sent.task_queue.unwrap();
        assert_eq!(queue.name, "test-tq");
        assert_eq!(queue.kind(), expected);
        assert_eq!(sent.request, Some(request));
    }
}

#[tokio::test]
async fn fails_nexus_tasks() {
    let (handler, _, matching) = setup(&[]);
    for (kind, expected) in KINDS {
        let request = RespondNexusTaskFailedRequest {
            namespace: NAMESPACE.into(),
            task_token: nexus_token(kind),
            failure: Some(handler_failure()),
            ..Default::default()
        };
        let result = handler.respond_nexus_task_failed(Request::new(request.clone()));
        result.await.unwrap();
        let sent = lock(&matching.requests).nexus_failed.pop().unwrap();
        assert_eq!(sent.namespace_id, namespace_id());
        assert_eq!(sent.task_id, "test-task-id");
        assert_eq!(sent.task_queue.unwrap().kind(), expected);
        assert_eq!(sent.request, Some(request));
    }
}

#[tokio::test]
async fn validates_nexus_tasks() {
    let limit = keys::hsm_nexus_operation::MAX_OPERATION_TOKEN_LENGTH.key();
    let (handler, _, matching) = setup(&[(limit, Value::from(5))]);
    let complete = |response, task_token| {
        handler.respond_nexus_task_completed(Request::new(RespondNexusTaskCompletedRequest {
            namespace: NAMESPACE.into(),
            task_token,
            response,
            ..Default::default()
        }))
    };
    let token = nexus_token(TaskQueueKind::Normal);
    let result = complete(async_success("", ""), token.clone()).await;
    assert_invalid(result, "missing opration token in response");
    let too_long = "operation token length exceeds allowed limit (6/5)";
    let result = complete(async_success("", "123456"), token.clone()).await;
    assert_invalid(result, too_long);
    let result = complete(async_success("123456", ""), token.clone()).await;
    assert_invalid(result, too_long);
    let result = complete(async_success("123456", "12345"), token.clone()).await;
    result.unwrap();
    let result = complete(None, Bytes::new()).await;
    assert_invalid(result, "Invalid TaskToken.");
    let result = complete(None, Bytes::from_static(b"\xff")).await;
    assert_invalid(result, "Error deserializing task token.");

    let fail = |error, failure| {
        #[allow(deprecated)]
        let request = RespondNexusTaskFailedRequest {
            namespace: NAMESPACE.into(),
            task_token: token.clone(),
            error,
            failure,
            ..Default::default()
        };
        handler.respond_nexus_task_failed(Request::new(request))
    };
    let result = fail(None, None).await;
    assert_invalid(result, "request must contain error or failure");
    let result = fail(None, Some(Failure::default())).await;
    assert_invalid(
        result,
        "request Failure must contain error or failure with NexusHandlerFailureInfo",
    );
    let error = |details: &'static [u8]| {
        Some(HandlerError {
            failure: Some(nexus::Failure {
                details: Bytes::from_static(details),
                ..Default::default()
            }),
            ..Default::default()
        })
    };
    let result = fail(error(b"{"), None).await;
    assert_invalid(result, "failure details must be JSON serializable");
    fail(error(b"{\"a\": 1}"), None).await.unwrap();
    let requests = lock(&matching.requests);
    assert_eq!(requests.nexus_completed.len(), 1);
    assert_eq!(requests.nexus_failed.len(), 1);
}

#[tokio::test]
async fn disables_eager_activities_of_broken_clients() {
    use headers::client_name::{GO_SDK, PYTHON_SDK, TYPESCRIPT_SDK};

    let (handler, history, _) = setup(&[]);
    for (name, version, allowed) in [
        (GO_SDK, "1.18.1", true),
        (TYPESCRIPT_SDK, "1.4.1", false),
        (TYPESCRIPT_SDK, "1.4.4", true),
        (PYTHON_SDK, "0.1a1", false),
        (PYTHON_SDK, "0.1b2", false),
        (PYTHON_SDK, "0.1b3", true),
    ] {
        let attributes = ScheduleActivityTaskCommandAttributes {
            request_eager_execution: true,
            ..Default::default()
        };
        let command = Command {
            attributes: Some(Attributes::ScheduleActivityTaskCommandAttributes(
                attributes,
            )),
            ..Default::default()
        };
        let mut request = Request::new(RespondWorkflowTaskCompletedRequest {
            namespace: NAMESPACE.into(),
            commands: vec![command],
            ..Default::default()
        });
        headers::set(request.metadata_mut(), headers::CLIENT_NAME, name);
        headers::set(request.metadata_mut(), headers::CLIENT_VERSION, version);
        let response = handler.respond_workflow_task_completed(request).await;
        assert_eq!(response.unwrap().into_inner().reset_history_event_id, 7);
        let sent = lock(&history.requests).workflow_completed.pop().unwrap();
        assert_eq!(sent.namespace_id, namespace_id());
        let commands = sent.complete_request.unwrap().commands;
        let Some(Attributes::ScheduleActivityTaskCommandAttributes(attributes)) =
            &commands[0].attributes
        else {
            panic!("{commands:?}");
        };
        let eager = attributes.request_eager_execution;
        assert_eq!(eager, allowed, "{name} {version}");
    }
}

#[tokio::test]
async fn fails_workflow_tasks() {
    let settings = [
        (keys::BLOB_SIZE_LIMIT_WARN.key(), Value::from(50)),
        (keys::BLOB_SIZE_LIMIT_ERROR.key(), Value::from(100)),
    ];
    let (handler, history, _) = setup(&settings);
    let task = Task {
        namespace_id: namespace_id(),
        workflow_id: "workflow-id".into(),
        run_id: RUN_ID.into(),
        ..Default::default()
    };
    for size in [10, 200] {
        let request = RespondWorkflowTaskFailedRequest {
            task_token: task.encode_to_vec().into(),
            failure: Some(Failure {
                message: "m".repeat(size),
                ..Default::default()
            }),
            ..Default::default()
        };
        let result = handler.respond_workflow_task_failed(Request::new(request.clone()));
        result.await.unwrap();
        let sent = lock(&history.requests).workflow_failed.pop().unwrap();
        assert_eq!(sent.namespace_id, namespace_id());
        let sent = sent.failed_request.unwrap();
        // Large failures are replaced, not refused.
        assert_eq!(sent.failure == request.failure, size == 10);
        assert!(sent.failure.is_some());
    }
}

#[tokio::test]
async fn completes_queries() {
    let settings = [
        (keys::BLOB_SIZE_LIMIT_WARN.key(), Value::from(50)),
        (keys::BLOB_SIZE_LIMIT_ERROR.key(), Value::from(100)),
    ];
    let (handler, _, matching) = setup(&settings);
    let task = QueryTask {
        namespace_id: namespace_id(),
        task_queue: "queue".into(),
        task_id: "task-id".into(),
        ..Default::default()
    };
    let request = |size| RespondQueryTaskCompletedRequest {
        namespace: NAMESPACE.into(),
        task_token: task.encode_to_vec().into(),
        completed_type: QueryResultType::Answered.into(),
        query_result: payloads(size),
        ..Default::default()
    };
    let result = handler.respond_query_task_completed(Request::new(request(1)));
    result.await.unwrap();
    let sent = lock(&matching.requests).query_completed.pop().unwrap();
    assert_eq!(sent.namespace_id, namespace_id());
    assert_eq!(sent.task_id, "task-id");
    assert_eq!(sent.task_queue.unwrap().name, "queue");
    assert_eq!(sent.completed_request, Some(request(1)));

    let result = handler.respond_query_task_completed(Request::new(request(200)));
    result.await.unwrap();
    let sent = lock(&matching.requests).query_completed.pop().unwrap();
    let sent = sent.completed_request.unwrap();
    assert_eq!(sent.completed_type(), QueryResultType::Failed);
    assert_eq!(sent.error_message, "Blob data size exceeds limit.");
    assert_eq!(sent.query_result, None);

    let mut invalid = request(1);
    invalid.task_token = Bytes::new();
    let result = handler.respond_query_task_completed(Request::new(invalid));
    assert_invalid(result.await, "Invalid TaskToken.");
}

#[tokio::test]
async fn resets_sticky_queues() {
    let (handler, history, _) = setup(&[]);
    let request = |execution| {
        Request::new(ResetStickyTaskQueueRequest {
            namespace: NAMESPACE.into(),
            execution,
        })
    };
    let result = handler.reset_sticky_task_queue(request(None)).await;
    assert_invalid(result, "Execution is not set on request.");
    let result = handler.reset_sticky_task_queue(request(execution(RUN_ID)));
    result.await.unwrap();
    let sent = lock(&history.requests).reset_sticky.pop().unwrap();
    assert_eq!(sent.namespace_id, namespace_id());
    assert_eq!(sent.execution, execution(RUN_ID));
}
