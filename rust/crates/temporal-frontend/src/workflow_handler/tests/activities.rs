use prost::{Message, bytes::Bytes};
use temporal_common::farm;
use temporal_proto::temporal::{
    api::{
        common::v1::Payloads,
        failure::v1::{ApplicationFailureInfo, Failure, failure::FailureInfo},
    },
    server::api::{persistence::v1::ChasmComponentRef, token::v1::Task},
};

use super::*;

const ERROR_LIMIT: &str = "limit.blobSize.error";
const WARN_LIMIT: &str = "limit.blobSize.warn";
const STANDALONE: &str = "activity.enableStandalone";

fn namespace_id() -> String {
    format!("{NAMESPACE}-id")
}

fn task() -> Task {
    Task {
        namespace_id: namespace_id(),
        workflow_id: "workflow-id".into(),
        run_id: RUN_ID.into(),
        activity_id: "activity-id".into(),
        attempt: 3,
        ..Default::default()
    }
}

fn token(task: &Task) -> Bytes {
    task.encode_to_vec().into()
}

fn payloads(size: usize) -> Option<Payloads> {
    Some(Payloads {
        payloads: vec![Payload {
            data: vec![1; size].into(),
            ..Default::default()
        }],
    })
}

fn application_failure(message: &str) -> Failure {
    let info = ApplicationFailureInfo {
        r#type: "type".into(),
        ..Default::default()
    };
    Failure {
        message: message.into(),
        failure_info: Some(FailureInfo::ApplicationFailureInfo(info)),
        ..Default::default()
    }
}

fn small_limits() -> (Arc<dyn WorkflowService>, Arc<History>) {
    handler(&[
        (WARN_LIMIT, Value::from(50)),
        (ERROR_LIMIT, Value::from(100)),
    ])
}

/// The only failure sent to the history service.
#[track_caller]
fn sent_failure(history: &History) -> RespondActivityTaskFailedRequest {
    let mut requests = lock(&history.requests);
    assert!(requests.activity_completed.is_empty());
    assert!(requests.activity_canceled.is_empty());
    assert!(requests.heartbeat.is_empty());
    assert_eq!(requests.activity_failed.len(), 1);
    let request = requests.activity_failed.pop().unwrap();
    assert_eq!(request.namespace_id, namespace_id());
    request.failed_request.unwrap()
}

#[tokio::test]
async fn forwards_results_with_tokens() {
    let (handler, history) = handler(&[]);
    let token = token(&task());
    let heartbeat = RecordActivityTaskHeartbeatRequest {
        task_token: token.clone(),
        details: payloads(1),
        ..Default::default()
    };
    let response = handler
        .record_activity_task_heartbeat(Request::new(heartbeat.clone()))
        .await
        .unwrap()
        .into_inner();
    assert!(!response.cancel_requested && response.activity_paused && response.activity_reset);
    let completed = RespondActivityTaskCompletedRequest {
        task_token: token.clone(),
        result: payloads(1),
        ..Default::default()
    };
    handler
        .respond_activity_task_completed(Request::new(completed.clone()))
        .await
        .unwrap();
    let failed = RespondActivityTaskFailedRequest {
        task_token: token.clone(),
        failure: Some(application_failure("message")),
        last_heartbeat_details: payloads(1),
        ..Default::default()
    };
    let response = handler
        .respond_activity_task_failed(Request::new(failed.clone()))
        .await
        .unwrap();
    assert!(response.into_inner().failures.is_empty());
    let canceled = RespondActivityTaskCanceledRequest {
        task_token: token,
        details: payloads(1),
        ..Default::default()
    };
    handler
        .respond_activity_task_canceled(Request::new(canceled.clone()))
        .await
        .unwrap();

    let sent = lock(&history.requests);
    assert_eq!(sent.heartbeat[0].namespace_id, namespace_id());
    assert_eq!(sent.heartbeat[0].heartbeat_request, Some(heartbeat));
    assert_eq!(sent.activity_completed[0].namespace_id, namespace_id());
    assert_eq!(sent.activity_completed[0].complete_request, Some(completed));
    assert_eq!(sent.activity_failed[0].namespace_id, namespace_id());
    assert_eq!(sent.activity_failed[0].failed_request, Some(failed));
    assert_eq!(sent.activity_canceled[0].namespace_id, namespace_id());
    assert_eq!(sent.activity_canceled[0].cancel_request, Some(canceled));
}

#[tokio::test]
async fn makes_tokens_from_ids() {
    let (handler, history) = handler(&[(STANDALONE, Value::from(true))]);
    let decode = |token: &Bytes| Task::decode(token.clone()).unwrap();
    let request = RecordActivityTaskHeartbeatByIdRequest {
        namespace: NAMESPACE.into(),
        workflow_id: "workflow-id".into(),
        run_id: RUN_ID.into(),
        activity_id: "activity-id".into(),
        ..Default::default()
    };
    handler
        .record_activity_task_heartbeat_by_id(Request::new(request))
        .await
        .unwrap();
    let sent = lock(&history.requests).heartbeat.pop().unwrap();
    let expected = Task {
        attempt: 1,
        ..task()
    };
    assert_eq!(decode(&sent.heartbeat_request.unwrap().task_token), expected);

    let request = RespondActivityTaskCompletedByIdRequest {
        namespace: NAMESPACE.into(),
        run_id: RUN_ID.into(),
        activity_id: "activity-id".into(),
        ..Default::default()
    };
    handler
        .respond_activity_task_completed_by_id(Request::new(request))
        .await
        .unwrap();
    let sent = lock(&history.requests).activity_completed.pop().unwrap();
    let sent = decode(&sent.complete_request.unwrap().task_token);
    assert_eq!((&*sent.workflow_id, sent.attempt), ("", 0));
    let component = ChasmComponentRef::decode(sent.component_ref).unwrap();
    let expected = ChasmComponentRef {
        namespace_id: namespace_id(),
        business_id: "activity-id".into(),
        run_id: RUN_ID.into(),
        archetype_id: farm::fingerprint32(b"activity.activity"),
        ..Default::default()
    };
    assert_eq!(component, expected);
}

#[tokio::test]
async fn rejects_invalid_activities() {
    let (handler, history) = handler(&[(STANDALONE, Value::from(false))]);
    let send = |request| handler.respond_activity_task_completed(Request::new(request));
    let with_token = |task_token: Bytes| RespondActivityTaskCompletedRequest {
        task_token,
        ..Default::default()
    };
    let result = send(with_token(Bytes::from_static(&[0xff])));
    assert_invalid(result.await, "Error deserializing task token.");
    let result = send(with_token(Bytes::new()));
    assert_invalid(result.await, "NamespaceID is empty.");
    let result = send(RespondActivityTaskCompletedRequest {
        identity: "i".repeat(1001),
        ..with_token(token(&task()))
    });
    assert_invalid(result.await, "Identity length exceeds limit.");
    let standalone = Task {
        component_ref: Bytes::from_static(b"component"),
        ..task()
    };
    let error = ServiceError::from(send(with_token(token(&standalone))).await.unwrap_err());
    assert_eq!(*error.kind(), ErrorKind::Unimplemented);
    assert_eq!(error.message(), "Standalone activity is disabled");

    let valid = RespondActivityTaskCompletedByIdRequest {
        namespace: NAMESPACE.into(),
        workflow_id: "workflow-id".into(),
        activity_id: "activity-id".into(),
        ..Default::default()
    };
    let send = |request| handler.respond_activity_task_completed_by_id(Request::new(request));
    let result = send(RespondActivityTaskCompletedByIdRequest {
        activity_id: String::new(),
        ..valid.clone()
    });
    assert_invalid(result.await, "ActivityId is not set on request.");
    let result = send(RespondActivityTaskCompletedByIdRequest {
        workflow_id: String::new(),
        ..valid.clone()
    });
    assert_invalid(result.await, "WorkflowId is not set on request.");
    let result = send(RespondActivityTaskCompletedByIdRequest {
        identity: "i".repeat(1001),
        ..valid
    });
    assert_invalid(result.await, "Identity length exceeds limit.");

    let failed = RespondActivityTaskFailedRequest {
        task_token: token(&task()),
        failure: Some(Failure::default()),
        ..Default::default()
    };
    let result = handler.respond_activity_task_failed(Request::new(failed));
    assert_invalid(result.await, "Failure must have ApplicationFailureInfo.");
    assert!(lock(&history.requests).metadata.is_empty());
}

#[tokio::test]
async fn fails_activities_with_large_payloads() {
    let (handler, history) = small_limits();
    let token = token(&task());
    let check = |message: &str| {
        let sent = sent_failure(&history);
        assert_eq!((&*sent.identity, &sent.task_token), ("worker", &token));
        let failure = sent.failure.unwrap();
        assert_eq!(failure.message, message);
        let Some(FailureInfo::ServerFailureInfo(info)) = failure.failure_info else {
            panic!("not a server failure: {failure:?}");
        };
        assert!(info.non_retryable);
    };

    let heartbeat = RecordActivityTaskHeartbeatRequest {
        task_token: token.clone(),
        details: payloads(100),
        identity: "worker".into(),
        ..Default::default()
    };
    let response = handler.record_activity_task_heartbeat(Request::new(heartbeat));
    let response = response.await.unwrap().into_inner();
    assert!(response.cancel_requested && !response.activity_paused);
    check("Heartbeat details exceed size limit.");

    let completed = RespondActivityTaskCompletedRequest {
        task_token: token.clone(),
        result: payloads(100),
        identity: "worker".into(),
        ..Default::default()
    };
    let response = handler.respond_activity_task_completed(Request::new(completed));
    response.await.unwrap();
    check("Complete result exceeds size limit.");

    let canceled = RespondActivityTaskCanceledRequest {
        task_token: token.clone(),
        details: payloads(100),
        identity: "worker".into(),
        ..Default::default()
    };
    let response = handler.respond_activity_task_canceled(Request::new(canceled));
    response.await.unwrap();
    check("Cancel details exceed size limit.");
}

#[tokio::test]
async fn shortens_large_failures() {
    let (handler, history) = small_limits();
    let failed = RespondActivityTaskFailedRequest {
        task_token: token(&task()),
        failure: Some(application_failure(&"m".repeat(200))),
        last_heartbeat_details: payloads(100),
        ..Default::default()
    };
    let response = handler.respond_activity_task_failed(Request::new(failed));
    let failures = response.await.unwrap().into_inner().failures;
    let messages: Vec<_> = failures.iter().map(|f| &*f.message).collect();
    assert_eq!(
        messages,
        [
            "Heartbeat details exceed size limit.",
            "Failure exceeds size limit."
        ]
    );
    let sent = sent_failure(&history);
    assert_eq!(sent.last_heartbeat_details, None);
    assert_eq!(sent.failure.as_ref(), failures.last());
    let cause = sent.failure.unwrap().cause.unwrap();
    assert!((1..50).contains(&cause.message.len()), "{cause:?}");
    assert!(cause.message.bytes().all(|b| b == b'm'));
}
