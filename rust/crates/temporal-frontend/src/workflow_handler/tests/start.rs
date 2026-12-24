use prost_types::Duration;
use temporal_proto::temporal::api::{
    common::v1::{Callback, RetryPolicy, TimeSkippingStatePropagation, callback},
    nexus::v1::PropagatedSerializationContext,
    workflow::v1::OnConflictOptions,
};

use super::*;

fn seconds(seconds: i64) -> Option<Duration> {
    Some(Duration { seconds, nanos: 0 })
}

fn request() -> StartWorkflowExecutionRequest {
    StartWorkflowExecutionRequest {
        namespace: NAMESPACE.into(),
        workflow_id: "workflow-id".into(),
        workflow_type: Some(WorkflowType {
            name: "workflow-type".into(),
        }),
        task_queue: Some(TaskQueue {
            name: "task-queue".into(),
            ..Default::default()
        }),
        workflow_execution_timeout: seconds(1),
        workflow_run_timeout: seconds(1),
        workflow_task_timeout: seconds(1),
        retry_policy: Some(RetryPolicy {
            initial_interval: seconds(1),
            backoff_coefficient: 2.0,
            maximum_interval: seconds(2),
            maximum_attempts: 1,
            ..Default::default()
        }),
        request_id: "request-id".into(),
        ..Default::default()
    }
}

fn event_link(run_id: &str) -> Link {
    Link {
        variant: Some(link::Variant::WorkflowEvent(link::WorkflowEvent {
            namespace: "dont-care".into(),
            workflow_id: "dont-care".into(),
            run_id: run_id.into(),
            ..Default::default()
        })),
    }
}

pub fn nexus_callback(links: Vec<Link>) -> Callback {
    Callback {
        variant: Some(callback::Variant::Nexus(callback::Nexus {
            url: "https://localhost/nexus-callback".into(),
            ..Default::default()
        })),
        links,
    }
}

pub fn allow_all_addresses() -> (&'static str, Value) {
    let rule = [
        ("Pattern".to_owned(), Value::from("*")),
        ("AllowInsecure".to_owned(), Value::from(true)),
    ];
    let rule = Value::Map(rule.into_iter().collect());
    let key = keys::callback::ALLOWED_ADDRESSES.key();
    (key, Value::List(vec![rule]))
}

#[tokio::test]
async fn rejects_invalid_requests() {
    type Change = fn(&mut StartWorkflowExecutionRequest);
    let cases: [(Change, &str); 20] = [
        (
            |r| r.workflow_id.clear(),
            "WorkflowId is not set on request.",
        ),
        (
            |r| r.workflow_type.as_mut().unwrap().name.clear(),
            "WorkflowType is not set on request.",
        ),
        (
            |r| r.workflow_type.as_mut().unwrap().name = "t".repeat(1001),
            "WorkflowType length exceeds limit.",
        ),
        (
            |r| r.task_queue.as_mut().unwrap().name.clear(),
            "missing task queue name",
        ),
        (
            |r| r.workflow_execution_timeout = seconds(-1),
            "An invalid WorkflowExecutionTimeoutSeconds is set on request. cause: negative duration",
        ),
        (
            |r| r.workflow_run_timeout = seconds(-1),
            "An invalid WorkflowRunTimeoutSeconds is set on request. cause: negative duration",
        ),
        (
            |r| r.workflow_task_timeout = seconds(-1),
            "An invalid WorkflowTaskTimeoutSeconds is set on request. cause: negative duration",
        ),
        (
            |r| {
                r.cron_schedule = "dummy-cron-schedule".into();
                r.workflow_start_delay = seconds(10);
            },
            "CronSchedule and WorkflowStartDelay may not be used together.",
        ),
        (
            |r| r.cron_schedule = "dummy-cron-schedule".into(),
            "invalid CronSchedule.",
        ),
        (
            |r| r.workflow_start_delay = seconds(-10),
            "An invalid WorkflowStartDelaySeconds is set on request. cause: negative duration",
        ),
        (
            |r| r.request_id = "r".repeat(1001),
            "RequestId length exceeds limit.",
        ),
        (
            |r| {
                #[allow(deprecated)]
                r.set_workflow_id_reuse_policy(WorkflowIdReusePolicy::TerminateIfRunning);
                r.set_workflow_id_conflict_policy(WorkflowIdConflictPolicy::Fail);
            },
            "Invalid WorkflowIDReusePolicy: WORKFLOW_ID_REUSE_POLICY_TERMINATE_IF_RUNNING cannot be used together with a WorkflowIDConflictPolicy",
        ),
        (
            |r| {
                r.set_workflow_id_reuse_policy(WorkflowIdReusePolicy::RejectDuplicate);
                r.set_workflow_id_conflict_policy(WorkflowIdConflictPolicy::TerminateExisting);
            },
            "Invalid WorkflowIDReusePolicy: WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE cannot be used together with WorkflowIdConflictPolicy WORKFLOW_ID_CONFLICT_POLICY_TERMINATE_EXISTING",
        ),
        (
            |r| {
                r.on_conflict_options = Some(OnConflictOptions {
                    attach_completion_callbacks: true,
                    ..Default::default()
                });
            },
            "attaching request ID is required for attaching completion callbacks",
        ),
        (
            |r| {
                r.priority = Some(Priority {
                    priority_key: -1,
                    ..Default::default()
                });
            },
            "priority key can't be negative",
        ),
        (
            |r| r.links = (0..11).map(|_| event_link(RUN_ID)).collect(),
            "cannot attach more than 10 links per request, got 11",
        ),
        (
            |r| r.links = vec![Link::default()],
            "unsupported link variant",
        ),
        (
            |r| {
                let event = link::WorkflowEvent::default();
                let variant = Some(link::Variant::WorkflowEvent(event));
                r.completion_callbacks = vec![nexus_callback(vec![Link { variant }])];
            },
            "workflow event link must not have an empty namespace field",
        ),
        // Nine links, because one is also on the callback, and two on the callback.
        (
            |r| {
                r.links = (0..10).map(|i| event_link(&format!("run-{i}"))).collect();
                let links = vec![event_link("other"), event_link("run-0")];
                r.completion_callbacks = vec![nexus_callback(links)];
            },
            "cannot attach more than 10 links per request, got 11",
        ),
        (
            |r| {
                r.completion_callbacks = vec![Callback {
                    variant: Some(callback::Variant::NexusHandler(Default::default())),
                    ..Default::default()
                }];
            },
            "nexusHandler callbacks are not enabled for this execution type",
        ),
    ];
    let (handler, history) = handler(&[allow_all_addresses()]);
    for (change, message) in cases {
        let mut request = request();
        change(&mut request);
        let result = handler.start_workflow_execution(Request::new(request));
        assert_invalid(result.await, message);
    }
    let mut request = request();
    request.links = vec![large_link(4000)];
    let result = handler.start_workflow_execution(Request::new(request));
    assert_link_too_large(result.await);
    assert!(lock(&history.requests).start.is_empty());
}

#[tokio::test]
async fn limits_the_nexus_serialization_context() {
    let settings = [(keys::MAX_ID_LENGTH_LIMIT.key(), Value::from(64))];
    let (handler, _) = handler(&settings);
    let send = |[endpoint, service, operation]: [usize; 3]| {
        handler.start_workflow_execution(Request::new(StartWorkflowExecutionRequest {
            propagated_nexus_serialization_context: Some(PropagatedSerializationContext {
                endpoint: "x".repeat(endpoint),
                service: "x".repeat(service),
                operation: "x".repeat(operation),
            }),
            ..request()
        }))
    };
    send([64, 64, 64]).await.unwrap();
    for (lengths, field) in [
        ([65, 0, 0], "endpoint"),
        ([0, 65, 0], "service"),
        ([0, 0, 65], "operation"),
    ] {
        let expected =
            format!("Nexus serialization context {field} field too long (max 64 characters).");
        assert_invalid(send(lengths).await, &expected);
    }
}

#[tokio::test]
async fn needs_a_namespace() {
    let (handler, _) = handler(&[]);
    let start = |namespace: &str| {
        handler.start_workflow_execution(Request::new(StartWorkflowExecutionRequest {
            namespace: namespace.into(),
            ..request()
        }))
    };
    assert_invalid(start("").await, "Namespace is empty.");
    let error = ServiceError::from(start("unknown").await.unwrap_err());
    assert!(matches!(error.kind(), ErrorKind::NamespaceNotFound(_)));
}

#[tokio::test]
async fn starts_with_defaults() {
    let (handler, history) = handler(&[allow_all_addresses()]);
    let link = event_link(RUN_ID);
    let request = StartWorkflowExecutionRequest {
        retry_policy: Some(RetryPolicy::default()),
        request_id: String::new(),
        links: vec![link.clone(), event_link("other")],
        completion_callbacks: vec![nexus_callback(vec![link])],
        last_completion_result: Some(Payloads::default()),
        ..request()
    };
    let result = handler.start_workflow_execution(Request::new(request));
    let response = result.await.unwrap().into_inner();
    let expected = StartWorkflowExecutionResponse {
        run_id: "run".into(),
        first_execution_run_id: "first".into(),
        started: true,
        status: WorkflowExecutionStatus::Running.into(),
        link: Some(large_link(1)),
        eager_workflow_task: None,
    };
    assert_eq!(response, expected);

    let sent = lock(&history.requests).start.pop().unwrap();
    assert_eq!(sent.namespace_id, "test-namespace-id");
    assert_eq!(sent.attempt, 1);
    assert_eq!(sent.last_completion_result, Some(Payloads::default()));
    assert!(sent.workflow_execution_expiration_time.is_some());
    let start = sent.start_request.unwrap();
    assert_eq!(start.last_completion_result, None);
    assert!(uuid::Uuid::parse_str(&start.request_id).is_ok());
    assert_eq!(start.links, [event_link("other")]);
    let reuse = start.workflow_id_reuse_policy();
    assert_eq!(reuse, WorkflowIdReusePolicy::AllowDuplicate);
    let conflict = start.workflow_id_conflict_policy();
    assert_eq!(conflict, WorkflowIdConflictPolicy::Fail);
    let policy = RetryPolicy {
        backoff_coefficient: 2.0,
        initial_interval: seconds(1),
        maximum_interval: seconds(100),
        ..Default::default()
    };
    assert_eq!(start.retry_policy, Some(policy));
}

#[tokio::test]
async fn does_not_add_a_retry_policy() {
    let (handler, history) = handler(&[]);
    let result = handler.start_workflow_execution(Request::new(StartWorkflowExecutionRequest {
        retry_policy: None,
        ..request()
    }));
    result.await.unwrap();
    let sent = lock(&history.requests).start.pop().unwrap();
    assert_eq!(sent.start_request.unwrap().retry_policy, None);
}

#[tokio::test]
async fn checks_time_skipping() {
    let request = || {
        Request::new(StartWorkflowExecutionRequest {
            time_skipping_config: Some(TimeSkippingConfig {
                enabled: true,
                ..Default::default()
            }),
            ..request()
        })
    };
    let (disabled, _) = handler(&[]);
    assert_no_time_skipping(disabled.start_workflow_execution(request()).await);
    let setting = keys::WORKFLOW_TIME_SKIPPING_ENABLED.key();
    let (enabled, history) = handler(&[(setting, Value::from(true))]);
    enabled.start_workflow_execution(request()).await.unwrap();
    let sent = lock(&history.requests).start.pop().unwrap();
    let config = sent.start_request.unwrap().time_skipping_config;
    assert!(config.unwrap().enabled);
}

#[tokio::test]
async fn only_services_propagate_skipped_time() {
    let (handler, _) = handler(&[]);
    let send = |principal: Option<(&'static str, &'static str)>| {
        let mut request = Request::new(StartWorkflowExecutionRequest {
            time_skipping_state_propagation: Some(TimeSkippingStatePropagation::default()),
            ..request()
        });
        if let Some((kind, name)) = principal {
            headers::set(request.metadata_mut(), headers::PRINCIPAL_TYPE, kind);
            headers::set(request.metadata_mut(), headers::PRINCIPAL_NAME, name);
        }
        handler.start_workflow_execution(request)
    };
    send(None).await.unwrap();
    send(Some(("temporal", "internal"))).await.unwrap();
    for principal in [("jwt", "internal"), ("temporal", "user")] {
        let error = ServiceError::from(send(Some(principal)).await.unwrap_err());
        assert!(matches!(error.kind(), ErrorKind::PermissionDenied(_)));
        let expected =
            "Time skipping state propagation is reserved for internal Temporal services.";
        assert_eq!(error.message(), expected);
    }
}
