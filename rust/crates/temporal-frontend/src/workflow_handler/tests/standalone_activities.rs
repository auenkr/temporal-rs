//! The cases of `chasm/lib/activity/validator_test.go` that the frontend decides, and what is sent on.

use prost::Message;
use prost_types::{Duration, FieldMask};
use temporal_proto::temporal::{
    api::{
        common::v1::{ActivityType, Callback, OnConflictOptions, RetryPolicy},
        enums::v1::{ActivityIdConflictPolicy, ActivityIdReusePolicy, NexusOperationWaitStage},
        sdk::v1::UserMetadata,
    },
    server::api::persistence::v1::ChasmComponentRef,
};

use super::*;

const NAMESPACE_ID: &str = "test-namespace-id";

fn seconds(seconds: i64) -> Option<Duration> {
    Some(Duration { seconds, nanos: 0 })
}

fn commands() -> Vec<(&'static str, Value)> {
    let key = keys::activity::ENABLE_STANDALONE_ACTIVITY_OPERATOR_COMMANDS.key();
    vec![(key, Value::from(true))]
}

fn start() -> StartActivityExecutionRequest {
    StartActivityExecutionRequest {
        namespace: NAMESPACE.into(),
        activity_id: "activity".into(),
        activity_type: Some(ActivityType {
            name: "type".into(),
        }),
        task_queue: Some(TaskQueue {
            name: "queue".into(),
            ..Default::default()
        }),
        start_to_close_timeout: seconds(10),
        request_eager_execution: true,
        ..Default::default()
    }
}

/// What the history service gets for a request.
async fn sent(request: StartActivityExecutionRequest) -> StartActivityExecutionRequest {
    let (handler, standalone) = standalone_handler(&[]);
    let response = handler
        .start_activity_execution(Request::new(request))
        .await
        .unwrap();
    assert_eq!(response.into_inner().run_id, "run");
    let mut requests = lock(&standalone.requests);
    let request = requests.start.remove(0);
    assert_eq!(request.namespace_id, NAMESPACE_ID);
    request.frontend_request.unwrap()
}

#[tokio::test]
async fn fills_in_defaults_of_starts() {
    let request = sent(start()).await;
    assert!(uuid::Uuid::parse_str(&request.request_id).is_ok());
    assert_eq!(
        request.id_reuse_policy(),
        ActivityIdReusePolicy::AllowDuplicate
    );
    assert_eq!(request.id_conflict_policy(), ActivityIdConflictPolicy::Fail);
    assert!(request.request_eager_execution);
    assert_eq!(request.schedule_to_close_timeout, seconds(0));
    assert_eq!(request.schedule_to_start_timeout, seconds(0));
    assert_eq!(request.start_to_close_timeout, seconds(10));
    assert_eq!(request.heartbeat_timeout, seconds(0));
    let policy = request.retry_policy.unwrap();
    assert_eq!(policy.initial_interval, seconds(1));
    assert_eq!(policy.maximum_interval, seconds(100));
    assert_eq!(policy.backoff_coefficient, 2.0);
}

#[tokio::test]
async fn limits_timeouts() {
    let request = sent(StartActivityExecutionRequest {
        schedule_to_close_timeout: seconds(5),
        heartbeat_timeout: seconds(20),
        ..start()
    })
    .await;
    assert_eq!(request.schedule_to_start_timeout, seconds(5));
    assert_eq!(request.start_to_close_timeout, seconds(5));
    assert_eq!(request.heartbeat_timeout, seconds(5));
}

#[tokio::test]
async fn delayed_activities_do_not_start_eagerly() {
    let request = sent(StartActivityExecutionRequest {
        start_delay: seconds(1),
        ..start()
    })
    .await;
    assert!(!request.request_eager_execution);
}

#[tokio::test]
async fn rejects_invalid_starts() {
    type Change = fn(&mut StartActivityExecutionRequest);
    let cases: [(Change, &str); 14] = [
        (|r| r.activity_id.clear(), "activityId is not set"),
        (|r| r.activity_type = None, "activityType is not set"),
        (|r| r.task_queue = None, "taskQueue is not set"),
        (
            |r| r.activity_id = "a".repeat(1001),
            "activityId exceeds length limit. Length=1001 Limit=1000",
        ),
        (
            |r| r.identity = "a".repeat(1001),
            "identity exceeds length limit. Length=1001 Limit=1000",
        ),
        (
            |r| r.start_to_close_timeout = None,
            "a valid StartToCloseTimeout or ScheduleToCloseTimeout must be set on the activity. ActivityId=activity ActivityType=type",
        ),
        (
            |r| r.heartbeat_timeout = seconds(-1),
            "invalid HeartbeatTimeout: negative duration",
        ),
        (
            |r| r.start_delay = seconds(-1),
            "invalid StartDelay: negative duration",
        ),
        (
            |r| {
                r.retry_policy = Some(RetryPolicy {
                    backoff_coefficient: 0.5,
                    ..Default::default()
                });
            },
            "BackoffCoefficient cannot be less than 1 on retry policy.",
        ),
        (
            |r| {
                r.priority = Some(Priority {
                    priority_key: -1,
                    ..Default::default()
                });
            },
            "invalid priorities: priority key can't be negative",
        ),
        (
            |r| {
                r.user_metadata = Some(UserMetadata {
                    summary: Some(Payload {
                        data: vec![0; 400].into(),
                        ..Default::default()
                    }),
                    details: None,
                });
            },
            "user_metadata.summary exceeds size limit. Length=403 Limit=400",
        ),
        (
            |r| r.completion_callbacks = vec![Callback::default()],
            "completion callbacks are not enabled for this namespace",
        ),
        (
            |r| {
                r.on_conflict_options = Some(OnConflictOptions {
                    attach_completion_callbacks: true,
                    ..Default::default()
                });
            },
            "on_conflict_options: attach_completion_callbacks requires attach_request_id to be set",
        ),
        (
            |r| {
                r.on_conflict_options = Some(OnConflictOptions {
                    attach_request_id: true,
                    ..Default::default()
                });
            },
            "on_conflict_options: attach_request_id requires at least one completion callback or link",
        ),
    ];
    let (handler, standalone) = standalone_handler(&[]);
    for (change, message) in cases {
        let mut request = start();
        change(&mut request);
        let result = handler.start_activity_execution(Request::new(request));
        assert_invalid(result.await, message);
    }
    assert!(lock(&standalone.requests).start.is_empty());
}

#[tokio::test]
async fn reads_activities() {
    let (handler, standalone) = standalone_handler(&[]);
    let describe = DescribeActivityExecutionRequest {
        namespace: NAMESPACE.into(),
        activity_id: "activity".into(),
        ..Default::default()
    };
    let result = handler
        .describe_activity_execution(Request::new(describe.clone()))
        .await;
    assert_eq!(result.unwrap().into_inner().run_id, "run");
    let result = handler.describe_activity_execution(Request::new(
        DescribeActivityExecutionRequest {
            long_poll_token: vec![1].into(),
            ..describe.clone()
        },
    ));
    assert_invalid(
        result.await,
        "run id is required when long poll token is provided",
    );
    assert_eq!(
        lock(&standalone.requests).describe[0].frontend_request,
        Some(describe)
    );

    let poll = PollActivityExecutionRequest {
        namespace: NAMESPACE.into(),
        activity_id: "activity".into(),
        ..Default::default()
    };
    let result = handler
        .poll_activity_execution(Request::new(poll.clone()))
        .await;
    assert_eq!(result.unwrap().into_inner().run_id, "run");
    let result = handler.poll_activity_execution(Request::new(PollActivityExecutionRequest {
        run_id: "bad".into(),
        ..poll
    }));
    assert_invalid(result.await, "invalid run id: must be a valid UUID");
    assert_eq!(lock(&standalone.requests).poll.len(), 1);
}

#[tokio::test]
async fn commands_must_be_enabled_without_a_workflow() {
    let message = "Standalone activity operator commands are disabled";
    let pause = PauseActivityExecutionRequest {
        namespace: NAMESPACE.into(),
        activity_id: "activity".into(),
        ..Default::default()
    };
    let (handler, standalone) = standalone_handler(&[]);
    let result = handler.pause_activity_execution(Request::new(pause.clone()));
    assert_error(result.await, &ErrorKind::Unimplemented, message);
    let of_workflow = PauseActivityExecutionRequest {
        workflow_id: "workflow".into(),
        ..pause.clone()
    };
    handler
        .pause_activity_execution(Request::new(of_workflow))
        .await
        .unwrap();
    assert_eq!(lock(&standalone.requests).pause.len(), 1);

    let (handler, standalone) = standalone_handler(&commands());
    handler
        .pause_activity_execution(Request::new(pause))
        .await
        .unwrap();
    let requests = lock(&standalone.requests);
    let request = requests.pause[0].frontend_request.as_ref().unwrap();
    assert!(uuid::Uuid::parse_str(&request.request_id).is_ok());
}

#[tokio::test]
async fn checks_jitter() {
    let (handler, standalone) = standalone_handler(&commands());
    for (jitter, valid) in [(seconds(1), true), (seconds(-1), false)] {
        let unpause = handler.unpause_activity_execution(Request::new(
            UnpauseActivityExecutionRequest {
                namespace: NAMESPACE.into(),
                activity_id: "activity".into(),
                jitter,
                ..Default::default()
            },
        ));
        let reset =
            handler.reset_activity_execution(Request::new(ResetActivityExecutionRequest {
                namespace: NAMESPACE.into(),
                activity_id: "activity".into(),
                jitter,
                ..Default::default()
            }));
        let (unpause, reset) = (unpause.await, reset.await);
        if valid {
            unpause.unwrap();
            reset.unwrap();
        } else {
            assert_invalid(unpause, "invalid jitter: negative duration");
            assert_invalid(reset, "invalid jitter: negative duration");
        }
    }
    let requests = lock(&standalone.requests);
    assert_eq!((requests.unpause.len(), requests.reset.len()), (1, 1));
}

fn update(paths: &[&str], options: ActivityOptions) -> UpdateActivityExecutionOptionsRequest {
    UpdateActivityExecutionOptionsRequest {
        namespace: NAMESPACE.into(),
        activity_id: "activity".into(),
        activity_options: Some(options),
        update_mask: Some(FieldMask {
            paths: paths.iter().map(|path| (*path).to_owned()).collect(),
        }),
        ..Default::default()
    }
}

#[tokio::test]
async fn updates_options() {
    let (handler, standalone) = standalone_handler(&commands());
    let options = ActivityOptions {
        // Not in the mask, so it is not checked.
        heartbeat_timeout: seconds(-1),
        ..Default::default()
    };
    let response = handler
        .update_activity_execution_options(Request::new(update(&["retry_policy"], options)))
        .await
        .unwrap();
    assert!(response.into_inner().activity_options.is_some());
    let requests = lock(&standalone.requests);
    let request = requests.options[0].frontend_request.as_ref().unwrap();
    let options = request.activity_options.as_ref().unwrap();
    let policy = options.retry_policy.as_ref().unwrap();
    assert_eq!(policy.initial_interval, seconds(1));
}

#[tokio::test]
async fn rejects_invalid_updates_of_options() {
    let default = ActivityOptions::default;
    let cases = [
        (
            UpdateActivityExecutionOptionsRequest {
                restore_original: true,
                ..update(&["priority"], default())
            },
            "Both UpdateMask and RestoreOriginal are provided",
        ),
        (
            UpdateActivityExecutionOptionsRequest {
                activity_options: None,
                ..update(&["priority"], default())
            },
            "ActivityOptions are not provided",
        ),
        (
            UpdateActivityExecutionOptionsRequest {
                update_mask: None,
                ..update(&[], default())
            },
            "UpdateMask is not provided",
        ),
        (
            update(&[], default()),
            "UpdateMask must specify at least one path",
        ),
        (
            update(&["task_queue"], default()),
            "unsupported update_mask path: \"task_queue\"",
        ),
        (
            update(&["task_queue.name"], default()),
            "taskQueue is not set",
        ),
        (
            update(
                &["heartbeat_timeout"],
                ActivityOptions {
                    heartbeat_timeout: seconds(-1),
                    ..default()
                },
            ),
            "invalid HeartbeatTimeout: negative duration",
        ),
        (
            update(&["retry_policy.backoff_coefficient"], default()),
            "BackoffCoefficient cannot be less than 1 on retry policy.",
        ),
        (
            update(
                &["priority.fairness_weight"],
                ActivityOptions {
                    priority: Some(Priority {
                        priority_key: -1,
                        fairness_weight: -1.0,
                        ..Default::default()
                    }),
                    ..default()
                },
            ),
            "must be greater than zero",
        ),
    ];
    let (handler, standalone) = standalone_handler(&commands());
    for (request, message) in cases {
        let result = handler.update_activity_execution_options(Request::new(request));
        assert_invalid(result.await, message);
    }
    assert!(lock(&standalone.requests).options.is_empty());
}

fn nexus_enabled() -> Vec<(&'static str, Value)> {
    vec![
        (keys::nexus_operation::ENABLED.key(), Value::from(true)),
        (keys::ENABLE_CHASM.key(), Value::from(true)),
    ]
}

fn token(namespace_id: &str) -> prost::bytes::Bytes {
    let reference = ChasmComponentRef {
        namespace_id: namespace_id.into(),
        business_id: "operation".into(),
        ..Default::default()
    };
    reference.encode_to_vec().into()
}

#[tokio::test]
async fn describes_nexus_operations() {
    let (handler, standalone) = standalone_handler(&nexus_enabled());
    for (token, run_id, error) in [
        (Default::default(), "", None),
        (token(NAMESPACE_ID), RUN_ID, None),
        (
            token(NAMESPACE_ID),
            "",
            Some("run_id is required when long_poll_token is provided"),
        ),
        (
            token("other"),
            RUN_ID,
            Some("long poll token does not match execution"),
        ),
        (vec![1].into(), RUN_ID, Some("invalid long poll token")),
    ] {
        let result = handler
            .describe_nexus_operation_execution(Request::new(
                DescribeNexusOperationExecutionRequest {
                    namespace: NAMESPACE.into(),
                    operation_id: "operation".into(),
                    run_id: run_id.into(),
                    long_poll_token: token,
                    ..Default::default()
                },
            ))
            .await;
        match error {
            Some(message) => assert_invalid(result, message),
            None => assert_eq!(result.unwrap().into_inner().run_id, "run"),
        }
    }
    assert_eq!(lock(&standalone.requests).describe_nexus.len(), 2);
}

#[tokio::test]
async fn polls_nexus_operations_until_they_close() {
    let (handler, standalone) = standalone_handler(&nexus_enabled());
    let request = |wait_stage| PollNexusOperationExecutionRequest {
        namespace: NAMESPACE.into(),
        operation_id: "operation".into(),
        wait_stage,
        ..Default::default()
    };
    handler
        .poll_nexus_operation_execution(Request::new(request(0)))
        .await
        .unwrap();
    let result = handler.poll_nexus_operation_execution(Request::new(request(9)));
    assert_invalid(result.await, "unsupported wait_stage: 9");
    let requests = lock(&standalone.requests);
    let sent = requests.poll_nexus[0].frontend_request.as_ref().unwrap();
    assert_eq!(sent.wait_stage(), NexusOperationWaitStage::Closed);
}
