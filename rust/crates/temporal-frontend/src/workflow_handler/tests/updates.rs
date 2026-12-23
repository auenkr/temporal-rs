use prost_types::{Duration, FieldMask};
use temporal_proto::temporal::api::{
    common::v1::callback,
    enums::v1::UpdateWorkflowExecutionLifecycleStage as Stage,
    nexus::v1::PropagatedSerializationContext,
    update::v1::{Input, Meta, Request as Update, UpdateRef, WaitPolicy},
    workflowservice::v1::{
        execute_multi_operation_request::{Operation, operation::Operation as Variant},
        execute_multi_operation_response::response::Response as ResponseVariant,
    },
};

use super::*;

fn start() -> StartWorkflowExecutionRequest {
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
        ..Default::default()
    }
}

fn update() -> UpdateWorkflowExecutionRequest {
    UpdateWorkflowExecutionRequest {
        namespace: NAMESPACE.into(),
        workflow_execution: execution(""),
        request: Some(Update {
            meta: Some(Meta {
                update_id: "update-id".into(),
                ..Default::default()
            }),
            input: Some(Input {
                name: "name".into(),
                ..Default::default()
            }),
            ..Default::default()
        }),
        ..Default::default()
    }
}

#[tokio::test]
async fn rejects_invalid_updates() {
    type Change = fn(&mut Update);
    let cases: [(Change, &str); 6] = [
        (|u| u.meta = None, "Update meta is not set on request."),
        (
            |u| u.meta.as_mut().unwrap().update_id = "u".repeat(1001),
            "UpdateId length exceeds limit.",
        ),
        (|u| u.input = None, "Update input is not set on request."),
        (
            |u| u.input.as_mut().unwrap().name.clear(),
            "Update name is not set on request.",
        ),
        (
            |u| u.links = (0..11).map(|_| large_link(1)).collect(),
            "cannot attach more than 10 links per request, got 11",
        ),
        (
            |u| u.completion_callbacks = vec![Default::default()],
            "unknown callback variant: <nil>",
        ),
    ];
    let (handler, history) = handler(&[]);
    for (change, message) in cases {
        let mut request = update();
        change(request.request.as_mut().unwrap());
        let result = handler.update_workflow_execution(Request::new(request));
        let error = ServiceError::from(result.await.unwrap_err());
        assert_eq!(error.message(), message);
    }
    let request = UpdateWorkflowExecutionRequest {
        workflow_execution: None,
        ..update()
    };
    let result = handler.update_workflow_execution(Request::new(request));
    assert_invalid(result.await, "Execution is not set on request.");
    assert!(lock(&history.requests).update.is_empty());
}

#[tokio::test]
async fn updates_with_defaults() {
    let (handler, history) = handler(&[]);
    let mut request = update();
    let meta = request.request.as_mut().unwrap().meta.as_mut();
    meta.unwrap().update_id.clear();
    let result = handler.update_workflow_execution(Request::new(request));
    assert_eq!(result.await.unwrap().into_inner(), updated());
    let sent = lock(&history.requests).update.pop().unwrap();
    assert_eq!(sent.namespace_id, "test-namespace-id");
    let sent = sent.request.unwrap();
    let id = sent.request.unwrap().meta.unwrap().update_id;
    assert!(uuid::Uuid::parse_str(&id).is_ok());
    // Go waits for completion unless the request says otherwise.
    let stage = sent.wait_policy.unwrap().lifecycle_stage();
    assert_eq!(stage, Stage::Completed);
}

#[tokio::test]
async fn updates_can_be_disabled() {
    let api = keys::FRONTEND_ENABLE_UPDATE_WORKFLOW_EXECUTION.key();
    let asynchronous = keys::FRONTEND_ENABLE_UPDATE_WORKFLOW_EXECUTION_ASYNC_ACCEPTED.key();
    for (setting, stage, message) in [
        (
            Some(api),
            Stage::Completed,
            "UpdateWorkflowExecution operation is disabled on this namespace.",
        ),
        (
            Some(asynchronous),
            Stage::Accepted,
            "UpdateWorkflowExecution issued asynchronously and waiting on update accepted is disabled on this namespace.",
        ),
        (
            None,
            Stage::Admitted,
            "UpdateWorkflowExecution issued asynchronously and waiting on update admitted is not supported.",
        ),
    ] {
        let settings: Vec<_> = setting
            .map(|key| (key, Value::from(false)))
            .into_iter()
            .collect();
        let (handler, _) = handler(&settings);
        let request = UpdateWorkflowExecutionRequest {
            wait_policy: Some(WaitPolicy {
                lifecycle_stage: stage.into(),
            }),
            ..update()
        };
        let result = handler.update_workflow_execution(Request::new(request));
        let error = ServiceError::from(result.await.unwrap_err());
        assert!(matches!(error.kind(), ErrorKind::PermissionDenied(_)));
        assert_eq!(error.message(), message);
    }
}

#[tokio::test]
async fn polls_for_updates_within_a_limit() {
    let (handler, history) = handler(&[]);
    let mut request = PollWorkflowExecutionUpdateRequest {
        namespace: NAMESPACE.into(),
        ..Default::default()
    };
    let result = handler.poll_workflow_execution_update(Request::new(request.clone()));
    assert_invalid(result.await, "UpdateRef is not set on request.");
    request.update_ref = Some(UpdateRef::default());
    let result = handler.poll_workflow_execution_update(Request::new(request));
    result.await.unwrap();
    let requests = lock(&history.requests);
    let sent = requests.poll_update[0].request.as_ref().unwrap();
    assert_eq!(sent.wait_policy, Some(WaitPolicy::default()));
    let timeout = requests.metadata[0].get("grpc-timeout").unwrap();
    assert_eq!(timeout, "180000m");
}

#[tokio::test]
async fn updates_options() {
    let (handler, history) = handler(&[]);
    let valid = UpdateWorkflowExecutionOptionsRequest {
        namespace: NAMESPACE.into(),
        workflow_execution: execution(""),
        update_mask: Some(FieldMask {
            paths: vec!["versioning_override".into()],
        }),
        workflow_execution_options: Some(Default::default()),
        ..Default::default()
    };
    let send = |request| handler.update_workflow_execution_options(Request::new(request));
    send(valid.clone()).await.unwrap();
    let sent = lock(&history.requests).options.pop().unwrap();
    assert_eq!(sent.namespace_id, "test-namespace-id");
    assert_eq!(sent.update_request.as_ref(), Some(&valid));

    type Change = fn(&mut UpdateWorkflowExecutionOptionsRequest);
    let cases: [(Change, &str); 5] = [
        (
            |r| r.workflow_execution = None,
            "WorkflowId is not set on request.",
        ),
        (|r| r.update_mask = None, "UpdateMask is required"),
        (
            |r| r.workflow_execution_options = None,
            "WorkflowExecutionOptions is required",
        ),
        (
            |r| r.update_mask.as_mut().unwrap().paths = vec!["foo".into()],
            "error parsing UpdateMask: proto: invalid path \"foo\" for message \"temporal.api.workflow.v1.WorkflowExecutionOptions\"",
        ),
        (
            |r| {
                let options = r.workflow_execution_options.as_mut().unwrap();
                options.priority = Some(Priority {
                    priority_key: -1,
                    ..Default::default()
                });
            },
            "priority key can't be negative",
        ),
    ];
    for (change, message) in cases {
        let mut request = valid.clone();
        change(&mut request);
        assert_invalid(send(request).await, message);
    }
}

fn multi_operation(operations: Vec<Option<Variant>>) -> Request<ExecuteMultiOperationRequest> {
    let operations = operations.into_iter();
    Request::new(ExecuteMultiOperationRequest {
        namespace: NAMESPACE.into(),
        operations: operations
            .map(|operation| Operation { operation })
            .collect(),
        ..Default::default()
    })
}

fn update_with_start(
    start: StartWorkflowExecutionRequest,
    update: UpdateWorkflowExecutionRequest,
) -> Request<ExecuteMultiOperationRequest> {
    multi_operation(vec![
        Some(Variant::StartWorkflow(start)),
        Some(Variant::UpdateWorkflow(update)),
    ])
}

#[tokio::test]
async fn executes_only_a_start_with_an_update() {
    let (handler, _) = handler(&[]);
    let start = || Some(Variant::StartWorkflow(start()));
    let update = || Some(Variant::UpdateWorkflow(update()));
    for operations in [
        vec![],
        vec![start()],
        vec![start(), start(), start()],
        vec![None, None],
        vec![start(), start()],
        vec![update(), update()],
        vec![update(), start()],
    ] {
        let result = handler.execute_multi_operation(multi_operation(operations));
        let expected = "Operations have to be exactly [Start, Update].";
        assert_invalid(result.await, expected);
    }
}

const ABORTED: &str = "Operation was aborted.";

#[track_caller]
fn assert_operations_fail(error: Status, expected: [&str; 2]) {
    let error = ServiceError::from(error);
    assert_eq!(error.message(), "Update-with-Start could not be executed.");
    let ErrorKind::MultiOperationExecution(errors) = error.kind() else {
        panic!("{error:?}");
    };
    let messages: Vec<_> = errors.iter().flatten().map(|e| e.message()).collect();
    assert_eq!(messages, expected);
    for error in errors.iter().flatten() {
        let aborted = *error.kind() == ErrorKind::MultiOperationAborted;
        assert_eq!(aborted, error.message() == ABORTED);
    }
}

#[tokio::test]
async fn validates_both_operations() {
    type StartChange = fn(&mut StartWorkflowExecutionRequest);
    let starts: [(StartChange, &str); 5] = [
        (
            |s| s.workflow_id.clear(),
            "WorkflowId is not set on request.",
        ),
        (
            |s| s.cron_schedule = "0 */12 * * *".into(),
            "CronSchedule is not allowed.",
        ),
        (
            |s| s.request_eager_execution = true,
            "RequestEagerExecution is not supported.",
        ),
        (
            |s| {
                s.workflow_start_delay = Some(Duration {
                    seconds: 1,
                    nanos: 0,
                });
            },
            "WorkflowStartDelay is not supported.",
        ),
        (
            |s| s.namespace = "other-namespace".into(),
            "Operation namespace did not match request's namespace.",
        ),
    ];
    let (handler, history) = handler(&[]);
    for (change, message) in starts {
        let mut start = start();
        change(&mut start);
        let result = handler.execute_multi_operation(update_with_start(start, update()));
        assert_operations_fail(result.await.unwrap_err(), [message, ABORTED]);
    }

    type UpdateChange = fn(&mut UpdateWorkflowExecutionRequest);
    let updates: [(UpdateChange, &str); 5] = [
        (
            |u| u.request.as_mut().unwrap().input = None,
            "Update input is not set on request.",
        ),
        (
            |u| u.namespace = "other-namespace".into(),
            "Operation namespace did not match request's namespace.",
        ),
        (
            |u| u.first_execution_run_id = "run".into(),
            "FirstExecutionRunId is not allowed.",
        ),
        (
            |u| u.workflow_execution = execution(RUN_ID),
            "RunId is not allowed.",
        ),
        (
            |u| u.workflow_execution.as_mut().unwrap().workflow_id = "foo".into(),
            "WorkflowId is not consistent with previous operation(s).",
        ),
    ];
    for (change, message) in updates {
        let mut update = update();
        change(&mut update);
        let result = handler.execute_multi_operation(update_with_start(start(), update));
        assert_operations_fail(result.await.unwrap_err(), [ABORTED, message]);
    }
    assert!(lock(&history.requests).multi_operation.is_empty());
}

#[tokio::test]
async fn updates_with_start() {
    let (handler, history) = handler(&[]);
    let result = handler.execute_multi_operation(update_with_start(start(), update()));
    let response = result.await.unwrap().into_inner();
    let [start, update] = response.responses.try_into().unwrap();
    let Some(ResponseVariant::StartWorkflow(start)) = start.response else {
        panic!("{start:?}");
    };
    assert_eq!(start.run_id, "run");
    let expected = Some(ResponseVariant::UpdateWorkflow(updated()));
    assert_eq!(update.response, expected);
    let sent = lock(&history.requests).multi_operation.pop().unwrap();
    assert_eq!(sent.namespace_id, "test-namespace-id");
    assert_eq!(sent.workflow_id, "workflow-id");
    assert_eq!(sent.operations.len(), 2);
}

#[tokio::test]
async fn renames_the_error_of_both_operations() {
    let invalid = ServiceError::invalid_argument("invalid");
    let aborted = ServiceError::multi_operation_aborted(ABORTED);
    let errors = vec![Some(aborted), Some(invalid)];
    let error = ServiceError::multi_operation_execution("MultiOperation failed.", errors);
    let record = || testing::namespace(NAMESPACE, CURRENT);
    let (handler, _) = handler_for(record(), &[], Some(error.into()));
    let result = handler.execute_multi_operation(update_with_start(start(), update()));
    assert_operations_fail(result.await.unwrap_err(), [ABORTED, "invalid"]);

    let error = Status::unavailable("no history");
    let (handler, _) = handler_for(record(), &[], Some(error));
    let result = handler.execute_multi_operation(update_with_start(start(), update()));
    assert_eq!(result.await.unwrap_err().message(), "no history");
}

#[tokio::test]
async fn checks_time_skipping_of_both_operations() {
    let request = || {
        let start = StartWorkflowExecutionRequest {
            time_skipping_config: Some(TimeSkippingConfig {
                enabled: true,
                ..Default::default()
            }),
            ..start()
        };
        update_with_start(start, update())
    };
    let (disabled, _) = handler(&[]);
    let error = disabled.execute_multi_operation(request()).await;
    let message = "workflow time skipping is not enabled for the namespace";
    assert_operations_fail(error.unwrap_err(), [message, ABORTED]);
    let setting = keys::WORKFLOW_TIME_SKIPPING_ENABLED.key();
    let (enabled, _) = handler(&[(setting, Value::from(true))]);
    enabled.execute_multi_operation(request()).await.unwrap();
}

fn batch_link(job_id: &str) -> Link {
    let job = link::BatchJob {
        job_id: job_id.into(),
        ..Default::default()
    };
    Link {
        variant: Some(link::Variant::BatchJob(job)),
    }
}

#[tokio::test]
async fn validates_callbacks_of_updates() {
    let max_links = keys::FRONTEND_MAX_LINKS_PER_REQUEST.key();
    let settings = [super::start::allow_all_addresses(), (max_links, 1.into())];
    let (handler, history) = handler(&settings);
    let send = |links: Vec<Link>, callback_links: Vec<Link>| {
        let mut request = update();
        let update = request.request.as_mut().unwrap();
        update.links = links;
        let mut callback = super::start::nexus_callback(callback_links);
        if let Some(callback::Variant::Nexus(nexus)) = &mut callback.variant {
            let header = ("X-Request-ID".to_owned(), "value".to_owned());
            nexus.header.extend([header]);
        }
        update.completion_callbacks = vec![callback];
        handler.update_workflow_execution(Request::new(request))
    };
    let result = send(vec![batch_link("job")], vec![batch_link("job")]);
    result.await.unwrap();
    let sent = lock(&history.requests).update.pop().unwrap();
    let sent = sent.request.unwrap().request.unwrap();
    assert!(sent.links.is_empty());
    let Some(callback::Variant::Nexus(nexus)) = &sent.completion_callbacks[0].variant else {
        panic!("{sent:?}");
    };
    let header: Vec<_> = nexus.header.iter().collect();
    assert_eq!(header, [(&"x-request-id".to_owned(), &"value".to_owned())]);

    let result = send(vec![], vec![batch_link("")]);
    assert_invalid(result.await, "batch job link must not have an empty job ID");
    let result = send(vec![batch_link("other")], vec![batch_link("job")]);
    let message = "cannot attach more than 1 links per request, got 2";
    assert_invalid(result.await, message);
}

#[tokio::test]
async fn limits_the_nexus_serialization_context_of_updates() {
    let settings = [(keys::MAX_ID_LENGTH_LIMIT.key(), Value::from(64))];
    let (handler, _) = handler(&settings);
    for (length, valid) in [(64, true), (65, false)] {
        let mut request = update();
        let context = PropagatedSerializationContext {
            service: "x".repeat(length),
            ..Default::default()
        };
        let update = request.request.as_mut().unwrap();
        update.propagated_nexus_serialization_context = Some(context);
        let result = handler.update_workflow_execution(Request::new(request));
        let result = result.await;
        if valid {
            result.unwrap();
        } else {
            let message = "Nexus serialization context service field too long (max 64 characters).";
            assert_invalid(result, message);
        }
    }
}
