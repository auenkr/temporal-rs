//! The cases of `workflow_handler_test.go`, and some for what those leave out.

use std::sync::Mutex;

use temporal_common::error::ErrorKind;
use temporal_dynamicconfig::Value;
use temporal_namespace::NamespaceRecord;
use temporal_proto::temporal::{
    api::{
        activity::v1::ActivityOptions,
        common::v1::{Link, Payload, Payloads, Priority, TimeSkippingConfig, WorkflowType, link},
        enums::v1::{
            ResetReapplyType, WorkflowExecutionStatus, WorkflowIdConflictPolicy,
            WorkflowIdReusePolicy,
        },
        taskqueue::v1::TaskQueue,
        workflow::v1::{PostResetOperation, WorkflowExecutionOptions, post_reset_operation},
    },
    server::api::{historyservice::v1 as history, matchingservice::v1 as matching},
};
use temporal_validation::workflow::NoSearchAttributes;

mod activities;
mod polls;
mod start;
mod tasks;
mod updates;

use super::{
    executions::{DEFAULT_TERMINATE_IDENTITY, DEFAULT_TERMINATE_REASON},
    workflow_service_server::WorkflowService,
    *,
};
use crate::chain::testing::{self, CURRENT, NAMESPACE, OTHER, lock};

const RUN_ID: &str = "d2595cb3-3b21-4026-a3e8-17bc32fb2a2b";

/// Keeps the requests it gets, and answers with an error if there is one.
#[derive(Default)]
struct History {
    error: Option<Status>,
    requests: Mutex<Requests>,
}

#[derive(Default)]
struct Requests {
    start: Vec<history::StartWorkflowExecutionRequest>,
    update: Vec<history::UpdateWorkflowExecutionRequest>,
    poll_update: Vec<history::PollWorkflowExecutionUpdateRequest>,
    options: Vec<history::UpdateWorkflowExecutionOptionsRequest>,
    multi_operation: Vec<history::ExecuteMultiOperationRequest>,
    cancel: Vec<history::RequestCancelWorkflowExecutionRequest>,
    signal: Vec<history::SignalWorkflowExecutionRequest>,
    signal_with_start: Vec<history::SignalWithStartWorkflowExecutionRequest>,
    reset: Vec<history::ResetWorkflowExecutionRequest>,
    terminate: Vec<history::TerminateWorkflowExecutionRequest>,
    delete: Vec<history::DeleteWorkflowExecutionRequest>,
    pause: Vec<history::PauseActivityRequest>,
    heartbeat: Vec<history::RecordActivityTaskHeartbeatRequest>,
    activity_completed: Vec<history::RespondActivityTaskCompletedRequest>,
    activity_failed: Vec<history::RespondActivityTaskFailedRequest>,
    activity_canceled: Vec<history::RespondActivityTaskCanceledRequest>,
    workflow_completed: Vec<history::RespondWorkflowTaskCompletedRequest>,
    workflow_failed: Vec<history::RespondWorkflowTaskFailedRequest>,
    reset_sticky: Vec<history::ResetStickyTaskQueueRequest>,
    metadata: Vec<MetadataMap>,
}

impl History {
    async fn answer<T>(&self, _: &str, response: T) -> Result<Response<T>, Status> {
        match &self.error {
            Some(error) => Err(error.clone()),
            None => Ok(Response::new(response)),
        }
    }
}

/// Keeps the requests it gets. There may be no tasks for polls, which then wait.
#[derive(Default)]
struct Matching {
    no_tasks: bool,
    requests: Mutex<MatchingRequests>,
}

#[derive(Default)]
struct MatchingRequests {
    poll_workflow: Vec<matching::PollWorkflowTaskQueueRequest>,
    poll_activity: Vec<matching::PollActivityTaskQueueRequest>,
    poll_nexus: Vec<matching::PollNexusTaskQueueRequest>,
    cancel_poll: Vec<matching::CancelOutstandingPollRequest>,
    heartbeat: Vec<matching::RecordWorkerHeartbeatRequest>,
    query_completed: Vec<matching::RespondQueryTaskCompletedRequest>,
    nexus_completed: Vec<matching::RespondNexusTaskCompletedRequest>,
    nexus_failed: Vec<matching::RespondNexusTaskFailedRequest>,
    metadata: Vec<MetadataMap>,
}

impl Matching {
    async fn answer<T>(&self, method: &str, response: T) -> Result<Response<T>, Status> {
        if self.no_tasks && method.starts_with("poll_") {
            std::future::pending::<()>().await;
        }
        Ok(Response::new(response))
    }
}

macro_rules! mock {
    ($mock:ident: $service:ident, $module:ident;
     $($name:ident, $field:ident: $request:ident => $response:ident { $($value:tt)* };)*) => {
        #[tonic::async_trait]
        impl $service for $mock {
            $(async fn $name(
                &self,
                request: Request<$module::$request>,
            ) -> Result<Response<$module::$response>, Status> {
                let (metadata, _, message) = request.into_parts();
                {
                    let mut requests = lock(&self.requests);
                    requests.metadata.push(metadata);
                    requests.$field.push(message);
                }
                let response = $module::$response { $($value)* };
                self.answer(stringify!($name), response).await
            })*
        }
    };
}

fn started() -> history::StartWorkflowExecutionResponse {
    history::StartWorkflowExecutionResponse {
        run_id: "run".into(),
        first_execution_run_id: "first".into(),
        started: true,
        status: WorkflowExecutionStatus::Running.into(),
        link: Some(large_link(1)),
        ..Default::default()
    }
}

fn updated() -> UpdateWorkflowExecutionResponse {
    UpdateWorkflowExecutionResponse {
        link: Some(large_link(1)),
        ..Default::default()
    }
}

fn both() -> Vec<history::execute_multi_operation_response::Response> {
    use history::execute_multi_operation_response::{Response, response::Response as Variant};

    let update = history::UpdateWorkflowExecutionResponse {
        response: Some(updated()),
    };
    let responses = [
        Variant::StartWorkflow(started()),
        Variant::UpdateWorkflow(update),
    ];
    let responses = responses.map(|response| Response {
        response: Some(response),
    });
    responses.into()
}

mock! {
    History: HistoryService, history;
    start_workflow_execution, start: StartWorkflowExecutionRequest
        => StartWorkflowExecutionResponse { ..started() };
    update_workflow_execution, update: UpdateWorkflowExecutionRequest
        => UpdateWorkflowExecutionResponse { response: Some(updated()) };
    poll_workflow_execution_update, poll_update: PollWorkflowExecutionUpdateRequest
        => PollWorkflowExecutionUpdateResponse { response: None };
    update_workflow_execution_options, options: UpdateWorkflowExecutionOptionsRequest
        => UpdateWorkflowExecutionOptionsResponse { ..Default::default() };
    execute_multi_operation, multi_operation: ExecuteMultiOperationRequest
        => ExecuteMultiOperationResponse { responses: both() };
    request_cancel_workflow_execution, cancel: RequestCancelWorkflowExecutionRequest => RequestCancelWorkflowExecutionResponse {};
    signal_workflow_execution, signal: SignalWorkflowExecutionRequest
        => SignalWorkflowExecutionResponse { link: Some(large_link(1)) };
    signal_with_start_workflow_execution, signal_with_start: SignalWithStartWorkflowExecutionRequest
        => SignalWithStartWorkflowExecutionResponse {
            run_id: "run".into(),
            first_execution_run_id: "first".into(),
            started: true,
            signal_link: Some(large_link(1)),
        };
    reset_workflow_execution, reset: ResetWorkflowExecutionRequest
        => ResetWorkflowExecutionResponse { run_id: "new-run".into() };
    terminate_workflow_execution, terminate: TerminateWorkflowExecutionRequest => TerminateWorkflowExecutionResponse {};
    delete_workflow_execution, delete: DeleteWorkflowExecutionRequest => DeleteWorkflowExecutionResponse {};
    pause_activity, pause: PauseActivityRequest => PauseActivityResponse {};
    record_activity_task_heartbeat, heartbeat: RecordActivityTaskHeartbeatRequest
        => RecordActivityTaskHeartbeatResponse {
            cancel_requested: false,
            activity_paused: true,
            activity_reset: true,
        };
    respond_activity_task_completed, activity_completed: RespondActivityTaskCompletedRequest
        => RespondActivityTaskCompletedResponse {};
    respond_activity_task_failed, activity_failed: RespondActivityTaskFailedRequest
        => RespondActivityTaskFailedResponse {};
    respond_activity_task_canceled, activity_canceled: RespondActivityTaskCanceledRequest
        => RespondActivityTaskCanceledResponse {};
    respond_workflow_task_completed, workflow_completed: RespondWorkflowTaskCompletedRequest
        => RespondWorkflowTaskCompletedResponse {
            reset_history_event_id: 7,
            ..Default::default()
        };
    respond_workflow_task_failed, workflow_failed: RespondWorkflowTaskFailedRequest
        => RespondWorkflowTaskFailedResponse {};
    reset_sticky_task_queue, reset_sticky: ResetStickyTaskQueueRequest => ResetStickyTaskQueueResponse {};
}

mock! {
    Matching: MatchingService, matching;
    poll_workflow_task_queue, poll_workflow: PollWorkflowTaskQueueRequest
        => PollWorkflowTaskQueueResponse { attempt: 5, ..Default::default() };
    poll_activity_task_queue, poll_activity: PollActivityTaskQueueRequest
        => PollActivityTaskQueueResponse { attempt: 5, ..Default::default() };
    // As when no task came in time.
    poll_nexus_task_queue, poll_nexus: PollNexusTaskQueueRequest
        => PollNexusTaskQueueResponse { ..Default::default() };
    cancel_outstanding_poll, cancel_poll: CancelOutstandingPollRequest
        => CancelOutstandingPollResponse {};
    record_worker_heartbeat, heartbeat: RecordWorkerHeartbeatRequest
        => RecordWorkerHeartbeatResponse {};
    respond_query_task_completed, query_completed: RespondQueryTaskCompletedRequest
        => RespondQueryTaskCompletedResponse {};
    respond_nexus_task_completed, nexus_completed: RespondNexusTaskCompletedRequest
        => RespondNexusTaskCompletedResponse {};
    respond_nexus_task_failed, nexus_failed: RespondNexusTaskFailedRequest
        => RespondNexusTaskFailedResponse {};
}

fn new_handler(
    config: &Arc<Collection>,
    registry: Arc<Registry>,
    history: Arc<History>,
    matching: Arc<Matching>,
) -> Arc<WorkflowHandler> {
    Arc::new(WorkflowHandler::new(
        config,
        registry,
        CURRENT,
        history,
        matching,
        Arc::new(NoSearchAttributes),
        Handler::noop(),
    ))
}

/// The handler as a service, because its own methods have the names of those of the service.
fn handler_for(
    record: NamespaceRecord,
    settings: &[(&str, Value)],
    error: Option<Status>,
) -> (Arc<dyn WorkflowService>, Arc<History>) {
    let history = Arc::new(History {
        error,
        ..Default::default()
    });
    let registry = testing::Store::new(vec![record]).registry();
    let config = testing::config(settings);
    let handler = new_handler(&config, registry, history.clone(), Arc::default());
    (handler, history)
}

fn handler(settings: &[(&str, Value)]) -> (Arc<dyn WorkflowService>, Arc<History>) {
    handler_for(testing::namespace(NAMESPACE, CURRENT), settings, None)
}

fn execution(run_id: &str) -> Option<WorkflowExecution> {
    Some(WorkflowExecution {
        workflow_id: "workflow-id".into(),
        run_id: run_id.into(),
    })
}

fn large_link(size: usize) -> Link {
    Link {
        variant: Some(link::Variant::WorkflowEvent(link::WorkflowEvent {
            namespace: "dont-care".into(),
            workflow_id: "X".repeat(size),
            run_id: RUN_ID.into(),
            ..Default::default()
        })),
    }
}

#[track_caller]
fn assert_invalid<T: std::fmt::Debug>(result: Result<Response<T>, Status>, message: &str) {
    let error = ServiceError::from(result.unwrap_err());
    assert_eq!(*error.kind(), ErrorKind::InvalidArgument);
    assert_eq!(error.message(), message);
}

const LINK_TOO_LARGE: &str = "link exceeds allowed size of 4000";

#[track_caller]
fn assert_link_too_large<T: std::fmt::Debug>(result: Result<Response<T>, Status>) {
    let error = ServiceError::from(result.unwrap_err());
    assert_eq!(*error.kind(), ErrorKind::InvalidArgument);
    assert!(error.message().contains(LINK_TOO_LARGE), "{error:?}");
}

#[tokio::test]
async fn rejects_large_links() {
    let (handler, history) = handler(&[]);
    let links = vec![large_link(4000)];
    let signal = SignalWorkflowExecutionRequest {
        namespace: NAMESPACE.into(),
        workflow_execution: execution(""),
        signal_name: "dont-care".into(),
        links: links.clone(),
        ..Default::default()
    };
    assert_link_too_large(
        handler
            .signal_workflow_execution(Request::new(signal))
            .await,
    );
    let terminate = TerminateWorkflowExecutionRequest {
        namespace: NAMESPACE.into(),
        workflow_execution: execution(""),
        links: links.clone(),
        ..Default::default()
    };
    let result = handler.terminate_workflow_execution(Request::new(terminate));
    assert_link_too_large(result.await);
    let cancel = RequestCancelWorkflowExecutionRequest {
        namespace: NAMESPACE.into(),
        workflow_execution: execution(""),
        links: links.clone(),
        ..Default::default()
    };
    let result = handler.request_cancel_workflow_execution(Request::new(cancel));
    assert_link_too_large(result.await);
    let start = SignalWithStartWorkflowExecutionRequest {
        links,
        ..signal_with_start()
    };
    let result = handler.signal_with_start_workflow_execution(Request::new(start));
    assert_link_too_large(result.await);
    assert!(lock(&history.requests).metadata.is_empty());
}

#[tokio::test]
async fn cancels_for_the_caller() {
    let (handler, history) = handler(&[]);
    let mut request = Request::new(RequestCancelWorkflowExecutionRequest {
        namespace: NAMESPACE.into(),
        workflow_execution: execution(RUN_ID),
        reason: "reason".into(),
        ..Default::default()
    });
    headers::set(request.metadata_mut(), headers::CALLER_NAME, "caller");
    let expected = request.get_ref().clone();
    let result = handler.request_cancel_workflow_execution(request);
    result.await.unwrap();
    let requests = lock(&history.requests);
    assert_eq!(requests.cancel[0].namespace_id, "test-namespace-id");
    assert_eq!(requests.cancel[0].cancel_request, Some(expected));
    let caller = headers::get(&requests.metadata[0], headers::CALLER_NAME);
    assert_eq!(caller, "caller");
}

#[tokio::test]
async fn signals() {
    let settings = [
        (keys::MAX_ID_LENGTH_LIMIT.key(), Value::from(20)),
        (keys::BLOB_SIZE_LIMIT_WARN.key(), Value::from(10)),
        (keys::BLOB_SIZE_LIMIT_ERROR.key(), Value::from(20)),
    ];
    let (handler, history) = handler(&settings);
    let valid = SignalWorkflowExecutionRequest {
        namespace: NAMESPACE.into(),
        workflow_execution: execution(""),
        signal_name: "signal".into(),
        // 16 bytes with tags and lengths, which is only a warning.
        input: Some(Payloads {
            payloads: vec![Payload {
                data: vec![1; 12].into(),
                ..Default::default()
            }],
        }),
        ..Default::default()
    };
    let result = handler.signal_workflow_execution(Request::new(valid.clone()));
    assert_eq!(result.await.unwrap().into_inner().link, Some(large_link(1)));
    let sent = lock(&history.requests).signal.pop().unwrap();
    assert_eq!(sent.namespace_id, "test-namespace-id");
    assert_eq!(sent.signal_request.as_ref(), Some(&valid));

    let change = |change: fn(&mut SignalWorkflowExecutionRequest)| {
        let mut request = valid.clone();
        change(&mut request);
        handler.signal_workflow_execution(Request::new(request))
    };
    let result = change(|r| r.signal_name.clear()).await;
    assert_invalid(result, "SignalName is not set on request.");
    let result = change(|r| r.signal_name = "s".repeat(21)).await;
    assert_invalid(result, "SignalName length exceeds limit.");
    let result = change(|r| r.request_id = "r".repeat(21)).await;
    assert_invalid(result, "RequestId length exceeds limit.");
    let result = change(|r| {
        r.input.as_mut().unwrap().payloads[0].data = vec![1; 17].into();
    });
    assert_invalid(result.await, "Blob data size exceeds limit.");
    assert!(lock(&history.requests).signal.is_empty());
}

fn signal_with_start() -> SignalWithStartWorkflowExecutionRequest {
    SignalWithStartWorkflowExecutionRequest {
        namespace: NAMESPACE.into(),
        workflow_id: "workflow-id".into(),
        workflow_type: Some(WorkflowType {
            name: "workflow-type".into(),
        }),
        task_queue: Some(TaskQueue {
            name: "task-queue".into(),
            ..Default::default()
        }),
        signal_name: "signal-name".into(),
        ..Default::default()
    }
}

#[tokio::test]
async fn rejects_invalid_signals_with_start() {
    let (handler, _) = handler(&[]);
    let send = |request| handler.signal_with_start_workflow_execution(Request::new(request));
    let result = send(SignalWithStartWorkflowExecutionRequest {
        workflow_id_conflict_policy: WorkflowIdConflictPolicy::Fail.into(),
        ..signal_with_start()
    });
    assert_invalid(
        result.await,
        "Invalid WorkflowIDConflictPolicy: WORKFLOW_ID_CONFLICT_POLICY_FAIL is not supported for this operation.",
    );
    #[allow(deprecated)]
    let reuse = WorkflowIdReusePolicy::TerminateIfRunning;
    let result = send(SignalWithStartWorkflowExecutionRequest {
        workflow_id_reuse_policy: reuse.into(),
        workflow_id_conflict_policy: WorkflowIdConflictPolicy::Fail.into(),
        ..signal_with_start()
    });
    assert_invalid(
        result.await,
        "Invalid WorkflowIDReusePolicy: WORKFLOW_ID_REUSE_POLICY_TERMINATE_IF_RUNNING cannot be used together with a WorkflowIDConflictPolicy",
    );
    let result = send(SignalWithStartWorkflowExecutionRequest {
        priority: Some(Priority {
            priority_key: -1,
            ..Default::default()
        }),
        ..signal_with_start()
    });
    assert_invalid(result.await, "priority key can't be negative");
    let result = send(SignalWithStartWorkflowExecutionRequest {
        cron_schedule: "x".into(),
        ..signal_with_start()
    });
    assert_invalid(result.await, "invalid CronSchedule.");
}

#[tokio::test]
async fn sends_signals_with_start_with_defaults() {
    let (handler, history) = handler(&[]);
    let result = handler.signal_with_start_workflow_execution(Request::new(signal_with_start()));
    let response = result.await.unwrap().into_inner();
    let expected = SignalWithStartWorkflowExecutionResponse {
        run_id: "run".into(),
        first_execution_run_id: "first".into(),
        started: true,
        signal_link: Some(large_link(1)),
    };
    assert_eq!(response, expected);
    let requests = lock(&history.requests);
    let sent = requests.signal_with_start[0]
        .signal_with_start_request
        .as_ref();
    let sent = sent.unwrap();
    let reuse = sent.workflow_id_reuse_policy();
    assert_eq!(reuse, WorkflowIdReusePolicy::AllowDuplicate);
    let conflict = sent.workflow_id_conflict_policy();
    assert_eq!(conflict, WorkflowIdConflictPolicy::UseExisting);
}

#[track_caller]
fn assert_no_time_skipping<T: std::fmt::Debug>(result: Result<Response<T>, Status>) {
    let error = ServiceError::from(result.unwrap_err());
    assert!(matches!(error.kind(), ErrorKind::PermissionDenied(_)));
    let expected = "workflow time skipping is not enabled for the namespace";
    assert_eq!(error.message(), expected);
}

#[tokio::test]
async fn checks_whether_a_signal_may_skip_time() {
    let request = SignalWithStartWorkflowExecutionRequest {
        time_skipping_config: Some(TimeSkippingConfig {
            enabled: true,
            ..Default::default()
        }),
        ..signal_with_start()
    };
    let (disabled, _) = handler(&[]);
    let result = disabled.signal_with_start_workflow_execution(Request::new(request.clone()));
    assert_no_time_skipping(result.await);

    let settings = [
        (
            keys::WORKFLOW_TIME_SKIPPING_ENABLED.key(),
            Value::from(true),
        ),
        (
            keys::TIME_SKIPPING_MAX_SKIP_PER_SESSION.key(),
            Value::from(7),
        ),
    ];
    let (enabled, history) = handler(&settings);
    let result = enabled.signal_with_start_workflow_execution(Request::new(request));
    result.await.unwrap();
    let requests = lock(&history.requests);
    let sent = requests.signal_with_start[0]
        .signal_with_start_request
        .as_ref();
    let config = sent.unwrap().time_skipping_config.as_ref().unwrap();
    assert!(config.enabled);
    assert_eq!(config.max_session_skip_count, 7);
}

#[tokio::test]
async fn resets() {
    let (handler, history) = handler(&[]);
    let valid = ResetWorkflowExecutionRequest {
        namespace: NAMESPACE.into(),
        request_id: "request".into(),
        workflow_execution: execution(RUN_ID),
        ..Default::default()
    };
    let send = |request| handler.reset_workflow_execution(Request::new(request));
    let response = send(valid.clone()).await.unwrap().into_inner();
    assert_eq!(response.run_id, "new-run");
    let sent = lock(&history.requests).reset.pop().unwrap();
    let reapply = sent.reset_request.unwrap().reset_reapply_type();
    assert_eq!(reapply, ResetReapplyType::AllEligible);

    let result = send(ResetWorkflowExecutionRequest {
        request_id: String::new(),
        ..valid.clone()
    });
    assert_invalid(result.await, "RequestId is not set on request.");
    #[allow(deprecated)]
    let result = send(ResetWorkflowExecutionRequest {
        reset_reapply_type: 99,
        ..valid.clone()
    });
    let error = ServiceError::from(result.await.unwrap_err());
    assert_eq!(*error.kind(), ErrorKind::Internal);
    assert_eq!(error.message(), "unknown reset reapply type: 99");

    let update = post_reset_operation::UpdateWorkflowOptions {
        workflow_execution_options: Some(WorkflowExecutionOptions {
            time_skipping_config: Some(TimeSkippingConfig {
                enabled: true,
                ..Default::default()
            }),
            ..Default::default()
        }),
        ..Default::default()
    };
    let result = send(ResetWorkflowExecutionRequest {
        post_reset_operations: vec![PostResetOperation {
            variant: Some(post_reset_operation::Variant::UpdateWorkflowOptions(update)),
        }],
        ..valid
    });
    assert_no_time_skipping(result.await);
    assert!(lock(&history.requests).reset.is_empty());
}

#[tokio::test]
async fn terminates_with_default_reason_and_identity() {
    let (handler, history) = handler(&[]);
    for (reason, identity, expected_reason, expected_identity) in [
        ("", "", DEFAULT_TERMINATE_REASON, DEFAULT_TERMINATE_IDENTITY),
        ("reason", "identity", "reason", "identity"),
    ] {
        let request = TerminateWorkflowExecutionRequest {
            namespace: NAMESPACE.into(),
            workflow_execution: execution(""),
            reason: reason.into(),
            identity: identity.into(),
            ..Default::default()
        };
        let result = handler.terminate_workflow_execution(Request::new(request));
        result.await.unwrap();
        let sent = lock(&history.requests).terminate.pop().unwrap();
        assert_eq!(sent.namespace_id, "test-namespace-id");
        let sent = sent.terminate_request.unwrap();
        assert_eq!(sent.workflow_execution, execution(""));
        assert_eq!(sent.reason, expected_reason);
        assert_eq!(sent.identity, expected_identity);
    }
}

fn delete(run_id: &str) -> Request<DeleteWorkflowExecutionRequest> {
    Request::new(DeleteWorkflowExecutionRequest {
        namespace: NAMESPACE.into(),
        workflow_execution: execution(run_id),
    })
}

#[tokio::test]
async fn deletes() {
    let (handler, history) = handler(&[]);
    let result = handler
        .delete_workflow_execution(Request::new(Default::default()))
        .await;
    assert_invalid(result, "Execution is not set on request.");
    let empty = Request::new(DeleteWorkflowExecutionRequest {
        workflow_execution: Some(WorkflowExecution::default()),
        ..Default::default()
    });
    let result = handler.delete_workflow_execution(empty).await;
    assert_invalid(result, "WorkflowId is not set on request.");
    let result = handler.delete_workflow_execution(delete("wrong-run-id"));
    assert_invalid(result.await, "Invalid RunId.");
    assert!(lock(&history.requests).delete.is_empty());

    for run_id in ["", RUN_ID, "D2595CB3-3B21-4026-A3E8-17BC32FB2A2B"] {
        let result = handler.delete_workflow_execution(delete(run_id));
        result.await.unwrap();
        let sent = lock(&history.requests).delete.pop().unwrap();
        assert_eq!(sent.namespace_id, "test-namespace-id");
        assert_eq!(sent.workflow_execution, execution(run_id));
        assert!(!sent.closed_workflow_only);
    }
}

#[tokio::test]
async fn passes_on_errors() {
    let error = Status::unknown("random error");
    let record = testing::namespace(NAMESPACE, CURRENT);
    let (handler, _) = handler_for(record, &[], Some(error));
    let result = handler.delete_workflow_execution(delete(RUN_ID)).await;
    assert_eq!(result.unwrap_err().message(), "random error");
}

#[tokio::test]
async fn deletes_only_on_the_active_cluster() {
    let mut record = testing::namespace(NAMESPACE, OTHER);
    let (passive, history) = handler_for(record.clone(), &[], None);
    let result = passive.delete_workflow_execution(delete("")).await;
    let error = ServiceError::from(result.unwrap_err());
    let expected = ServiceError::namespace_not_active(NAMESPACE, CURRENT, OTHER);
    assert_eq!(error.kind(), expected.kind());
    assert!(lock(&history.requests).delete.is_empty());

    // The active cluster of a local namespace does not matter.
    record.is_global = false;
    let (local, _) = handler_for(record, &[], None);
    let result = local.delete_workflow_execution(delete(""));
    result.await.unwrap();
}

#[tokio::test]
async fn checks_commands_for_activities() {
    let (handler, history) = handler(&[]);
    let result = handler
        .pause_activity(Request::new(Default::default()))
        .await;
    assert_invalid(result, "WorkflowId is not set on request.");
    let mut request = PauseActivityRequest {
        namespace: NAMESPACE.into(),
        execution: execution(""),
        ..Default::default()
    };
    let result = handler.pause_activity(Request::new(request.clone())).await;
    let missing = "Either Activity.Id or Activity.Type should be set on request.";
    assert_invalid(result, missing);
    request.activity = Some(pause_activity_request::Activity::Id("activity".into()));
    let result = handler.pause_activity(Request::new(request.clone())).await;
    result.unwrap();
    let sent = lock(&history.requests).pause.pop().unwrap();
    assert_eq!(sent.namespace_id, "test-namespace-id");
    assert_eq!(sent.frontend_request, Some(request));

    let result = handler.update_activity_options(Request::new(UpdateActivityOptionsRequest {
        namespace: NAMESPACE.into(),
        execution: execution("run-id"),
        activity: Some(update_activity_options_request::Activity::Id(
            "activity-id".into(),
        )),
        activity_options: Some(ActivityOptions {
            priority: Some(Priority {
                priority_key: -1,
                ..Default::default()
            }),
            ..Default::default()
        }),
        ..Default::default()
    }));
    assert_invalid(result.await, "priority key can't be negative");
}
