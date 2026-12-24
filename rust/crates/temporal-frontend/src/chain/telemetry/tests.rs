//! The cases of `telemetry_test.go` and `request_error_handler_test.go`.

use std::sync::Arc;

use temporal_common::metrics::Capture;
use temporal_proto::temporal::api::{
    command::v1::Command,
    enums::v1::{ResourceExhaustedCause, ResourceExhaustedScope},
    protocol::v1::Message,
    query::v1::WorkflowQuery,
    workflow::v1::OnConflictOptions,
    workflowservice::v1::{
        UpdateWorkflowExecutionOptionsRequest, UpdateWorkflowExecutionOptionsResponse,
        UpdateWorkflowExecutionResponse,
        execute_multi_operation_request::Operation as OperationEntry,
        execute_multi_operation_response::Response as ResponseEntry,
    },
};

use super::*;
use crate::chain::{limits::namespace_rate_exceeded, testing::START};

const MULTI: &str = "/temporal.api.workflowservice.v1.WorkflowService/ExecuteMultiOperation";
const COMPLETE: &str =
    "/temporal.api.workflowservice.v1.WorkflowService/RespondWorkflowTaskCompleted";
const QUERY: &str = "/temporal.api.workflowservice.v1.WorkflowService/QueryWorkflow";

fn actions(method: &str, request: &dyn ApiRequest, response: &dyn Any) -> Vec<String> {
    let capture = Arc::new(Capture::default());
    count_actions(&capture.handler(), method, request, response);
    capture
        .named("action")
        .into_iter()
        .map(|r| r.tags["action_type"].clone())
        .collect()
}

#[test]
fn counts_starts() {
    let none = StartWorkflowExecutionRequest::default();
    let mut attach = StartWorkflowExecutionRequest {
        on_conflict_options: Some(OnConflictOptions::default()),
        ..Default::default()
    };
    attach.set_workflow_id_conflict_policy(WorkflowIdConflictPolicy::UseExisting);
    let response = |started| StartWorkflowExecutionResponse {
        started,
        ..Default::default()
    };
    let count = |request: &StartWorkflowExecutionRequest, started| {
        actions(START, request, &response(started))
    };
    let updated = "grpc_StartWorkflowExecution_UpdateWorkflowExecutionOptions";
    assert_eq!(count(&none, false), [""; 0]);
    assert_eq!(count(&none, true), ["grpc_StartWorkflowExecution"]);
    assert_eq!(count(&attach, false), [updated]);

    let update = || ResponseEntry {
        response: Some(Response::UpdateWorkflow(
            UpdateWorkflowExecutionResponse::default(),
        )),
    };
    let start = |started| ResponseEntry {
        response: Some(Response::StartWorkflow(response(started))),
    };
    let multi = |request: &ExecuteMultiOperationRequest, responses| {
        actions(MULTI, request, &ExecuteMultiOperationResponse { responses })
    };
    let none = ExecuteMultiOperationRequest::default();
    let attach = ExecuteMultiOperationRequest {
        operations: vec![OperationEntry {
            operation: Some(Operation::StartWorkflow(attach)),
        }],
        ..Default::default()
    };
    assert_eq!(multi(&none, vec![start(false), update()]), [""; 0]);
    assert_eq!(
        multi(&none, vec![start(true), update()]),
        ["grpc_ExecuteMultiOperation"]
    );
    assert_eq!(
        multi(&attach, vec![start(false)]),
        ["grpc_ExecuteMultiOperation_UpdateWorkflowExecutionOptions"]
    );
    assert_eq!(multi(&attach, vec![update()]), [""; 0]);
    assert_eq!(multi(&attach, vec![]), [""; 0]);
}

#[test]
fn counts_commands_and_messages() {
    let message = |name: &str| RespondWorkflowTaskCompletedRequest {
        messages: vec![Message {
            id: "MESSAGE_ID".into(),
            body: Some(prost_types::Any {
                type_url: format!("type.googleapis.com/temporal.api.update.v1.{name}"),
                ..Default::default()
            }),
            ..Default::default()
        }],
        ..Default::default()
    };
    let count = |request: &RespondWorkflowTaskCompletedRequest| actions(COMPLETE, request, &());
    assert_eq!(
        count(&message("Acceptance")),
        ["message_UpdateWorkflowExecution:Acceptance"]
    );
    assert_eq!(
        count(&message("Rejection")),
        ["message_UpdateWorkflowExecution:Rejection"]
    );
    assert_eq!(count(&message("Response")), [""; 0]);

    let commands = [
        CommandType::ScheduleNexusOperation,
        CommandType::RecordMarker,
        CommandType::RecordMarker,
        CommandType::StartChildWorkflowExecution,
        CommandType::CompleteWorkflowExecution,
    ]
    .map(|kind| Command {
        command_type: kind.into(),
        ..Default::default()
    });
    let request = RespondWorkflowTaskCompletedRequest {
        commands: commands.into(),
        ..Default::default()
    };
    assert_eq!(
        count(&request),
        [
            "command_ScheduleNexusOperation",
            "command_StartChildWorkflowExecution",
            "command_StartChildWorkflowExecution_Extra",
            "command_BatchMarkers",
        ]
    );
}

#[test]
fn counts_other_actions() {
    let query = |query_type: &str| QueryWorkflowRequest {
        query: Some(WorkflowQuery {
            query_type: query_type.into(),
            ..Default::default()
        }),
        ..Default::default()
    };
    assert_eq!(
        actions(QUERY, &query("some_type"), &()),
        ["grpc_QueryWorkflow"]
    );
    let metadata = query("__temporal_workflow_metadata");
    assert_eq!(actions(QUERY, &metadata, &()), [""; 0]);
    let admin = "/temporal.server.api.adminservice.v1.AdminService/QueryWorkflow";
    assert_eq!(actions(admin, &query("some_type"), &()), [""; 0]);
    assert_eq!(
        actions(
            "/temporal.api.workflowservice.v1.WorkflowService/UpdateWorkflowExecutionOptions",
            &UpdateWorkflowExecutionOptionsRequest::default(),
            &UpdateWorkflowExecutionOptionsResponse::default(),
        ),
        ["grpc_UpdateWorkflowExecutionOptions"]
    );
}

fn failure<'a>(request: &'a dyn ApiRequest, error: &'a ServiceError) -> Failure<'a> {
    Failure {
        request: Some(request),
        operation: "test",
        namespace: "",
        error,
        log_all: false,
    }
}

#[test]
fn counts_errors() {
    let exhausted = |scope| {
        ServiceError::resource_exhausted(ResourceExhaustedCause::Unspecified, scope, "exhausted")
    };
    let grpc = |code| ServiceError::from(tonic::Status::new(code, "message"));
    for (error, name, unexpected, resource) in [
        (
            ServiceError::invalid_argument("invalid argument"),
            "serviceerror.InvalidArgument",
            0,
            0,
        ),
        (
            grpc(Code::InvalidArgument),
            "serviceerror.InvalidArgument",
            0,
            0,
        ),
        (
            ServiceError::internal("internal"),
            "serviceerror.Internal",
            1,
            0,
        ),
        (
            exhausted(ResourceExhaustedScope::System),
            "serviceerror.ResourceExhausted",
            1,
            1,
        ),
        (
            exhausted(ResourceExhaustedScope::Namespace),
            "serviceerror.ResourceExhausted",
            0,
            1,
        ),
        (grpc(Code::Cancelled), "serviceerror.Canceled", 0, 0),
        (
            grpc(Code::DeadlineExceeded),
            "serviceerror.DeadlineExceeded",
            1,
            0,
        ),
        (
            ServiceError::shard_ownership_lost("owner", "current"),
            "serviceerror.ShardOwnershipLost",
            1,
            0,
        ),
    ] {
        let capture = Arc::new(Capture::default());
        let request = PollWorkflowTaskQueueRequest::default();
        report(&capture.handler(), &failure(&request, &error));
        let types: Vec<_> = capture
            .named("service_error_with_type")
            .into_iter()
            .map(|r| r.tags["error_type"].clone())
            .collect();
        assert_eq!(types, [name]);
        assert_eq!(capture.named("service_errors").len(), unexpected, "{name}");
        assert_eq!(
            capture.named("service_errors_resource_exhausted").len(),
            resource
        );
    }
}

/// `TestRecordErrorMetricsConcurrentLimitGroup`
#[test]
fn tells_which_limit_was_exceeded() {
    let poll = |queue: &str| PollWorkflowTaskQueueRequest {
        task_queue: Some(TaskQueue {
            name: queue.into(),
            ..Default::default()
        }),
        ..Default::default()
    };
    let internal = "temporal-sys-per-ns-tq";
    let concurrency = namespace_concurrency_exceeded;
    let received = ServiceError::from(tonic::Status::from(concurrency()));
    for (queue, error, group) in [
        ("regular-tq", concurrency(), "default"),
        (internal, concurrency(), "internal_per_ns"),
        (internal, namespace_rate_exceeded(), "not_applicable"),
        (internal, received, "not_applicable"),
    ] {
        let capture = Arc::new(Capture::default());
        report(&capture.handler(), &failure(&poll(queue), &error));
        let recordings = capture.named("service_errors_resource_exhausted");
        assert_eq!(recordings.len(), 1);
        assert_eq!(recordings[0].tags["concurrency_limit_group"], group);
        assert_eq!(recordings[0].tags["resource_exhausted_scope"], "Namespace");
    }
}

#[test]
fn names_operations() {
    let name = |method: &str| operation(method, None);
    let admin = "/temporal.server.api.adminservice.v1.AdminService/DeleteWorkflowExecution";
    assert_eq!(name(admin), "AdminDeleteWorkflowExecution");
    let operator = "/temporal.api.operatorservice.v1.OperatorService/DeleteNamespace";
    assert_eq!(name(operator), "OperatorDeleteNamespace");
    assert_eq!(name(START), "StartWorkflowExecution");

    let history = "/temporal.api.workflowservice.v1.WorkflowService/GetWorkflowExecutionHistory";
    for (wait_new_event, want) in [
        (false, "GetWorkflowExecutionHistory"),
        (true, "PollWorkflowExecutionHistory"),
    ] {
        let request = GetWorkflowExecutionHistoryRequest {
            wait_new_event,
            ..Default::default()
        };
        assert_eq!(operation(history, Some(&request)), want);
    }
}
