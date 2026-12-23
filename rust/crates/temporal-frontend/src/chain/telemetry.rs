//! Metrics and logs of requests (`common/rpc/interceptor/{telemetry,request_error_handler}.go`).

use std::{
    any::Any,
    fmt::{self, Write as _},
};

use temporal_common::{
    api,
    enums::GoEnum,
    error::{ErrorKind, ServiceError, code_name},
    log::tags as log_tags,
    metrics::{
        Handler, Tag,
        defs::{
            ACTION_COUNTER, SERVICE_ERR_RESOURCE_EXHAUSTED_COUNTER, SERVICE_ERROR_WITH_TYPE,
            SERVICE_FAILURES,
        },
        tags,
    },
    primitives::is_internal_per_ns_task_queue,
};
use temporal_proto::temporal::api::{
    enums::v1::{CommandType, ResourceExhaustedScope, TaskQueueKind, WorkflowIdConflictPolicy},
    taskqueue::v1::TaskQueue,
    workflowservice::v1::{
        ExecuteMultiOperationRequest, ExecuteMultiOperationResponse,
        GetWorkflowExecutionHistoryRequest, PollActivityTaskQueueRequest,
        PollActivityTaskQueueResponse, PollNexusTaskQueueRequest, PollWorkflowTaskQueueRequest,
        QueryWorkflowRequest, RespondWorkflowTaskCompletedRequest, StartWorkflowExecutionRequest,
        StartWorkflowExecutionResponse, execute_multi_operation_request::operation::Operation,
        execute_multi_operation_response::response::Response,
    },
};
use tonic::Code;

use super::limits::namespace_concurrency_exceeded;
use crate::request::ApiRequest;

/// WorkflowService APIs that count as actions.
const ACTIONS: &[&str] = &[
    "StartWorkflowExecution",
    "ExecuteMultiOperation",
    "RespondWorkflowTaskCompleted",
    "PollActivityTaskQueue",
    "QueryWorkflow",
    "UpdateWorkflowExecutionOptions",
    "RecordActivityTaskHeartbeat",
    "RecordActivityTaskHeartbeatById",
    "ResetWorkflowExecution",
    "SignalWorkflowExecution",
    "SignalWithStartWorkflowExecution",
    "CreateSchedule",
    "UpdateSchedule",
    "DeleteSchedule",
    "PatchSchedule",
    "PauseWorkflowExecution",
    "UnpauseWorkflowExecution",
];

pub(super) fn downcast<T: Any>(request: &dyn ApiRequest) -> Option<&T> {
    (request as &dyn Any).downcast_ref()
}

/// The name of an API in metrics and logs. `request` is missing for streams.
pub(super) fn operation(full_method: &str, request: Option<&dyn ApiRequest>) -> String {
    let name = api::method_name(full_method);
    match api::service_prefix(full_method) {
        api::OPERATOR_SERVICE => format!("Operator{name}"),
        api::ADMIN_SERVICE => format!("Admin{name}"),
        _ => {
            let waits = request
                .and_then(downcast::<GetWorkflowExecutionHistoryRequest>)
                .is_some_and(|r| r.wait_new_event);
            let name = if waits {
                "PollWorkflowExecutionHistory"
            } else {
                name
            };
            name.to_owned()
        }
    }
}

/// `namespace` is empty if it is not known.
pub(super) fn request_metrics(base: &Handler, operation: &str, namespace: &str) -> Handler {
    base.with_tags(&[tags::operation(operation), tags::namespace(namespace)])
}

/// A failed request, for [`report`].
pub(super) struct Failure<'a> {
    pub request: Option<&'a dyn ApiRequest>,
    pub operation: &'a str,
    pub namespace: &'a str,
    pub error: &'a ServiceError,
    pub log_all: bool,
}

/// Counts and logs an error.
pub(super) fn report(metrics: &Handler, failure: &Failure<'_>) {
    let error = failure.error;
    let code = error.code();
    if code == Code::Ok {
        return;
    }
    SERVICE_ERROR_WITH_TYPE
        .with(metrics)
        .record_with(1, &[tags::service_error_type(&type_name(error))]);
    if let ErrorKind::ResourceExhausted(detail) = error.kind() {
        let group = if *error != namespace_concurrency_exceeded() {
            ""
        } else if failure.request.is_some_and(is_internal_poll) {
            "internal_per_ns"
        } else {
            "default"
        };
        SERVICE_ERR_RESOURCE_EXHAUSTED_COUNTER
            .with(metrics)
            .record_with(
                1,
                &[
                    tags::resource_exhausted_cause(detail.cause()),
                    tags::resource_exhausted_scope(detail.scope()),
                    tags::concurrency_limit_group(group),
                ],
            );
    }
    let expected = is_expected(error);
    if !expected {
        SERVICE_FAILURES.with(metrics).record(1);
    }

    let quiet = expected
        || matches!(
            error.kind(),
            ErrorKind::DeadlineExceeded | ErrorKind::Cancelled | ErrorKind::ResourceExhausted(_)
        );
    if quiet && !failure.log_all {
        return;
    }
    tracing::error!(
        { log_tags::OPERATION } = failure.operation,
        { log_tags::WORKFLOW_NAMESPACE } = non_empty(failure.namespace),
        { log_tags::WORKFLOW_ID } = failure.request.and_then(ApiRequest::workflow_id),
        grpc_code = code_name(code),
        { log_tags::ERROR } = %error,
        "service failures"
    );
}

pub(super) fn non_empty(value: &str) -> Option<&str> {
    (!value.is_empty()).then_some(value)
}

/// Errors that are not the fault of the server.
fn is_expected(error: &ServiceError) -> bool {
    match error.kind() {
        ErrorKind::ResourceExhausted(detail) => detail.scope() == ResourceExhaustedScope::Namespace,
        ErrorKind::StickyWorkerUnavailable
        | ErrorKind::RetryReplication(_)
        | ErrorKind::StalePartitionCounts
        | ErrorKind::SyncState(_) => true,
        // The other types that Go lists have one of these codes.
        _ => matches!(
            error.code(),
            Code::Cancelled
                | Code::InvalidArgument
                | Code::NotFound
                | Code::AlreadyExists
                | Code::PermissionDenied
                | Code::FailedPrecondition
                | Code::OutOfRange
                | Code::Unauthenticated
        ),
    }
}

/// The name of the error's type in Go.
pub(super) fn type_name(error: &ServiceError) -> String {
    /// Takes the leading identifier, which is the name of the variant in derived `Debug` output.
    struct Variant(String);

    impl fmt::Write for Variant {
        fn write_str(&mut self, s: &str) -> fmt::Result {
            for c in s.chars() {
                if !c.is_ascii_alphanumeric() {
                    return Err(fmt::Error);
                }
                self.0.push(c);
            }
            Ok(())
        }
    }

    match error.kind() {
        ErrorKind::Unknown => "errors.errorString".into(),
        ErrorKind::Grpc(_) => "status.Error".into(),
        ErrorKind::Cancelled => "serviceerror.Canceled".into(),
        kind => {
            let mut name = Variant("serviceerror.".into());
            // The error only means that the name is complete.
            let _ = write!(name, "{kind:?}");
            name.0
        }
    }
}

/// Whether this is a poll by a per-namespace worker of the server.
pub(super) fn is_internal_poll(request: &dyn ApiRequest) -> bool {
    let queue: Option<&TaskQueue> =
        if let Some(r) = downcast::<PollWorkflowTaskQueueRequest>(request) {
            r.task_queue.as_ref()
        } else if let Some(r) = downcast::<PollActivityTaskQueueRequest>(request) {
            r.task_queue.as_ref()
        } else if let Some(r) = downcast::<PollNexusTaskQueueRequest>(request) {
            r.task_queue.as_ref()
        } else {
            None
        };
    queue.is_some_and(|queue| {
        // Sticky queues have a generated name.
        let sticky = queue.kind() == TaskQueueKind::Sticky && !queue.normal_name.is_empty();
        is_internal_per_ns_task_queue(if sticky {
            &queue.normal_name
        } else {
            &queue.name
        })
    })
}

/// Counts what a successful request is billed for.
pub(super) fn count_actions(
    metrics: &Handler,
    full_method: &str,
    request: &dyn ApiRequest,
    response: &dyn Any,
) {
    let Some(method) = full_method
        .strip_prefix(api::WORKFLOW_SERVICE)
        .filter(|name| ACTIONS.contains(name))
    else {
        return;
    };
    let count = |action: &str| {
        let action: [Tag; 1] = [tags::action_type(action)];
        ACTION_COUNTER.with(metrics).record_with(1, &action);
    };
    let grpc = format!("grpc_{method}");
    let started = |started: bool, request: Option<&StartWorkflowExecutionRequest>| {
        if started {
            count(&grpc);
        } else if request.is_some_and(|r| {
            r.workflow_id_conflict_policy() == WorkflowIdConflictPolicy::UseExisting
                && r.on_conflict_options.is_some()
        }) {
            count(&format!("{grpc}_UpdateWorkflowExecutionOptions"));
        }
    };

    match method {
        "StartWorkflowExecution" => {
            if let Some(response) = response.downcast_ref::<StartWorkflowExecutionResponse>() {
                started(response.started, downcast(request));
            }
        }
        "ExecuteMultiOperation" => {
            let response = response
                .downcast_ref::<ExecuteMultiOperationResponse>()
                .and_then(|r| r.responses.first()?.response.as_ref());
            if let Some(Response::StartWorkflow(response)) = response {
                let start = downcast::<ExecuteMultiOperationRequest>(request)
                    .and_then(|r| r.operations.first()?.operation.as_ref())
                    .and_then(|operation| match operation {
                        Operation::StartWorkflow(start) => Some(start),
                        Operation::UpdateWorkflow(_) => None,
                    });
                started(response.started, start);
            }
        }
        "RespondWorkflowTaskCompleted" => {
            if let Some(request) = downcast(request) {
                count_commands(request, count);
            }
        }
        "PollActivityTaskQueue" => {
            let retried = response
                .downcast_ref::<PollActivityTaskQueueResponse>()
                .is_some_and(|r| !r.task_token.is_empty() && r.attempt > 1);
            if retried {
                count("activity_retry");
            }
        }
        "QueryWorkflow" => {
            let internal = downcast::<QueryWorkflowRequest>(request)
                .and_then(|r| r.query.as_ref())
                .is_some_and(|q| q.query_type == "__temporal_workflow_metadata");
            if !internal {
                count(&grpc);
            }
        }
        _ => count(&grpc),
    }
}

fn count_commands(request: &RespondWorkflowTaskCompletedRequest, count: impl Fn(&str)) {
    let mut has_marker = false;
    for command in &request.commands {
        let kind = command.command_type();
        match kind {
            // Used for local activities, side effects and so on.
            CommandType::RecordMarker => has_marker = true,
            // Counts twice.
            CommandType::StartChildWorkflowExecution => {
                let action = format!("command_{}", kind.go_name());
                count(&action);
                count(&format!("{action}_Extra"));
            }
            CommandType::StartTimer
            | CommandType::ScheduleActivityTask
            | CommandType::SignalExternalWorkflowExecution
            | CommandType::UpsertWorkflowSearchAttributes
            | CommandType::ModifyWorkflowProperties
            | CommandType::ContinueAsNewWorkflowExecution
            | CommandType::ScheduleNexusOperation
            | CommandType::RequestCancelNexusOperation => {
                count(&format!("command_{}", kind.go_name()));
            }
            _ => {}
        }
    }
    if has_marker {
        count("command_BatchMarkers");
    }
    for body in request.messages.iter().filter_map(|m| m.body.as_ref()) {
        match body.type_url.as_str() {
            "type.googleapis.com/temporal.api.update.v1.Acceptance" => {
                count("message_UpdateWorkflowExecution:Acceptance");
            }
            "type.googleapis.com/temporal.api.update.v1.Rejection" => {
                count("message_UpdateWorkflowExecution:Rejection");
            }
            _ => {}
        }
    }
}

#[cfg(test)]
mod tests;
