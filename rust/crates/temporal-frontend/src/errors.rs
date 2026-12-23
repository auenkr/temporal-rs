//! Errors that several handlers return (`service/frontend/errors.go`).

use temporal_common::error::ServiceError;

macro_rules! invalid_arguments {
    ($($name:ident: $message:literal,)*) => {
        $(pub fn $name() -> ServiceError {
            ServiceError::invalid_argument($message)
        })*
    };
}

invalid_arguments! {
    activity_not_set: "Either Activity.Id or Activity.Type should be set on request.",
    blob_size_exceeds_limit: "Blob data size exceeds limit.",
    execution_not_set: "Execution is not set on request.",
    invalid_run_id: "Invalid RunId.",
    request_id_not_set: "RequestId is not set on request.",
    request_id_too_long: "RequestId length exceeds limit.",
    signal_name_not_set: "SignalName is not set on request.",
    signal_name_too_long: "SignalName length exceeds limit.",
    workflow_id_not_set: "WorkflowId is not set on request.",
    workflow_type_not_set: "WorkflowType is not set on request.",
    workflow_type_too_long: "WorkflowType length exceeds limit.",
}

pub fn time_skipping_state_propagation_not_internal() -> ServiceError {
    ServiceError::permission_denied(
        "Time skipping state propagation is reserved for internal Temporal services.",
        "",
    )
}
