//! What waiters get when an update cannot be completed.

use std::fmt;

use temporal_common::error::ServiceError;
use temporal_proto::temporal::api::enums::v1::{ResourceExhaustedCause, ResourceExhaustedScope};
use temporal_proto::temporal::api::failure::v1::failure::FailureInfo;
use temporal_proto::temporal::api::failure::v1::{ApplicationFailureInfo, Failure};

use super::State;
use crate::error::Error;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AbortReason {
    /// The run is unloaded or fails over. The updates are created again by retries.
    RegistryCleared,
    WorkflowCompleted,
    /// The run is replaced by a new one.
    WorkflowContinuing,
    /// The server could not process the result of the workflow task. Not used if the worker fails
    /// the task.
    WorkflowTaskFailed,
}

impl fmt::Display for AbortReason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(self, f)
    }
}

#[derive(Clone, Debug, PartialEq)]
pub(super) enum AbortError {
    /// Waiters that know of nothing better get `aborted_by_server`.
    RegistryCleared,
    Error(Error),
}

pub(super) enum Abort {
    Failure(Box<Failure>),
    Error(AbortError),
}

impl AbortReason {
    /// `None` if an update in this state is not aborted.
    pub(super) fn abort(self, state: State) -> Option<Abort> {
        use State as S;
        let error = |error| Some(Abort::Error(AbortError::Error(error)));
        let cleared = || Some(Abort::Error(AbortError::RegistryCleared));
        match (self, state) {
            (_, S::Completed | S::ProvisionallyAborted | S::Aborted) => None,
            (Self::RegistryCleared, _) => cleared(),

            // A retry, which history does itself, goes to the new run.
            (
                Self::WorkflowContinuing,
                S::Created | S::ProvisionallyAdmitted | S::Admitted | S::Sent,
            ) => error(workflow_closing()),
            (
                Self::WorkflowCompleted,
                S::Created | S::ProvisionallyAdmitted | S::Admitted | S::Sent,
            ) => error(aborted_by_closing_workflow()),
            // A client that knows that its update was accepted expects a result, not an error.
            (
                Self::WorkflowCompleted | Self::WorkflowContinuing,
                S::ProvisionallyAccepted
                | S::Accepted
                | S::ProvisionallyCompleted
                | S::ProvisionallyCompletedAfterAccepted,
            ) => Some(Abort::Failure(Box::new(workflow_completed_failure()))),

            (
                Self::WorkflowTaskFailed,
                S::Created | S::ProvisionallyAdmitted | S::Admitted,
            ) => cleared(),
            // The worker has seen the update, so a retry would probably fail the next task too.
            (Self::WorkflowTaskFailed, S::Sent) => error(workflow_task_failed()),
            (
                Self::WorkflowTaskFailed,
                S::ProvisionallyAccepted
                | S::Accepted
                | S::ProvisionallyCompleted
                | S::ProvisionallyCompletedAfterAccepted,
            ) => None,
        }
    }
}

pub fn aborted_by_server() -> Error {
    Error::unavailable("workflow update was aborted")
}

pub fn aborted_by_closing_workflow() -> Error {
    Error::not_found("workflow update was aborted by closing workflow")
}

fn workflow_task_failed() -> Error {
    ServiceError::workflow_not_ready(
        "Unable to perform workflow execution update due to unexpected workflow task failure.",
    )
    .into()
}

/// Go's `consts.ErrWorkflowClosing`.
pub fn workflow_closing() -> Error {
    ServiceError::resource_exhausted(
        ResourceExhaustedCause::BusyWorkflow,
        ResourceExhaustedScope::Namespace,
        "workflow operation can not be applied because workflow is closing",
    )
    .into()
}

pub fn workflow_completed_failure() -> Failure {
    failure(
        "AcceptedUpdateCompletedWorkflow",
        "Workflow Update failed because the Workflow completed before the Update completed.",
    )
}

pub(super) fn unprocessed_failure() -> Failure {
    failure(
        "UnprocessedUpdate",
        "Workflow Update is rejected because it wasn't processed by worker. Probably, Workflow \
         Update is not supported by the worker.",
    )
}

fn failure(r#type: &str, message: &str) -> Failure {
    let info = ApplicationFailureInfo {
        r#type: r#type.to_owned(),
        non_retryable: true,
        ..Default::default()
    };
    Failure {
        message: message.to_owned(),
        source: "Server".to_owned(),
        failure_info: Some(FailureInfo::ApplicationFailureInfo(info)),
        ..Default::default()
    }
}
