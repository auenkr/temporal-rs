//! Errors as workflow code sees them: a `Failure` message with the text of Go's error.
//!
//! The Go SDK keeps the message that an error was made from and sends the same one again, so
//! nothing is lost by using the message itself.

use std::fmt;

use temporal_proto::temporal::api::{
    common::v1::{ActivityType, Payloads, WorkflowExecution, WorkflowType},
    enums::v1::{RetryState, TimeoutType},
    failure::v1::{
        ActivityFailureInfo, ApplicationFailureInfo, CanceledFailureInfo,
        ChildWorkflowExecutionFailureInfo, Failure, TerminatedFailureInfo, TimeoutFailureInfo,
        failure::FailureInfo,
    },
};

use crate::Duration;

/// What the Go SDK writes as the source of the failures that it makes.
const SOURCE: &str = "GoSDK";

#[derive(Clone, Debug, PartialEq)]
pub struct Error(Box<Failure>);

impl From<Failure> for Error {
    fn from(failure: Failure) -> Self {
        Self(Box::new(failure))
    }
}

impl From<Error> for Failure {
    fn from(error: Error) -> Self {
        *error.0
    }
}

/// Which activity failed, for [`Error::activity`].
#[derive(Clone, Debug, Default)]
pub struct FailedActivity {
    pub scheduled_event_id: i64,
    pub started_event_id: i64,
    pub identity: String,
    pub activity_type: String,
    pub activity_id: String,
    pub retry_state: i32,
}

/// Which child workflow failed, for [`Error::child_workflow`].
#[derive(Clone, Debug, Default)]
pub struct FailedChild {
    pub namespace: String,
    pub execution: WorkflowExecution,
    pub workflow_type: String,
    pub initiated_event_id: i64,
    pub started_event_id: i64,
    pub retry_state: RetryState,
}

fn new(message: impl Into<String>, info: FailureInfo, cause: Option<Error>) -> Error {
    Error(Box::new(Failure {
        message: message.into(),
        source: SOURCE.to_owned(),
        cause: cause.map(|cause| cause.0),
        failure_info: Some(info),
        ..Default::default()
    }))
}

impl Error {
    pub fn canceled(details: Option<Payloads>) -> Self {
        let info = CanceledFailureInfo {
            details,
            ..Default::default()
        };
        new("canceled", FailureInfo::CanceledFailureInfo(info), None)
    }

    pub fn application(
        message: impl Into<String>,
        error_type: impl Into<String>,
        non_retryable: bool,
    ) -> Self {
        let info = ApplicationFailureInfo {
            r#type: error_type.into(),
            non_retryable,
            ..Default::default()
        };
        new(message, FailureInfo::ApplicationFailureInfo(info), None)
    }

    /// For an application error.
    pub fn with_details(mut self, value: Payloads) -> Self {
        if let Some(FailureInfo::ApplicationFailureInfo(info)) = &mut self.0.failure_info {
            info.details = Some(value);
        }
        self
    }

    pub fn with_cause(mut self, cause: Error) -> Self {
        self.0.cause = Some(cause.0);
        self
    }

    pub fn timeout(message: impl Into<String>, timeout_type: TimeoutType) -> Self {
        let info = TimeoutFailureInfo {
            timeout_type: timeout_type.into(),
            ..Default::default()
        };
        new(message, FailureInfo::TimeoutFailureInfo(info), None)
    }

    pub fn terminated() -> Self {
        let info = TerminatedFailureInfo::default();
        new("terminated", FailureInfo::TerminatedFailureInfo(info), None)
    }

    pub fn activity(activity: FailedActivity, cause: Option<Error>) -> Self {
        let info = ActivityFailureInfo {
            scheduled_event_id: activity.scheduled_event_id,
            started_event_id: activity.started_event_id,
            identity: activity.identity,
            activity_type: Some(ActivityType {
                name: activity.activity_type,
            }),
            activity_id: activity.activity_id,
            retry_state: activity.retry_state,
        };
        new(
            "activity error",
            FailureInfo::ActivityFailureInfo(info),
            cause,
        )
    }

    pub fn child_workflow(child: FailedChild, cause: Option<Error>) -> Self {
        let info = ChildWorkflowExecutionFailureInfo {
            namespace: child.namespace,
            workflow_execution: Some(child.execution),
            workflow_type: Some(WorkflowType {
                name: child.workflow_type,
            }),
            initiated_event_id: child.initiated_event_id,
            started_event_id: child.started_event_id,
            retry_state: child.retry_state.into(),
        };
        let info = FailureInfo::ChildWorkflowExecutionFailureInfo(info);
        new("child workflow execution error", info, cause)
    }

    pub fn failure(&self) -> &Failure {
        &self.0
    }

    /// The error and its causes, outermost first.
    fn chain(&self) -> impl Iterator<Item = &Failure> {
        std::iter::successors(Some(&*self.0), |failure| failure.cause.as_deref())
    }

    pub fn is_canceled(&self) -> bool {
        self.canceled_info().is_some()
    }

    pub fn canceled_info(&self) -> Option<&CanceledFailureInfo> {
        self.chain()
            .find_map(|failure| match &failure.failure_info {
                Some(FailureInfo::CanceledFailureInfo(info)) => Some(info),
                _ => None,
            })
    }

    /// The first application error among the error and its causes.
    pub fn application_info(&self) -> Option<&ApplicationFailureInfo> {
        self.chain()
            .find_map(|failure| match &failure.failure_info {
                Some(FailureInfo::ApplicationFailureInfo(info)) => Some(info),
                _ => None,
            })
    }

    /// Whether the SDK retries a local activity that failed with this error (`IsRetryable`).
    pub fn is_retryable(&self, non_retryable_types: &[String]) -> bool {
        let mut timeout = None;
        let mut application = None;
        for failure in self.chain() {
            match &failure.failure_info {
                Some(
                    FailureInfo::TerminatedFailureInfo(_) | FailureInfo::CanceledFailureInfo(_),
                ) => {
                    return false;
                }
                Some(FailureInfo::TimeoutFailureInfo(info)) => {
                    timeout.get_or_insert(info.timeout_type());
                }
                Some(FailureInfo::ApplicationFailureInfo(info)) => {
                    application.get_or_insert(info);
                }
                _ => {}
            }
        }
        if let Some(timeout) = timeout {
            return matches!(timeout, TimeoutType::StartToClose | TimeoutType::Heartbeat);
        }
        application
            .is_none_or(|info| !info.non_retryable && !non_retryable_types.contains(&info.r#type))
    }

    /// The delay that an application error asks for. Go does not look at the causes for this.
    pub fn next_retry_delay(&self) -> Option<Duration> {
        let Some(FailureInfo::ApplicationFailureInfo(info)) = &self.0.failure_info else {
            return None;
        };
        let delay = temporal_common::timestamp::from_proto_duration(info.next_retry_delay.as_ref());
        (delay != Duration::ZERO).then_some(delay)
    }
}

fn write_error(f: &mut fmt::Formatter<'_>, failure: &Failure) -> fmt::Result {
    let message = &failure.message;
    let mut with_cause = true;
    match &failure.failure_info {
        Some(FailureInfo::ApplicationFailureInfo(info)) if !info.r#type.is_empty() => {
            write!(
                f,
                "{message} (type: {}, retryable: {})",
                info.r#type, !info.non_retryable
            )?;
        }
        Some(FailureInfo::TimeoutFailureInfo(info)) => {
            write!(f, "{message} (type: {:?})", info.timeout_type())?;
        }
        Some(FailureInfo::CanceledFailureInfo(_)) => {
            with_cause = false;
            f.write_str(message)?;
        }
        Some(FailureInfo::TerminatedFailureInfo(_)) => {
            with_cause = false;
            f.write_str("terminated")?;
        }
        Some(FailureInfo::ActivityFailureInfo(info)) => write!(
            f,
            "activity error (type: {}, scheduledEventID: {}, startedEventID: {}, identity: {})",
            info.activity_type.as_ref().map_or("", |t| &t.name),
            info.scheduled_event_id,
            info.started_event_id,
            info.identity,
        )?,
        Some(FailureInfo::ChildWorkflowExecutionFailureInfo(info)) => {
            let execution = info.workflow_execution.as_ref();
            write!(
                f,
                "child workflow execution error (type: {}, workflowID: {}, runID: {}, \
                 initiatedEventID: {}, startedEventID: {})",
                info.workflow_type.as_ref().map_or("", |t| &t.name),
                execution.map_or("", |e| &e.workflow_id),
                execution.map_or("", |e| &e.run_id),
                info.initiated_event_id,
                info.started_event_id,
            )?;
        }
        _ => f.write_str(message)?,
    }
    match &failure.cause {
        Some(cause) if with_cause => {
            f.write_str(": ")?;
            write_error(f, cause)
        }
        _ => Ok(()),
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write_error(f, &self.0)
    }
}

impl std::error::Error for Error {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn texts_are_those_of_go() {
        let cause = Error::application("no such host", "net.DNSError", true);
        assert_eq!(
            cause.to_string(),
            "no such host (type: net.DNSError, retryable: false)"
        );
        assert_eq!(Error::application("plain", "", false).to_string(), "plain");
        let activity = FailedActivity {
            scheduled_event_id: 5,
            started_event_id: 6,
            identity: "me".to_owned(),
            activity_type: "Watch".to_owned(),
            ..Default::default()
        };
        let error = Error::activity(activity, Some(cause));
        assert_eq!(
            error.to_string(),
            "activity error (type: Watch, scheduledEventID: 5, startedEventID: 6, identity: me): \
             no such host (type: net.DNSError, retryable: false)"
        );
        assert_eq!(error.application_info().unwrap().r#type, "net.DNSError");
        assert_eq!(
            Error::timeout("late", TimeoutType::StartToClose).to_string(),
            "late (type: StartToClose)"
        );
        assert!(
            Error::activity(FailedActivity::default(), Some(Error::canceled(None))).is_canceled()
        );
    }

    #[test]
    fn only_some_errors_are_retried() {
        assert!(!Error::canceled(None).is_retryable(&[]));
        assert!(!Error::timeout("", TimeoutType::ScheduleToClose).is_retryable(&[]));
        assert!(Error::timeout("", TimeoutType::StartToClose).is_retryable(&[]));
        let error = Error::application("", "A", false);
        assert!(error.is_retryable(&["B".to_owned()]));
        assert!(!error.is_retryable(&["A".to_owned()]));
        let canceled = Error::activity(FailedActivity::default(), Some(Error::canceled(None)));
        assert!(!canceled.is_retryable(&[]));
    }
}
