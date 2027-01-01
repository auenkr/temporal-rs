//! Errors of task executors.

use temporal_chasm::hsm;
use temporal_chasm::transition_history::StalenessError;
use temporal_common::error::{ErrorKind, ServiceError};
use temporal_persistence::PersistenceError;
use temporal_proto::temporal::api::enums::v1::{ResourceExhaustedCause, ResourceExhaustedScope};
use temporal_proto::temporal::api::errordetails::v1::ResourceExhaustedFailure;
use thiserror::Error;

use crate::error::Error;

/// What an executor returns for a task that is not done. How the queue goes on depends on it: some
/// errors end the task, others delay the next attempt or put it into the dead letter queue.
#[derive(Clone, Debug, Error, PartialEq)]
pub enum TaskError {
    #[error(transparent)]
    History(Error),
    /// A standby task waited too long. This ends it (`consts.ErrTaskDiscarded`).
    #[error("passive task pending for too long")]
    Discarded,
    /// The task belongs to an old version of the workflow. This ends it.
    #[error("task discarded due to version mismatch")]
    VersionMismatch,
    /// A standby task has to wait until the active cluster did its work (`consts.ErrTaskRetry`).
    #[error("passive task should retry due to condition in mutable state is not met")]
    Retry,
    #[error("a task which this task depends on has not been completed yet")]
    DependencyNotCompleted,
    /// Retrying does not help (`MaybeTerminalTaskError`).
    #[error("{0}")]
    Terminal(String),
    /// The circuit breaker of the destination counts this. The rest of the queue sees the source.
    /// Without one the task is done: it saved that the destination is down, and what follows.
    #[error("destination down: {message}{}", .source.as_ref().map_or(String::new(), |e| format!("\n{e}")))]
    DestinationDown {
        message: String,
        source: Option<Box<TaskError>>,
    },
    /// The next attempt writes the task to the dead letter queue (`ErrTerminalTaskFailure`).
    #[error("original task failed and this task is now to send the original to the DLQ: {0}")]
    GivenUp(String),
    /// Writing to the dead letter queue failed.
    #[error("{0}")]
    DeadLetter(String),
}

// Go's executable uses errors.As for these decisions, in this order. Other
// checks (notably DataLoss) use a direct type assertion on the outer error.
fn joined_task_error(error: &PersistenceError) -> Option<ServiceError> {
    use PersistenceError as P;
    fn find(error: &P, matches: fn(&P) -> bool) -> Option<&P> {
        match error {
            P::Joined { primary, secondary } => {
                find(primary, matches).or_else(|| find(secondary, matches))
            }
            _ => matches(error).then_some(error),
        }
    }
    let cause = find(error, |e| matches!(e, P::NotFound(_)))
        .or_else(|| find(error, |e| matches!(e, P::ResourceExhausted { .. })))
        .or_else(|| find(error, |e| matches!(e, P::Internal(_))))?;
    Some(ServiceError::from(cause.clone()).with_message(error.to_string()))
}

impl From<Error> for TaskError {
    fn from(error: Error) -> Self {
        // Go turns the errors of its codecs into service errors only at the edge of the service. Here
        // their type matters: a task that cannot be decoded is hopeless.
        let is_codec = matches!(
            error,
            Error::Persistence(
                PersistenceError::Deserialization(_) | PersistenceError::Serialization(_)
            )
        );
        if let Error::Persistence(ref cause) = error
            && !is_codec
        {
            if matches!(cause, PersistenceError::Joined { .. }) {
                return match joined_task_error(cause) {
                    Some(service) => service.into(),
                    None => Self::History(error),
                };
            }
            let service = ServiceError::from(cause.clone());
            if !matches!(service.kind(), ErrorKind::Unknown) {
                return service.into();
            }
        }
        Self::History(error)
    }
}

impl From<ServiceError> for TaskError {
    fn from(err: ServiceError) -> Self {
        Self::History(err.into())
    }
}

impl TaskError {
    pub fn destination_down(message: impl Into<String>, source: Option<Self>) -> Self {
        Self::DestinationDown {
            message: message.into(),
            source: source.map(Box::new),
        }
    }

    pub fn service(&self) -> Option<&ServiceError> {
        match self {
            Self::History(Error::Service(err)) => Some(err),
            Self::DestinationDown { source, .. } => source.as_ref()?.service(),
            _ => None,
        }
    }

    pub fn resource_exhausted(&self) -> Option<&ResourceExhaustedFailure> {
        match self.service()?.kind() {
            ErrorKind::ResourceExhausted(detail) => Some(detail),
            _ => None,
        }
    }

    pub fn is_busy_workflow(&self) -> bool {
        self.resource_exhausted()
            .is_some_and(|detail| detail.cause() == ResourceExhaustedCause::BusyWorkflow)
    }

    pub fn is_internal(&self) -> bool {
        match self {
            Self::History(Error::Stale(StalenessError::EmptyHistory)) => true,
            _ => matches!(
                self.service().map(ServiceError::kind),
                Some(ErrorKind::Internal)
            ),
        }
    }

    pub fn is_namespace_handover(&self) -> bool {
        self.service()
            .is_some_and(ServiceError::is_namespace_handover)
    }

    /// Whether the type of the error says that no attempt can succeed (`MaybeTerminalTaskError`).
    pub fn has_terminal_type(&self) -> bool {
        match self {
            Self::Terminal(_)
            | Self::History(
                Error::Stale(StalenessError::StaleState(_))
                | Error::Deserialization(_)
                | Error::Persistence(PersistenceError::Deserialization(_))
                | Error::Machine(hsm::Error::NotRegistered(_))
                | Error::NotPorted(_),
            ) => true,
            Self::DestinationDown { source, .. } => source
                .as_ref()
                .is_some_and(|source| source.has_terminal_type()),
            _ => false,
        }
    }

    /// Whether this server lacks the code for the task. A Go server may have it, so the task must
    /// not get lost, even if the dead letter queue is off.
    pub fn is_not_ported(&self) -> bool {
        match self {
            Self::History(Error::NotPorted(_)) => true,
            Self::DestinationDown { source, .. } => {
                source.as_ref().is_some_and(|source| source.is_not_ported())
            }
            _ => false,
        }
    }

    /// Whether another attempt cannot succeed. Internal errors are not included.
    pub fn is_terminal(&self) -> bool {
        self.has_terminal_type()
            || matches!(
                self.service().map(ServiceError::kind),
                Some(ErrorKind::DataLoss)
            )
    }

    /// Whether the workflow or its namespace does not exist, or the task refers to a state that no
    /// longer does.
    pub fn is_not_found(&self) -> bool {
        match self {
            Self::History(Error::Stale(StalenessError::StaleReference(_))) => true,
            _ => matches!(
                self.service().map(ServiceError::kind),
                Some(ErrorKind::NotFound(_) | ErrorKind::NamespaceNotFound(_))
            ),
        }
    }

    /// Whether there is nothing left to do for the task.
    pub fn ends_task(&self) -> bool {
        matches!(self, Self::Discarded | Self::VersionMismatch) || self.is_not_found()
    }

    pub fn is_not_active(&self) -> bool {
        matches!(
            self.service().map(ServiceError::kind),
            Some(ErrorKind::NamespaceNotActive(_))
        )
    }

    pub fn is_shard_ownership_lost(&self) -> bool {
        if matches!(
            self,
            Self::History(Error::Persistence(
                PersistenceError::ShardOwnershipLost { .. }
            ))
        ) {
            return true;
        }
        matches!(
            self.service().map(ServiceError::kind),
            Some(ErrorKind::ShardOwnershipLost(_))
        )
    }

    /// Whether a limit of the namespace, and not the server, delays the task.
    pub fn is_user_error(&self) -> bool {
        self.resource_exhausted()
            .is_some_and(|detail| detail.scope() == ResourceExhaustedScope::Namespace)
    }

    /// The type of the error in Go, for metrics and logs.
    pub fn go_type_name(&self) -> String {
        let name = match self {
            Self::History(Error::Service(err)) => {
                let kind = format!("{:?}", err.kind());
                let name = kind.split('(').next().unwrap_or_default();
                match err.kind() {
                    ErrorKind::Unknown => "errors.errorString",
                    ErrorKind::Grpc(_) => "status.Error",
                    _ => return format!("serviceerror.{name}"),
                }
            }
            Self::History(Error::Stale(StalenessError::EmptyHistory)) => "serviceerror.Internal",
            Self::History(Error::Stale(StalenessError::StaleState(_))) => "consts.staleStateError",
            Self::History(Error::Stale(StalenessError::StaleReference(_))) => {
                "serviceerror.NotFound"
            }
            Self::History(Error::Persistence(error)) => error.go_type_name(),
            Self::History(Error::Deserialization(_)) => "serialization.DeserializationError",
            Self::History(Error::ObsoleteDispatchBuildId(_)) => {
                "serviceerror.ObsoleteDispatchBuildId"
            }
            Self::History(Error::Machine(hsm::Error::NotRegistered(_))) => "hsm.notRegisteredError",
            Self::History(Error::Machine(_)) => "errors.errorString",
            // Go has no such errors.
            Self::History(Error::NamespaceNotLoaded(_)) => "NamespaceNotLoaded",
            Self::History(Error::NotPorted(_)) => "NotPorted",
            Self::Terminal(_) => "queues.terminalTaskError",
            Self::DestinationDown { .. } => "errors.DestinationDownError",
            Self::Discarded
            | Self::VersionMismatch
            | Self::Retry
            | Self::DependencyNotCompleted => "errors.errorString",
            Self::GivenUp(_) | Self::DeadLetter(_) => "fmt.wrapError",
        };
        name.into()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn classification() {
        let internal: TaskError = ServiceError::internal("x").into();
        assert!(internal.is_internal() && !internal.is_terminal());
        assert_eq!(internal.go_type_name(), "serviceerror.Internal");
        let lost: TaskError = ServiceError::data_loss("x").into();
        assert!(lost.is_terminal() && !lost.has_terminal_type() && !lost.is_internal());
        let stale: TaskError = Error::from(StalenessError::StaleState("x".into())).into();
        assert!(stale.is_terminal());
        let garbage = "error deserializing using Proto3 encoding: x";
        let garbage = PersistenceError::Deserialization(garbage.into());
        let garbage: TaskError = Error::from(garbage).into();
        assert!(garbage.is_terminal() && garbage.has_terminal_type());
        assert_eq!(garbage.go_type_name(), "serialization.DeserializationError");
        let unwritable = PersistenceError::Serialization("x".into());
        assert!(!TaskError::from(Error::from(unwritable)).is_terminal());
        let missing: TaskError = Error::NotPorted("x").into();
        assert!(missing.is_terminal() && missing.has_terminal_type() && missing.is_not_ported());
        assert!(!stale.is_not_ported());
        let busy: TaskError = ServiceError::resource_exhausted(
            ResourceExhaustedCause::BusyWorkflow,
            ResourceExhaustedScope::Namespace,
            "x",
        )
        .into();
        assert!(busy.is_busy_workflow() && busy.is_user_error());
        assert!(TaskError::from(ServiceError::not_found("x")).is_not_found());
        assert_eq!(busy.go_type_name(), "serviceerror.ResourceExhausted");
        let down = TaskError::destination_down("down", Some(busy));
        assert!(down.is_busy_workflow());
        assert_eq!(down.to_string(), "destination down: down\nx");
        assert!(TaskError::from(ServiceError::namespace_handover()).is_namespace_handover());
    }
}
