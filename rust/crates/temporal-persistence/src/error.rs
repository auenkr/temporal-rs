use std::collections::HashMap;

use chrono::{DateTime, Utc};
use temporal_common::error::ServiceError;
use temporal_proto::temporal::api::enums::v1::{ResourceExhaustedCause, ResourceExhaustedScope};
use thiserror::Error;

use crate::wire::RequestIdInfo;

pub type Result<T, E = PersistenceError> = std::result::Result<T, E>;

/// Details of the current run, returned when a write to the current record is refused.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct CurrentWorkflowConditionFailed {
    pub msg: String,
    pub request_ids: HashMap<String, RequestIdInfo>,
    pub run_id: String,
    pub first_execution_run_id: String,
    pub state: i32,
    pub status: i32,
    pub last_write_version: i64,
    pub start_time: Option<DateTime<Utc>>,
}

/// Every error a store can return. Variants map one to one to the Go error types callers switch on.
#[derive(Clone, Debug, Error, PartialEq)]
pub enum PersistenceError {
    /// Two concurrent writes failed. Like Go errors.Join, retain both typed
    /// causes in store order, independent of their completion order.
    #[error("{primary}\n{secondary}")]
    Joined {
        primary: Box<Self>,
        secondary: Box<Self>,
    },
    // go/common/persistence/data_interfaces.go
    #[error("{0}")]
    InvalidPersistenceRequest(String),
    #[error("{0}")]
    AppendHistoryTimeout(String),
    #[error("{}", .0.msg)]
    CurrentWorkflowConditionFailed(Box<CurrentWorkflowConditionFailed>),
    #[error("{msg}")]
    WorkflowConditionFailed {
        msg: String,
        next_event_id: i64,
        db_record_version: i64,
    },
    #[error("{msg}")]
    WorkflowRunAlreadyExists {
        msg: String,
        run_id: String,
        status: i32,
    },
    #[error("{0}")]
    ConditionFailed(String),
    #[error("{0}")]
    ShardAlreadyExist(String),
    #[error("{msg}")]
    ShardOwnershipLost { shard_id: i32, msg: String },
    #[error("{0}")]
    Timeout(String),
    #[error("{0}")]
    TransactionSizeLimit(String),

    // go.temporal.io/api/serviceerror
    #[error("{0}")]
    Unavailable(String),
    #[error("{0}")]
    NotFound(String),
    #[error("Namespace {0} is not found.")]
    NamespaceNotFound(String),
    #[error("{0}")]
    NamespaceAlreadyExists(String),
    #[error("{0}")]
    Internal(String),
    #[error("{0}")]
    InvalidArgument(String),
    #[error("{0}")]
    FailedPrecondition(String),
    #[error("{0}")]
    Unimplemented(String),
    #[error("{msg}")]
    ResourceExhausted {
        cause: ResourceExhaustedCause,
        scope: ResourceExhaustedScope,
        msg: String,
    },
    #[error("{0}")]
    DataLoss(String),

    /// Go's `ErrQueueAlreadyExists`, with context appended.
    #[error("queue already exists: {0}")]
    QueueAlreadyExists(String),
    /// A blob that cannot be decoded. Retrying does not help.
    #[error("{0}")]
    Deserialization(String),
    /// A message that cannot be written without losing data.
    #[error("{0}")]
    Serialization(String),
    /// A newer server wrote this message, and writing the change would lose or misplace fields that
    /// this version does not know. Retrying does not help.
    #[error(
        "cannot write {message}: a newer server wrote it, and an element of {field} with unknown \
         fields was changed and cannot be identified"
    )]
    UnknownFieldsConflict { message: String, field: String },
    /// The caller's deadline passed or the call was cancelled. Not wrapped as `Unavailable`, so
    /// callers can skip retries.
    #[error("{0}")]
    DeadlineExceeded(String),
    /// Go errors with no type of their own (`errors.New`, `fmt.Errorf`).
    #[error("{0}")]
    Other(String),
}

/// The message of Go's `context.Canceled`.
const CANCELLED: &str = "context canceled";

pub const NEXUS_TABLE_VERSION_CONFLICT: &str = "nexus endpoints table version mismatch";
pub const NEXUS_ENDPOINT_VERSION_CONFLICT: &str = "nexus endpoint version mismatch";

impl PersistenceError {
    pub fn nexus_table_version_conflict() -> Self {
        Self::FailedPrecondition(NEXUS_TABLE_VERSION_CONFLICT.into())
    }

    pub fn nexus_endpoint_version_conflict() -> Self {
        Self::FailedPrecondition(NEXUS_ENDPOINT_VERSION_CONFLICT.into())
    }

    pub fn cancelled() -> Self {
        Self::DeadlineExceeded(CANCELLED.into())
    }

    pub fn is_cancelled(&self) -> bool {
        matches!(self, Self::DeadlineExceeded(msg) if msg == CANCELLED)
    }

    /// The name of the Go type, as in metrics.
    pub fn go_type_name(&self) -> &'static str {
        match self {
            Self::Joined { .. } => "errors.joinError",
            Self::InvalidPersistenceRequest(_) => "persistence.InvalidPersistenceRequestError",
            Self::AppendHistoryTimeout(_) => "persistence.AppendHistoryTimeoutError",
            Self::CurrentWorkflowConditionFailed(_) => {
                "persistence.CurrentWorkflowConditionFailedError"
            }
            Self::WorkflowConditionFailed { .. } => "persistence.WorkflowConditionFailedError",
            Self::WorkflowRunAlreadyExists { .. } => "persistence.WorkflowRunAlreadyExistsError",
            Self::ConditionFailed(_) => "persistence.ConditionFailedError",
            Self::ShardAlreadyExist(_) => "persistence.ShardAlreadyExistError",
            Self::ShardOwnershipLost { .. } => "persistence.ShardOwnershipLostError",
            Self::Timeout(_) => "persistence.TimeoutError",
            Self::TransactionSizeLimit(_) => "persistence.TransactionSizeLimitError",
            Self::Unavailable(_) => "serviceerror.Unavailable",
            Self::NotFound(_) => "serviceerror.NotFound",
            Self::NamespaceNotFound(_) => "serviceerror.NamespaceNotFound",
            Self::NamespaceAlreadyExists(_) => "serviceerror.NamespaceAlreadyExists",
            Self::Internal(_) => "serviceerror.Internal",
            Self::InvalidArgument(_) => "serviceerror.InvalidArgument",
            Self::FailedPrecondition(_) => "serviceerror.FailedPrecondition",
            Self::Unimplemented(_) => "serviceerror.Unimplemented",
            Self::ResourceExhausted { .. } => "serviceerror.ResourceExhausted",
            Self::DataLoss(_) => "serviceerror.DataLoss",
            Self::Deserialization(_) => "serialization.DeserializationError",
            Self::Serialization(_) => "serialization.SerializationError",
            Self::UnknownFieldsConflict { .. } => "persistence.UnknownFieldsConflict",
            Self::DeadlineExceeded(_) if self.is_cancelled() => "context.Canceled",
            Self::DeadlineExceeded(_) => "context.DeadlineExceeded",
            Self::QueueAlreadyExists(_) | Self::Other(_) => "errors.errorString",
        }
    }

    /// Go's `IsConflictErr`.
    pub fn is_conflict(&self) -> bool {
        matches!(
            self,
            Self::CurrentWorkflowConditionFailed(_)
                | Self::WorkflowConditionFailed { .. }
                | Self::WorkflowRunAlreadyExists { .. }
                | Self::ConditionFailed(_)
        )
    }
}

impl From<uuid::Error> for PersistenceError {
    fn from(e: uuid::Error) -> Self {
        Self::Other(e.to_string())
    }
}

/// Go's service errors keep their type. The types of the persistence package have none, so they
/// become `Unknown`, as in a Go service that returns them from a handler. The history service
/// converts some of them first (`convertError` in `service/history/handler.go`). Go's
/// `ServiceErrorInterceptor` turns the errors of its codecs into `DataLoss`.
impl From<PersistenceError> for ServiceError {
    fn from(error: PersistenceError) -> Self {
        use PersistenceError as E;
        let msg = error.to_string();
        match error {
            E::Unavailable(_) => Self::unavailable(msg),
            E::NotFound(_) => Self::not_found(msg),
            E::NamespaceNotFound(namespace) => Self::namespace_not_found(namespace),
            E::NamespaceAlreadyExists(_) => Self::namespace_already_exists(msg),
            E::Internal(_) => Self::internal(msg),
            E::InvalidArgument(_) => Self::invalid_argument(msg),
            // Clients and handlers do not retry it.
            E::FailedPrecondition(_) | E::UnknownFieldsConflict { .. } => {
                Self::failed_precondition(msg)
            }
            E::Unimplemented(_) => Self::unimplemented(msg),
            E::ResourceExhausted { cause, scope, .. } => {
                Self::resource_exhausted(cause, scope, msg)
            }
            E::DataLoss(_) | E::Serialization(_) => Self::data_loss(msg),
            // The variant also has errors that are of other types in Go, such as that for an unknown
            // encoding. Only the text tells them apart. Go looks into wrapped errors too.
            E::Deserialization(_) if msg.contains("error deserializing using ") => {
                Self::data_loss(msg)
            }
            E::DeadlineExceeded(_) => Self::deadline_exceeded(msg),
            // serviceerror.ToStatus uses the first typed cause in errors.Join
            // order and replaces its message with the complete joined text.
            E::Joined { primary, secondary } => {
                let first = Self::from(*primary);
                if matches!(first.kind(), temporal_common::error::ErrorKind::Unknown) {
                    Self::from(*secondary).with_message(msg)
                } else {
                    first.with_message(msg)
                }
            }
            E::InvalidPersistenceRequest(_)
            | E::AppendHistoryTimeout(_)
            | E::CurrentWorkflowConditionFailed(_)
            | E::WorkflowConditionFailed { .. }
            | E::WorkflowRunAlreadyExists { .. }
            | E::ConditionFailed(_)
            | E::ShardAlreadyExist(_)
            | E::ShardOwnershipLost { .. }
            | E::Timeout(_)
            | E::TransactionSizeLimit(_)
            | E::QueueAlreadyExists(_)
            | E::Deserialization(_)
            | E::Other(_) => Self::unknown(msg),
        }
    }
}

#[cfg(test)]
mod tests {
    use temporal_common::error::ErrorKind;

    use super::*;

    #[test]
    fn service_errors_keep_their_kind() {
        let missing: ServiceError = PersistenceError::NamespaceNotFound("ns".into()).into();
        assert!(matches!(missing.kind(), ErrorKind::NamespaceNotFound(d) if d.namespace == "ns"));
        assert_eq!(missing.message(), "Namespace ns is not found.");

        let limited: ServiceError = PersistenceError::ResourceExhausted {
            cause: ResourceExhaustedCause::PersistenceLimit,
            scope: ResourceExhaustedScope::System,
            msg: "System Persistence Max QPS Reached.".into(),
        }
        .into();
        assert!(limited.is_system_resource_exhausted());

        let conflict: ServiceError = PersistenceError::ConditionFailed("lost".into()).into();
        assert_eq!(
            (conflict.kind(), conflict.message()),
            (&ErrorKind::Unknown, "lost")
        );

        let kind = |text: &str| {
            let error = ServiceError::from(PersistenceError::Deserialization(text.into()));
            error.kind().clone()
        };
        let garbage = "error deserializing using Proto3 encoding: bad";
        assert_eq!(kind(garbage), ErrorKind::DataLoss);
        assert_eq!(
            kind("unknown or unsupported encoding type"),
            ErrorKind::Unknown
        );
    }
}
