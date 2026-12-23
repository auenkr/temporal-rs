use std::collections::HashMap;

use chrono::{DateTime, Utc};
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
    #[error("{0}")]
    ResourceExhausted(String),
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
    /// The caller's deadline passed or the call was cancelled. Not wrapped as `Unavailable`, so
    /// callers can skip retries.
    #[error("{0}")]
    DeadlineExceeded(String),
    /// Go errors with no type of their own (`errors.New`, `fmt.Errorf`).
    #[error("{0}")]
    Other(String),
}

pub const NEXUS_TABLE_VERSION_CONFLICT: &str = "nexus endpoints table version mismatch";
pub const NEXUS_ENDPOINT_VERSION_CONFLICT: &str = "nexus endpoint version mismatch";

impl PersistenceError {
    pub fn nexus_table_version_conflict() -> Self {
        Self::FailedPrecondition(NEXUS_TABLE_VERSION_CONFLICT.into())
    }

    pub fn nexus_endpoint_version_conflict() -> Self {
        Self::FailedPrecondition(NEXUS_ENDPOINT_VERSION_CONFLICT.into())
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
