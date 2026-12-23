//! The service errors matching returns, with the messages of the Go server.

use temporal_common::go::strconv::quote;
use temporal_proto::temporal::api::enums::v1::{ResourceExhaustedCause, ResourceExhaustedScope};

pub type Result<T, E = Error> = std::result::Result<T, E>;

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum Error {
    #[error("{0}")]
    InvalidArgument(String),
    #[error("{0}")]
    NotFound(String),
    #[error("{0}")]
    AlreadyExists(String),
    #[error("{0}")]
    FailedPrecondition(String),
    #[error("{0}")]
    Internal(String),
    #[error("{0}")]
    Unavailable(String),
    #[error("{0}")]
    Aborted(String),
    #[error("{0}")]
    Canceled(String),
    #[error("{0}")]
    DeadlineExceeded(String),
    #[error("{message}")]
    ResourceExhausted {
        cause: ResourceExhaustedCause,
        scope: ResourceExhaustedScope,
        message: String,
    },
    #[error("Task queue has a newer compatible build: {}", quote(default_build_id))]
    NewerBuildExists { default_build_id: String },
    #[error("sticky worker unavailable, please use original task queue.")]
    StickyWorkerUnavailable,
    /// The partition counts the client used are too far from the current ones.
    #[error("{0}")]
    StalePartitionCounts(String),
    /// A conditional write lost: another node owns the task queue now.
    #[error("{0}")]
    ConditionFailed(String),
}

macro_rules! constructors {
    ($($name:ident => $variant:ident),* $(,)?) => {
        impl Error {
            $(pub fn $name(message: impl Into<String>) -> Self {
                Self::$variant(message.into())
            })*
        }
    };
}

constructors! {
    invalid_argument => InvalidArgument,
    not_found => NotFound,
    already_exists => AlreadyExists,
    failed_precondition => FailedPrecondition,
    internal => Internal,
    unavailable => Unavailable,
    aborted => Aborted,
    canceled => Canceled,
    deadline_exceeded => DeadlineExceeded,
    stale_partition_counts => StalePartitionCounts,
    condition_failed => ConditionFailed,
}
