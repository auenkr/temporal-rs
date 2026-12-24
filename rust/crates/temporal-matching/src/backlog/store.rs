//! What a backlog needs from the task manager of the persistence layer.

use std::fmt;
use std::sync::Arc;

use async_trait::async_trait;
use temporal_common::backoff::Throttled;
use temporal_persistence::manager::task::PersistedTaskQueueInfo;
use temporal_proto::temporal::api::enums::v1::ResourceExhaustedCause;
use temporal_proto::temporal::server::api::persistence::v1::AllocatedTaskInfo;

use crate::error::{Error, ErrorKind};
use crate::fair_level::FairLevel;

pub type Result<T, E = StoreError> = std::result::Result<T, E>;

/// Why a request to the database failed.
#[derive(Debug, Clone, PartialEq)]
pub enum StoreError {
    /// Another node has taken the lease of the queue. Go's `persistence.ConditionFailedError`.
    ConditionFailed(String),
    Other(Error),
}

impl StoreError {
    /// What requests get while the queue shuts down. As in Go, it counts as a lost lease.
    pub(super) fn shutting_down() -> Self {
        Self::ConditionFailed("task queue shutting down".to_owned())
    }

    pub(crate) fn canceled() -> Self {
        Self::Other(crate::call::canceled())
    }

    pub fn is_transient(&self) -> bool {
        matches!(self, Self::Other(error) if error.is_persistence_transient())
    }

    pub fn is_canceled(&self) -> bool {
        matches!(self, Self::Other(error) if *error.kind() == ErrorKind::Cancelled)
    }

    /// Whether a write was refused before it got to the database. After any other error it may or
    /// may not have been applied.
    pub(super) fn is_definite(&self) -> bool {
        match self {
            Self::ConditionFailed(_) => true,
            Self::Other(error) => match error.kind() {
                ErrorKind::ResourceExhausted(detail) => matches!(
                    detail.cause(),
                    ResourceExhaustedCause::PersistenceLimit
                        | ResourceExhaustedCause::ConcurrentLimit
                ),
                _ => false,
            },
        }
    }
}

impl fmt::Display for StoreError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ConditionFailed(message) => f.write_str(message),
            Self::Other(error) => error.fmt(f),
        }
    }
}

impl std::error::Error for StoreError {}

impl Throttled for StoreError {
    fn is_throttled(&self) -> bool {
        matches!(self, Self::Other(error) if error.is_resource_exhausted())
    }
}

impl From<Error> for StoreError {
    fn from(error: Error) -> Self {
        Self::Other(error)
    }
}

/// Go has no gRPC status for a lost lease, so clients get an unknown error.
impl From<StoreError> for Error {
    fn from(error: StoreError) -> Self {
        match error {
            StoreError::ConditionFailed(message) => Self::unknown(message),
            StoreError::Other(error) => error,
        }
    }
}

/// The row of a queue.
#[derive(Debug, Clone, PartialEq)]
pub struct QueueId {
    pub namespace_id: String,
    /// The persistence name of the physical queue.
    pub name: String,
    pub task_type: i32,
}

/// The metadata of a queue and the lease it was written with. It keeps the fields of newer servers.
pub type StoredQueue = PersistedTaskQueueInfo;

#[derive(Debug, Clone)]
pub struct NewTask {
    pub task: Arc<AllocatedTaskInfo>,
    pub subqueue: usize,
}

#[derive(Debug, Clone, PartialEq)]
pub struct GetTasks {
    pub subqueue: usize,
    /// Inclusive. The pass is 0 in the tables without fairness.
    pub min: FairLevel,
    pub exclusive_max_id: i64,
    pub page_size: i64,
    /// Whether the page size limits the rows that the database reads.
    pub use_limit: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct CompleteTasks {
    pub subqueue: usize,
    /// Exclusive. The pass is 0 in the tables without fairness.
    pub max: FairLevel,
    pub limit: i64,
    /// If set, deletes only while the queue has this lease.
    pub condition_range_id: Option<i64>,
}

/// The classic tables or the ones for fairness.
#[async_trait]
pub trait TaskStore: Send + Sync {
    /// Fails with a lost lease if the queue exists.
    async fn create_task_queue(&self, queue: &StoredQueue) -> Result<()>;

    /// `None` if the queue does not exist.
    async fn get_task_queue(&self, id: &QueueId) -> Result<Option<StoredQueue>>;

    /// Writes the metadata if the queue still has the previous lease.
    async fn update_task_queue(&self, queue: &StoredQueue, prev_range_id: i64) -> Result<()>;

    /// Writes tasks if the queue still has the lease of `queue`, and with `update_metadata` also
    /// the metadata. Returns whether it wrote the metadata.
    async fn create_tasks(
        &self,
        queue: &StoredQueue,
        tasks: &[NewTask],
        update_metadata: bool,
    ) -> Result<bool>;

    /// The first tasks of a range, in order.
    async fn get_tasks(&self, id: &QueueId, request: &GetTasks) -> Result<Vec<AllocatedTaskInfo>>;

    /// Returns the number of deleted tasks if it is known. Otherwise all below the maximum are
    /// deleted.
    async fn complete_tasks_less_than(
        &self,
        id: &QueueId,
        request: &CompleteTasks,
    ) -> Result<Option<i64>>;
}
