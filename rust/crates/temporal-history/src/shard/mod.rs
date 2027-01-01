//! History shards (`go/service/history/shard`): who owns them, and all writes to them.
//!
//! A host owns a shard while the range ID in the database is the one it set. Every write is
//! conditional on the range ID, so a host that lost a shard cannot write to it any more, whether
//! it knows that already or not. The rules that keep queues from missing tasks are:
//!
//! - Task IDs start with the range ID, and the shard assigns them when it writes. A new range ID is
//!   written only after all writes with the old one ended.
//! - If the result of a write is not known, the write may still take effect later. The shard then
//!   takes a new range ID, which makes that impossible, before it accepts other writes. Until then
//!   the keys of the write hold back the queues, see [`keys`].
//!
//! [`context`] has the state machine, [`write`] the writes, [`info`] the persistent state of
//! queues, and [`controller`] decides which shards this host has.

mod business_id;
mod config;
mod context;
mod controller;
mod finalizer;
mod handover;
mod info;
mod keys;
mod ownership;
mod quota;
mod replication_cleanup;
mod util;
mod write;

#[cfg(test)]
mod tests;

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use async_trait::async_trait;
use temporal_common::clock::TimeSource;
use temporal_common::metrics::Handler;
use temporal_common::quotas::RateLimiter;
use temporal_namespace::{Metadata, Namespace, Registry};
use temporal_persistence::PersistenceError;
use temporal_persistence::manager::execution::{
    ConflictResolveWorkflowExecutionRequest, CreateWorkflowExecutionRequest, ExecutionManager,
    GetCurrentExecutionResponse, GetWorkflowExecutionResponse, SetWorkflowExecutionRequest,
    ToHistoryTask, UpdateWorkflowExecutionRequest,
};
use temporal_persistence::manager::history::{
    AppendHistoryNodesRequest, AppendRawHistoryNodesRequest,
};
use temporal_persistence::manager::shard::ShardManager;
use temporal_persistence::manager::stats::MutableStateStatistics;
use temporal_persistence::types::{
    GetHistoryTasksRequest, GetHistoryTasksResponse, HistoryTask, WorkflowKeyRequest,
};
use temporal_proto::temporal::server::api::historyservice::v1::{
    HandoverNamespaceInfo, ShardReplicationStatusPerCluster,
};
use temporal_proto::temporal::server::api::persistence::v1::{QueueReaderState, QueueState};

pub use config::{Config, RANGE_SIZE_BITS};
pub use context::{CloseCallback, ShardImpl};

pub struct RequiredReaders {
    pub(crate) cluster: i64,
    pub(crate) target_count: i32,
    pub(crate) ids: Vec<i64>,
    pub(crate) tiered: bool,
    new: bool,
}
pub use controller::{ControllableShard, Controller, ShardFactory, ShardImplFactory};
pub use finalizer::{Callback as FinalizerCallback, Finalizer, FinalizerError};
pub use handover::PENDING_MAX_REPLICATION_TASK_ID;
pub use keys::{SCHEDULED_TASK_MIN_PRECISION, definitely_failed};
pub use quota::{QuotaScaler, ShardCount};
pub use util::{
    cluster_shard_of_reader, from_persistence_task_key, replication_reader_id,
    to_persistence_task_key,
};

use crate::error::{Error, Result};

pub(crate) fn required_cursor(
    info: &temporal_proto::temporal::server::api::persistence::v1::ShardInfo,
    reader: i64,
    limits: [i64; 3],
    tiered: bool,
) -> Result<i64> {
    let state = info
        .queue_states
        .get(&Category::REPLICATION.id)
        .and_then(|queue| queue.reader_states.get(&reader))
        .ok_or_else(|| Error::unavailable("missing required replication reader"))?;
    if state.scopes.len() != if tiered { 3 } else { 1 } {
        return Err(Error::unavailable("missing required replication scopes"));
    }
    let positions = crate::handler::replication_positions(state)
        .map_err(|_| Error::unavailable("invalid required replication scopes"))?;
    if positions
        .iter()
        .zip(limits)
        .any(|(id, limit)| !(1..=limit).contains(id))
        || (!tiered && *state != crate::handler::replication_checkpoint(positions[0]))
    {
        return Err(Error::unavailable("invalid required replication reader"));
    }
    Ok(positions[0])
}
use crate::events::EventCache;
use crate::tasks::{
    Category, CategoryRegistry, DeleteStage, Key, Task, WorkflowKey, serialization,
};
use crate::time::Time;
use crate::workflow::mutable_state::Shard;

pub type TaskMap = BTreeMap<Category, Vec<Task>>;

impl ToHistoryTask for Task {
    fn to_history_task(&self) -> Result<HistoryTask, PersistenceError> {
        let blob = serialization::serialize(self)
            .map_err(|error| PersistenceError::Serialization(error.to_string()))?;
        Ok(HistoryTask {
            key: self.key(),
            blob,
        })
    }
}

/// Processes the requests and tasks of a shard. It exists from the first time that the shard is
/// acquired until the shard stops.
#[async_trait]
pub trait Engine: Send + Sync {
    fn replication_poll_end(&self, high: i64, _now: Time, _refresh: Time) -> i64 {
        high
    }
    fn max_replication_task(&self) -> Option<(i64, Time)> {
        None
    }
    fn workflows(&self) -> Option<&crate::engine::WorkflowApi> {
        None
    }
    /// Tells the queues that there may be new tasks. Must not block.
    fn notify_new_tasks(&self, tasks: &TaskMap);
    async fn stop(&self);
}

#[async_trait]
pub trait EngineFactory: Send + Sync {
    /// Creates and starts the engine. The engine must not keep the shard after
    /// [`Engine::stop`].
    async fn create_engine(&self, shard: Arc<dyn ShardContext>) -> Arc<dyn Engine>;
}

/// What all shards of a host share.
pub struct ShardServices {
    pub config: Config,
    pub time_source: Arc<dyn TimeSource>,
    pub metrics: Handler,
    pub namespaces: Arc<Registry>,
    pub clusters: Arc<Metadata>,
    pub categories: CategoryRegistry,
    pub shard_manager: ShardManager,
    pub execution_manager: ExecutionManager,
    /// The cache for all shards if `history.enableHostLevelEventsCache` is on.
    pub host_event_cache: Option<Arc<EventCache>>,
    pub engine_factory: Arc<dyn EngineFactory>,
    /// The address of this host in the membership ring.
    pub host_identity: String,
    /// Writes to a shard must not overlap. Cassandra needs this.
    pub serialize_writes: bool,
}

/// The size of a run after a write, and what the shard changed in its execution info.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Written {
    pub workflow_timeouts: Vec<Task>,
    pub stats: MutableStateStatistics,
    pub close_transfer_task_id: Option<i64>,
    pub close_visibility_task_id: Option<i64>,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct WrittenUpdate {
    pub updated: Written,
    pub new: Option<Written>,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct WrittenConflictResolve {
    pub reset: MutableStateStatistics,
    pub new: Option<MutableStateStatistics>,
    pub current: Option<MutableStateStatistics>,
}

#[derive(Clone, Debug)]
pub struct AddTasksRequest {
    pub namespace_id: String,
    pub workflow_id: String,
    pub archetype_id: u32,
    pub tasks: TaskMap,
}

#[derive(Clone, Debug)]
pub struct DeleteWorkflowExecution {
    pub key: WorkflowKey,
    pub archetype_id: u32,
    pub last_write_version: i64,
    /// Empty if the run has no history.
    pub branch_token: Vec<u8>,
    pub close_visibility_task_id: i64,
    pub close_time: Time,
    pub start_time: Time,
    pub create_time: Time,
    pub is_retention_delete: bool,
}

/// A shard that this host owns, or owned until recently.
///
/// The shard sets the shard ID, the range ID and the keys of tasks in requests. Writes complete
/// even if the caller stops waiting, and engines are notified of the new tasks before a write
/// returns.
///
/// If a write fails, [`definitely_failed`] tells whether it may have taken effect. All cached state
/// of the workflow has to be dropped then.
#[async_trait]
pub trait ShardContext: Shard {
    fn shard_id(&self) -> i32;
    fn required_readers(&self) -> Option<&RequiredReaders> {
        None
    }
    /// Identifies this shard object in the database and the caches. Every one has another owner.
    fn owner(&self) -> &str;
    fn range_id(&self) -> i64;
    /// Whether the shard is owned, or may become so. Never turns true again.
    fn is_valid(&self) -> bool;
    /// Resolves when shutdown or loss of ownership starts.
    async fn wait_for_shutdown(&self);
    fn services(&self) -> &ShardServices;
    fn event_cache(&self) -> &Arc<EventCache>;
    /// Runs when the shard stops.
    fn finalizer(&self) -> &Finalizer;
    /// Waits until the shard is acquired for the first time. Fails if the shard stops.
    async fn engine(&self) -> Result<Arc<dyn Engine>>;
    /// Checks with the database.
    async fn assert_ownership(&self) -> Result<()>;
    /// Stops the shard as if a write had found another owner.
    fn unload_for_ownership_lost(&self);

    async fn create_workflow_execution(
        &self,
        request: CreateWorkflowExecutionRequest<Task>,
    ) -> Result<Written>;
    async fn update_workflow_execution(
        &self,
        request: UpdateWorkflowExecutionRequest<Task>,
    ) -> Result<WrittenUpdate>;
    async fn conflict_resolve_workflow_execution(
        &self,
        request: ConflictResolveWorkflowExecutionRequest<Task>,
    ) -> Result<WrittenConflictResolve>;
    async fn publish_reset_signal(
        &self,
        _request: ConflictResolveWorkflowExecutionRequest<Task>,
    ) -> Result<WrittenConflictResolve> {
        Err(Error::NotPorted("atomic reset publication"))
    }
    async fn set_workflow_execution(
        &self,
        request: SetWorkflowExecutionRequest<Task>,
    ) -> Result<()>;
    async fn add_tasks(&self, request: AddTasksRequest) -> Result<()>;
    /// Gives tasks of the memory queue to the engine. They are not written.
    fn add_memory_task(&self, task: Task) -> Result<()>;
    /// Repeat it with the same `stage` until it succeeds.
    async fn delete_workflow_execution(
        &self,
        request: DeleteWorkflowExecution,
        stage: &mut DeleteStage,
    ) -> Result<()>;
    /// Returns the size of the events.
    async fn append_history_events(
        &self,
        namespace_id: &str,
        request: AppendHistoryNodesRequest,
    ) -> Result<usize>;
    async fn append_raw_history_events(
        &self,
        request: AppendRawHistoryNodesRequest,
    ) -> Result<usize>;

    async fn get_current_execution(
        &self,
        request: WorkflowKeyRequest,
    ) -> Result<GetCurrentExecutionResponse>;
    async fn get_workflow_execution(
        &self,
        request: WorkflowKeyRequest,
    ) -> Result<GetWorkflowExecutionResponse>;
    async fn get_history_tasks(
        &self,
        request: GetHistoryTasksRequest,
    ) -> Result<GetHistoryTasksResponse>;

    /// The key below which queues can read. Later tasks have larger keys. Panics before the shard
    /// is acquired for the first time.
    fn queue_exclusive_high_read_watermark(&self, category: Category) -> Key;
    fn queue_state(&self, category: Category) -> Option<QueueState>;
    /// Written only now and then, depending on the time and on the number of completed tasks.
    async fn set_queue_state(
        &self,
        category: Category,
        tasks_completed: usize,
        state: QueueState,
    ) -> Result<()>;
    async fn update_replication_queue_reader_state(
        &self,
        reader_id: i64,
        state: QueueReaderState,
    ) -> Result<()>;
    /// -1 if there is none.
    fn replicator_dlq_ack_level(&self, source_cluster: &str) -> i64;
    async fn update_replicator_dlq_ack_level(
        &self,
        source_cluster: &str,
        ack_level: i64,
    ) -> Result<()>;

    /// The time up to which another cluster sent its changes, or the time of this cluster.
    fn current_time(&self, cluster: &str) -> Time;
    /// Panics for the current cluster.
    fn set_current_time(&self, cluster: &str, time: Time);
    /// Advance the remote clock and wake standby processors even on a stale report.
    async fn sync_remote_time(&self, cluster: &str, time: Time) -> Result<()> {
        let engine = self.engine().await?;
        if cluster == self.services().clusters.current_cluster_name() {
            // Match the Go service error interceptor without panicking under the shard lock.
            return Err(Error::internal(
                "panic: Cannot set current time for current cluster",
            ));
        }
        self.set_current_time(cluster, time);
        let wake = self
            .services()
            .categories
            .iter()
            .map(|category| (category, Vec::new()))
            .collect();
        engine.notify_new_tasks(&wake);
        Ok(())
    }
    fn update_remote_cluster_info(&self, cluster: &str, ack_task_id: i64, ack_time: Time);
    fn update_remote_reader_info(
        &self,
        reader_id: i64,
        ack_task_id: i64,
        ack_time: Time,
    ) -> Result<()>;
    /// For all clusters if none are given.
    fn replication_status(
        &self,
        clusters: &[String],
    ) -> (
        HashMap<String, ShardReplicationStatusPerCluster>,
        HashMap<String, HandoverNamespaceInfo>,
    );
    fn update_handover_namespace(&self, namespace: &Namespace, deleted: bool);

    /// `None` if there is no limit.
    fn business_id_reuse_rate_limiter(
        &self,
        namespace: &str,
        business_id: &str,
        archetype_id: u32,
    ) -> Option<Arc<dyn RateLimiter>>;
}

/// `IsShardOwnershipLostError`
pub fn is_shard_ownership_lost(error: &Error) -> bool {
    use temporal_common::error::ErrorKind;
    match error {
        Error::Persistence(PersistenceError::ShardOwnershipLost { .. }) => true,
        Error::Service(error) => matches!(error.kind(), ErrorKind::ShardOwnershipLost(_)),
        _ => false,
    }
}
