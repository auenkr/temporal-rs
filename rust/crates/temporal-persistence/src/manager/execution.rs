//! Mutable state, current records and history tasks (`execution_manager.go`). History branches are
//! in [`super::history`].
//!
//! History tasks stay serialized here. After reading one, set its visibility time to the fire time
//! of the key, unless that is the epoch, and its task ID to that of the key: Go does both, and the
//! blob can have other values.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use prost::{Message, Name};
use temporal_proto::temporal::api::history::v1::HistoryEvent;
use temporal_proto::temporal::server::api::persistence::v1 as pb;

use super::history::{AppendHistoryNodesRequest, TrimHistoryBranchRequest};
use super::history_branch::build_garbage_cleanup_info;
use super::stats::{HistoryStatistics, MutableStateStatistics};
use super::xdc_cache::{XdcCache, XdcCacheKey, XdcCacheValue, version_history_of_event};
use super::{Call, Calls, validate};
use crate::blob::DataBlob;
use crate::error::{PersistenceError, Result};
use crate::serialization::{
    self, FIRST_EVENT_ID, Stored, deserialize_stored_events, encode, serialize_events,
};
use crate::store::ExecutionStore;
use crate::tasks::{Category, Key};
use crate::types::{
    self, AddHistoryTasksRequest, ArchetypeId, CompleteHistoryTaskRequest,
    ConflictResolveWorkflowMode, CreateWorkflowMode, DeleteReplicationTaskFromDlqRequest,
    GetHistoryTasksRequest, GetHistoryTasksResponse, GetReplicationTasksFromDlqRequest,
    HistoryTask, HistoryTasks, PageRequest, RangeCompleteHistoryTasksRequest,
    RangeDeleteReplicationTaskFromDlqRequest, UNSPECIFIED_ARCHETYPE_ID, UpdateWorkflowMode,
    WorkflowKeyRequest, workflow_archetype_id,
};
use crate::version_history;

#[derive(Clone)]
pub struct ExecutionOptions {
    /// `system.transactionSizeLimit`: the maximum size of an event batch.
    pub transaction_size_limit: Arc<dyn Fn() -> usize + Send + Sync>,
    /// `history.enableBestEffortDeleteTasksOnWorkflowUpdate`.
    pub best_effort_delete_tasks: Arc<dyn Fn() -> bool + Send + Sync>,
    pub xdc_cache: Option<Arc<dyn XdcCache>>,
}

impl Default for ExecutionOptions {
    fn default() -> Self {
        Self {
            transaction_size_limit: Arc::new(|| 4 * 1024 * 1024),
            best_effort_delete_tasks: Arc::new(|| false),
            xdc_cache: None,
        }
    }
}

/// Events that are written together with mutable state.
#[derive(Clone, Debug, PartialEq)]
pub struct WorkflowEvents {
    pub namespace_id: String,
    pub workflow_id: String,
    pub run_id: String,
    pub branch_token: Vec<u8>,
    pub prev_transaction_id: i64,
    pub transaction_id: i64,
    /// One batch. Must not be empty.
    pub events: Vec<Stored<HistoryEvent>>,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct ChasmNode {
    pub metadata: Stored<pb::ChasmNodeMetadata>,
    pub data: Option<DataBlob>,
}

/// A task of the history service as part of a write. The default is a task that is serialized
/// already; the history service passes its own type, whose keys are complete at this point.
pub trait ToHistoryTask: Send + Sync {
    fn to_history_task(&self) -> Result<HistoryTask>;
}

impl ToHistoryTask for HistoryTask {
    fn to_history_task(&self) -> Result<HistoryTask> {
        Ok(self.clone())
    }
}

pub fn history_tasks<T: ToHistoryTask>(tasks: &BTreeMap<Category, Vec<T>>) -> Result<HistoryTasks> {
    tasks
        .iter()
        .map(|(category, tasks)| {
            let tasks = tasks
                .iter()
                .map(T::to_history_task)
                .collect::<Result<_>>()?;
            Ok((*category, tasks))
        })
        .collect()
}

/// Changes to a run.
#[derive(Clone, Debug, PartialEq)]
pub struct WorkflowMutation<T = HistoryTask> {
    pub execution_info: Stored<pb::WorkflowExecutionInfo>,
    pub execution_state: Stored<pb::WorkflowExecutionState>,
    pub next_event_id: i64,

    pub upsert_activity_infos: BTreeMap<i64, Stored<pb::ActivityInfo>>,
    pub delete_activity_infos: BTreeSet<i64>,
    pub upsert_timer_infos: BTreeMap<String, Stored<pb::TimerInfo>>,
    pub delete_timer_infos: BTreeSet<String>,
    pub upsert_child_execution_infos: BTreeMap<i64, Stored<pb::ChildExecutionInfo>>,
    pub delete_child_execution_infos: BTreeSet<i64>,
    pub upsert_request_cancel_infos: BTreeMap<i64, Stored<pb::RequestCancelInfo>>,
    pub delete_request_cancel_infos: BTreeSet<i64>,
    pub upsert_signal_infos: BTreeMap<i64, Stored<pb::SignalInfo>>,
    pub delete_signal_infos: BTreeSet<i64>,
    pub upsert_chasm_nodes: BTreeMap<String, ChasmNode>,
    pub delete_chasm_nodes: BTreeSet<String>,
    pub upsert_signal_requested_ids: BTreeSet<String>,
    pub delete_signal_requested_ids: BTreeSet<String>,
    pub new_buffered_events: Vec<Stored<HistoryEvent>>,
    pub clear_buffered_events: bool,

    pub tasks: BTreeMap<Category, Vec<T>>,
    /// Deleted after a successful update if the option for it is on.
    pub best_effort_delete_tasks: BTreeMap<Category, Vec<Key>>,

    /// Expected next event ID, used only when `db_record_version` is 0.
    pub condition: i64,
    pub db_record_version: i64,
    pub checksum: Option<pb::Checksum>,
}

/// The whole state of a run.
#[derive(Clone, Debug, PartialEq)]
pub struct WorkflowSnapshot<T = HistoryTask> {
    pub execution_info: Stored<pb::WorkflowExecutionInfo>,
    pub execution_state: Stored<pb::WorkflowExecutionState>,
    pub next_event_id: i64,

    pub activity_infos: BTreeMap<i64, Stored<pb::ActivityInfo>>,
    pub timer_infos: BTreeMap<String, Stored<pb::TimerInfo>>,
    pub child_execution_infos: BTreeMap<i64, Stored<pb::ChildExecutionInfo>>,
    pub request_cancel_infos: BTreeMap<i64, Stored<pb::RequestCancelInfo>>,
    pub signal_infos: BTreeMap<i64, Stored<pb::SignalInfo>>,
    pub chasm_nodes: BTreeMap<String, ChasmNode>,
    pub signal_requested_ids: BTreeSet<String>,

    pub tasks: BTreeMap<Category, Vec<T>>,

    /// Expected next event ID, used only when `db_record_version` is 0.
    pub condition: i64,
    pub db_record_version: i64,
    pub checksum: Option<pb::Checksum>,
}

/// Mutable state as it was read.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct WorkflowMutableState {
    pub activity_infos: BTreeMap<i64, Stored<pb::ActivityInfo>>,
    pub timer_infos: BTreeMap<String, Stored<pb::TimerInfo>>,
    pub child_execution_infos: BTreeMap<i64, Stored<pb::ChildExecutionInfo>>,
    pub request_cancel_infos: BTreeMap<i64, Stored<pb::RequestCancelInfo>>,
    pub signal_infos: BTreeMap<i64, Stored<pb::SignalInfo>>,
    pub chasm_nodes: BTreeMap<String, ChasmNode>,
    pub signal_requested_ids: BTreeSet<String>,
    pub execution_info: Stored<pb::WorkflowExecutionInfo>,
    pub execution_state: Stored<pb::WorkflowExecutionState>,
    pub next_event_id: i64,
    pub buffered_events: Vec<Stored<HistoryEvent>>,
    pub checksum: Option<pb::Checksum>,
}

/// Successful writes add the size of the new events to `execution_stats.history_size` of each
/// execution info in the request. Failed ones leave it unchanged.
#[derive(Clone, Debug, PartialEq)]
pub struct CreateWorkflowExecutionRequest<T = HistoryTask> {
    pub shard_id: i32,
    pub range_id: i64,
    pub archetype_id: ArchetypeId,
    pub mode: CreateWorkflowMode,
    /// The run of the current record to replace, for `UpdateCurrent`.
    pub previous_run_id: String,
    pub previous_last_write_version: i64,
    /// Fail with `WorkflowRunAlreadyExists` if the run exists.
    pub check_run_already_exists: bool,
    pub new_workflow_snapshot: WorkflowSnapshot<T>,
    pub new_workflow_events: Vec<WorkflowEvents>,
}

/// See [`CreateWorkflowExecutionRequest`] for the history size.
#[derive(Clone, Debug, PartialEq)]
pub struct UpdateWorkflowExecutionRequest<T = HistoryTask> {
    pub shard_id: i32,
    pub range_id: i64,
    pub archetype_id: ArchetypeId,
    pub mode: UpdateWorkflowMode,
    /// Fail with `WorkflowRunAlreadyExists` if the new run exists.
    pub check_run_already_exists: bool,
    pub update_workflow_mutation: WorkflowMutation<T>,
    pub update_workflow_events: Vec<WorkflowEvents>,
    pub new_workflow_snapshot: Option<WorkflowSnapshot<T>>,
    pub new_workflow_events: Vec<WorkflowEvents>,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct UpdateWorkflowExecutionResponse {
    pub update_stats: MutableStateStatistics,
    pub new_stats: Option<MutableStateStatistics>,
}

/// See [`CreateWorkflowExecutionRequest`] for the history size.
#[derive(Clone, Debug, PartialEq)]
pub struct ConflictResolveWorkflowExecutionRequest<T = HistoryTask> {
    pub shard_id: i32,
    pub range_id: i64,
    pub archetype_id: ArchetypeId,
    pub mode: ConflictResolveWorkflowMode,
    pub reset_workflow_snapshot: WorkflowSnapshot<T>,
    pub reset_workflow_events: Vec<WorkflowEvents>,
    pub new_workflow_snapshot: Option<WorkflowSnapshot<T>>,
    pub new_workflow_events: Vec<WorkflowEvents>,
    pub current_workflow_mutation: Option<WorkflowMutation<T>>,
    pub current_workflow_events: Vec<WorkflowEvents>,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct ConflictResolveWorkflowExecutionResponse {
    pub reset_stats: MutableStateStatistics,
    pub new_stats: Option<MutableStateStatistics>,
    pub current_stats: Option<MutableStateStatistics>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct SetWorkflowExecutionRequest<T = HistoryTask> {
    pub shard_id: i32,
    pub range_id: i64,
    pub archetype_id: ArchetypeId,
    pub set_workflow_snapshot: WorkflowSnapshot<T>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct GetWorkflowExecutionResponse {
    pub state: WorkflowMutableState,
    pub db_record_version: i64,
    pub stats: MutableStateStatistics,
}

#[derive(Clone, Debug, PartialEq)]
pub struct GetCurrentExecutionResponse {
    pub run_id: String,
    pub start_request_id: String,
    pub state: i32,
    pub status: i32,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct ListConcreteExecutionsResponse {
    pub states: Vec<WorkflowMutableState>,
    pub next_page_token: Vec<u8>,
}

#[derive(Clone)]
pub struct ExecutionManager {
    pub(super) store: Arc<dyn ExecutionStore>,
    pub(super) calls: Calls,
    pub(super) options: ExecutionOptions,
}

/// Serialized event batches of one run.
#[derive(Default)]
struct EventBatches {
    requests: Vec<types::AppendHistoryNodesRequest>,
    cache: Vec<(XdcCacheKey, XdcCacheValue)>,
    history: HistoryStatistics,
}

impl EventBatches {
    fn size_diff(&self) -> i64 {
        self.history.size_diff as i64
    }
}

fn workflow_execution_not_found(workflow_id: &str, run_id: &str) -> String {
    format!("workflow execution not found for workflow ID {workflow_id:?} and run ID {run_id:?}")
}

/// Whether `error` says that this run does not exist, and not something related to it.
pub fn is_workflow_execution_not_found(
    error: &PersistenceError,
    workflow_id: &str,
    run_id: &str,
) -> bool {
    matches!(error, PersistenceError::NotFound(msg)
        if *msg == workflow_execution_not_found(workflow_id, run_id))
}

fn archetype(id: ArchetypeId, operation: &str) -> ArchetypeId {
    if id != UNSPECIFIED_ARCHETYPE_ID {
        return id;
    }
    tracing::error!(
        operation,
        "ArchetypeID not specified, defaulting to Workflow."
    );
    workflow_archetype_id()
}

fn with_archetype(request: &WorkflowKeyRequest, operation: &str) -> WorkflowKeyRequest {
    WorkflowKeyRequest {
        archetype_id: archetype(request.archetype_id, operation),
        ..request.clone()
    }
}

/// The version of the last write to a run, which guards its current record.
fn last_write_version(info: &pb::WorkflowExecutionInfo) -> Result<i64> {
    let Some(histories) = &info.version_histories else {
        return Ok(0);
    };
    if let Some(item) = version_history::current(histories)?.items.last() {
        return Ok(item.version);
    }
    // CHASM runs can have no events.
    info.transition_history
        .last()
        .map(|t| t.namespace_failover_version)
        .ok_or_else(|| {
            PersistenceError::Internal(
                "both version history and transition history are empty".into(),
            )
        })
}

fn to_blobs<K: Ord + Clone, T: Message + Default + Name>(
    map: &BTreeMap<K, Stored<T>>,
) -> Result<BTreeMap<K, DataBlob>> {
    map.iter()
        .map(|(k, v)| Ok((k.clone(), v.to_blob()?)))
        .collect()
}

fn from_blobs<K: Ord, T: Message + Default + Name>(
    map: BTreeMap<K, DataBlob>,
) -> Result<BTreeMap<K, Stored<T>>> {
    map.into_iter()
        .map(|(k, v)| Ok((k, Stored::from_blob(&v)?)))
        .collect()
}

fn chasm_to_blobs(
    nodes: &BTreeMap<String, ChasmNode>,
) -> Result<BTreeMap<String, types::ChasmNode>> {
    nodes
        .iter()
        .map(|(path, node)| {
            let node = types::ChasmNode {
                metadata: node.metadata.to_blob()?,
                data: node.data.clone(),
                cassandra_blob: None,
            };
            Ok((path.clone(), node))
        })
        .collect()
}

fn chasm_from_blobs(
    nodes: BTreeMap<String, types::ChasmNode>,
) -> Result<BTreeMap<String, ChasmNode>> {
    nodes
        .into_iter()
        .map(|(path, node)| {
            if node.cassandra_blob.is_some() {
                return Err(PersistenceError::Unimplemented(
                    "CHASM nodes of Cassandra are not supported yet".into(),
                ));
            }
            let node = ChasmNode {
                metadata: Stored::from_blob(&node.metadata)?,
                data: node.data,
            };
            Ok((path, node))
        })
        .collect()
}

/// Go writes an empty checksum if there is none.
fn checksum_to_blob(checksum: Option<&pb::Checksum>) -> Option<DataBlob> {
    Some(encode(&checksum.cloned().unwrap_or_default()))
}

fn add_history_size(info: &mut pb::WorkflowExecutionInfo, diff: i64) {
    info.execution_stats
        .get_or_insert_with(Default::default)
        .history_size += diff;
}

impl<T: ToHistoryTask> WorkflowMutation<T> {
    /// Serializes with the history size after the write, but does not change it here.
    fn serialize_with(
        &mut self,
        batches: &EventBatches,
    ) -> Result<(types::WorkflowMutation, MutableStateStatistics)> {
        add_history_size(&mut self.execution_info, batches.size_diff());
        let result = self.serialize();
        add_history_size(&mut self.execution_info, -batches.size_diff());
        let result = result?;
        let stats =
            MutableStateStatistics::of_mutation(&result, &self.execution_info, batches.history);
        Ok((result, stats))
    }

    fn serialize(&self) -> Result<types::WorkflowMutation> {
        let new_buffered_events = if self.new_buffered_events.is_empty() {
            None
        } else {
            Some(serialize_events(&self.new_buffered_events)?)
        };
        Ok(types::WorkflowMutation {
            namespace_id: self.execution_info.namespace_id.clone(),
            workflow_id: self.execution_info.workflow_id.clone(),
            run_id: self.execution_state.run_id.clone(),
            execution_info: self.execution_info.to_blob()?,
            execution_state: self.execution_state.to_blob()?,
            next_event_id: self.next_event_id,
            // Go does not set it either.
            start_version: 0,
            last_write_version: last_write_version(&self.execution_info)?,
            db_record_version: self.db_record_version,
            upsert_activity_infos: to_blobs(&self.upsert_activity_infos)?,
            delete_activity_infos: self.delete_activity_infos.clone(),
            upsert_timer_infos: to_blobs(&self.upsert_timer_infos)?,
            delete_timer_infos: self.delete_timer_infos.clone(),
            upsert_child_execution_infos: to_blobs(&self.upsert_child_execution_infos)?,
            delete_child_execution_infos: self.delete_child_execution_infos.clone(),
            upsert_request_cancel_infos: to_blobs(&self.upsert_request_cancel_infos)?,
            delete_request_cancel_infos: self.delete_request_cancel_infos.clone(),
            upsert_signal_infos: to_blobs(&self.upsert_signal_infos)?,
            delete_signal_infos: self.delete_signal_infos.clone(),
            upsert_chasm_nodes: chasm_to_blobs(&self.upsert_chasm_nodes)?,
            delete_chasm_nodes: self.delete_chasm_nodes.clone(),
            upsert_signal_requested_ids: self.upsert_signal_requested_ids.clone(),
            delete_signal_requested_ids: self.delete_signal_requested_ids.clone(),
            new_buffered_events,
            clear_buffered_events: self.clear_buffered_events,
            tasks: history_tasks(&self.tasks)?,
            condition: self.condition,
            checksum: checksum_to_blob(self.checksum.as_ref()),
        })
    }
}

impl<T: ToHistoryTask> WorkflowSnapshot<T> {
    /// Serializes with the history size after the write, but does not change it here.
    fn serialize_with(
        &mut self,
        batches: &EventBatches,
    ) -> Result<(types::WorkflowSnapshot, MutableStateStatistics)> {
        add_history_size(&mut self.execution_info, batches.size_diff());
        let result = self.serialize();
        add_history_size(&mut self.execution_info, -batches.size_diff());
        let result = result?;
        let stats =
            MutableStateStatistics::of_snapshot(&result, &self.execution_info, batches.history);
        Ok((result, stats))
    }

    fn serialize(&self) -> Result<types::WorkflowSnapshot> {
        Ok(types::WorkflowSnapshot {
            namespace_id: self.execution_info.namespace_id.clone(),
            workflow_id: self.execution_info.workflow_id.clone(),
            run_id: self.execution_state.run_id.clone(),
            execution_info: self.execution_info.to_blob()?,
            execution_state: self.execution_state.to_blob()?,
            start_version: 0,
            last_write_version: last_write_version(&self.execution_info)?,
            next_event_id: self.next_event_id,
            db_record_version: self.db_record_version,
            activity_infos: to_blobs(&self.activity_infos)?,
            timer_infos: to_blobs(&self.timer_infos)?,
            child_execution_infos: to_blobs(&self.child_execution_infos)?,
            request_cancel_infos: to_blobs(&self.request_cancel_infos)?,
            signal_infos: to_blobs(&self.signal_infos)?,
            chasm_nodes: chasm_to_blobs(&self.chasm_nodes)?,
            signal_requested_ids: self.signal_requested_ids.clone(),
            tasks: history_tasks(&self.tasks)?,
            condition: self.condition,
            checksum: checksum_to_blob(self.checksum.as_ref()),
        })
    }
}

impl WorkflowMutableState {
    fn deserialize(state: types::WorkflowMutableState) -> Result<Self> {
        let mut execution_info =
            Stored::<pb::WorkflowExecutionInfo>::from_blob(&state.execution_info)?;
        execution_info
            .auto_reset_points
            .get_or_insert_with(Default::default);
        let mut buffered_events = Vec::new();
        for blob in &state.buffered_events {
            buffered_events.extend(deserialize_stored_events(blob)?);
        }
        let checksum = match &state.checksum {
            Some(blob) => serialization::checksum(blob)?,
            None => None,
        };
        Ok(Self {
            activity_infos: from_blobs(state.activity_infos)?,
            timer_infos: from_blobs(state.timer_infos)?,
            child_execution_infos: from_blobs(state.child_execution_infos)?,
            request_cancel_infos: from_blobs(state.request_cancel_infos)?,
            signal_infos: from_blobs(state.signal_infos)?,
            chasm_nodes: chasm_from_blobs(state.chasm_nodes)?,
            signal_requested_ids: state.signal_requested_ids.into_iter().collect(),
            execution_info,
            execution_state: serialization::workflow_execution_state(&state.execution_state)?,
            next_event_id: state.next_event_id,
            buffered_events,
            checksum,
        })
    }
}

impl ExecutionManager {
    pub fn cached_xdc_batch(&self, key: &XdcCacheKey) -> Option<XdcCacheValue> {
        self.options.xdc_cache.as_ref()?.get(key)
    }

    pub fn new(store: Arc<dyn ExecutionStore>, calls: Calls, options: ExecutionOptions) -> Self {
        Self {
            store,
            calls,
            options,
        }
    }

    pub fn name(&self) -> &str {
        self.store.name()
    }

    pub async fn create_workflow_execution<T: ToHistoryTask>(
        &self,
        request: &mut CreateWorkflowExecutionRequest<T>,
    ) -> Result<MutableStateStatistics> {
        self.create_workflow_execution_guarded(request, None).await
    }

    pub async fn create_workflow_execution_guarded<T: ToHistoryTask>(
        &self,
        request: &mut CreateWorkflowExecutionRequest<T>,
        check_owner: Option<&(dyn Fn() -> Result<()> + Sync)>,
    ) -> Result<MutableStateStatistics> {
        const OPERATION: &str = "CreateWorkflowExecution";
        let snapshot = &mut request.new_workflow_snapshot;
        let batches = self.serialize_batches(
            request.shard_id,
            &snapshot.execution_info,
            &request.new_workflow_events,
        )?;
        validate::create_mode_state(request.mode, snapshot.execution_state.state)?;
        validate::create_state_status(
            snapshot.execution_state.state,
            snapshot.execution_state.status,
        )?;
        let (new_workflow_snapshot, stats) = snapshot.serialize_with(&batches)?;
        let store_checks = self.store.supports_check_run_already_exists();
        let store_request = types::CreateWorkflowExecutionRequest {
            shard_id: request.shard_id,
            range_id: request.range_id,
            mode: request.mode,
            previous_run_id: request.previous_run_id.clone(),
            previous_last_write_version: request.previous_last_write_version,
            archetype_id: archetype(request.archetype_id, OPERATION),
            check_run_already_exists: request.check_run_already_exists && store_checks,
            new_workflow_snapshot,
            new_workflow_new_events: batches.requests.clone(),
        };
        let check_here = request.check_run_already_exists && !store_checks;
        let run = &store_request.new_workflow_snapshot;
        let call = Call::new(OPERATION)
            .shard(request.shard_id)
            .run(&run.workflow_id, &run.run_id);
        self.calls
            .run(call, || async {
                if check_here {
                    self.assert_run_not_exists(
                        request.shard_id,
                        store_request.archetype_id,
                        &store_request.new_workflow_snapshot,
                    )
                    .await?;
                }
                match check_owner {
                    Some(check) => {
                        self.store
                            .create_workflow_execution_guarded(&store_request, check)
                            .await
                    }
                    None => self.store.create_workflow_execution(&store_request).await,
                }
            })
            .await?;
        add_history_size(
            &mut request.new_workflow_snapshot.execution_info,
            batches.size_diff(),
        );
        self.cache_events([batches]);
        Ok(stats)
    }

    pub async fn update_workflow_execution<T: ToHistoryTask>(
        &self,
        request: &mut UpdateWorkflowExecutionRequest<T>,
    ) -> Result<UpdateWorkflowExecutionResponse> {
        self.update_workflow_execution_guarded(request, None).await
    }

    /// Check the owning shard on every attempt, including after retry backoff.
    /// SQL appends history before taking the mutable-state range lock.
    pub async fn update_workflow_execution_guarded<T: ToHistoryTask>(
        &self,
        request: &mut UpdateWorkflowExecutionRequest<T>,
        check_owner: Option<&(dyn Fn() -> Result<()> + Sync)>,
    ) -> Result<UpdateWorkflowExecutionResponse> {
        const OPERATION: &str = "UpdateWorkflowExecution";
        let shard_id = request.shard_id;
        let mutation = &mut request.update_workflow_mutation;
        let update_batches = self.serialize_batches(
            shard_id,
            &mutation.execution_info,
            &request.update_workflow_events,
        )?;
        let new_batches = match &request.new_workflow_snapshot {
            Some(new) => {
                self.serialize_batches(shard_id, &new.execution_info, &request.new_workflow_events)?
            }
            None => EventBatches::default(),
        };
        validate::update_mode_state(
            request.mode,
            mutation.execution_state.state,
            state_of(&request.new_workflow_snapshot),
        )?;
        validate::update_state_status(
            mutation.execution_state.state,
            mutation.execution_state.status,
        )?;
        let (update_workflow_mutation, update_stats) = mutation.serialize_with(&update_batches)?;
        let (new_workflow_snapshot, new_stats) = request
            .new_workflow_snapshot
            .as_mut()
            .map(|new| new.serialize_with(&new_batches))
            .transpose()?
            .unzip();
        let store_checks = self.store.supports_check_run_already_exists();
        let store_request = types::UpdateWorkflowExecutionRequest {
            shard_id,
            range_id: request.range_id,
            mode: request.mode,
            archetype_id: archetype(request.archetype_id, OPERATION),
            check_run_already_exists: request.check_run_already_exists && store_checks,
            update_workflow_mutation,
            update_workflow_new_events: update_batches.requests.clone(),
            new_workflow_snapshot,
            new_workflow_new_events: new_batches.requests.clone(),
        };
        let check_here = request.check_run_already_exists && !store_checks;
        let run = &store_request.update_workflow_mutation;
        let call = Call::new(OPERATION)
            .shard(shard_id)
            .run(&run.workflow_id, &run.run_id);
        self.calls
            .run(call, || async {
                let archetype_id = store_request.archetype_id;
                if let Some(new) = &store_request.new_workflow_snapshot
                    && check_here
                {
                    self.assert_run_not_exists(shard_id, archetype_id, new)
                        .await?;
                }
                let result = match check_owner {
                    Some(check) => {
                        self.store
                            .update_workflow_execution_guarded(&store_request, check)
                            .await
                    }
                    None => self.store.update_workflow_execution(&store_request).await,
                };
                if result.as_ref().is_err_and(PersistenceError::is_conflict) {
                    let m = &store_request.update_workflow_mutation;
                    let ids = (&*m.namespace_id, &*m.workflow_id, &*m.run_id);
                    self.trim_history_node(shard_id, archetype_id, ids).await;
                }
                result
            })
            .await?;

        let mutation = &mut request.update_workflow_mutation;
        add_history_size(&mut mutation.execution_info, update_batches.size_diff());
        if let Some(new) = &mut request.new_workflow_snapshot {
            add_history_size(&mut new.execution_info, new_batches.size_diff());
        }
        self.cache_events([update_batches, new_batches]);
        self.delete_history_tasks(shard_id, mutation).await;
        Ok(UpdateWorkflowExecutionResponse {
            update_stats,
            new_stats,
        })
    }

    pub async fn conflict_resolve_workflow_execution<T: ToHistoryTask>(
        &self,
        request: &mut ConflictResolveWorkflowExecutionRequest<T>,
    ) -> Result<ConflictResolveWorkflowExecutionResponse> {
        self.write_conflict(request, false).await
    }

    pub async fn publish_reset_signal<T: ToHistoryTask>(
        &self,
        request: &mut ConflictResolveWorkflowExecutionRequest<T>,
    ) -> Result<ConflictResolveWorkflowExecutionResponse> {
        self.write_conflict(request, true).await
    }

    async fn write_conflict<T: ToHistoryTask>(
        &self,
        request: &mut ConflictResolveWorkflowExecutionRequest<T>,
        reset_signal: bool,
    ) -> Result<ConflictResolveWorkflowExecutionResponse> {
        const OPERATION: &str = "ConflictResolveWorkflowExecution";
        let shard_id = request.shard_id;
        let reset = &mut request.reset_workflow_snapshot;
        let reset_batches = self.serialize_batches(
            shard_id,
            &reset.execution_info,
            &request.reset_workflow_events,
        )?;
        let new_batches = match &request.new_workflow_snapshot {
            Some(new) => {
                self.serialize_batches(shard_id, &new.execution_info, &request.new_workflow_events)?
            }
            None => EventBatches::default(),
        };
        let current_batches = match &request.current_workflow_mutation {
            Some(current) => self.serialize_batches(
                shard_id,
                &current.execution_info,
                &request.current_workflow_events,
            )?,
            None => EventBatches::default(),
        };
        if reset_signal {
            let invalid = || {
                PersistenceError::InvalidPersistenceRequest(
                    "invalid reset signal publication".into(),
                )
            };
            let winner = request
                .current_workflow_mutation
                .as_ref()
                .ok_or_else(invalid)?;
            let base = &reset.execution_info;
            let target = &winner.execution_info;
            if request.mode != ConflictResolveWorkflowMode::BypassCurrent
                || request.new_workflow_snapshot.is_some()
                || !request.new_workflow_events.is_empty()
                || request.current_workflow_events.len() != 1
                || request.reset_workflow_events.len() != 1
                || base.namespace_id != target.namespace_id
                || base.workflow_id != target.workflow_id
                || base.reset_run_id != winner.execution_state.run_id
                || target
                    .base_execution_info
                    .as_ref()
                    .is_none_or(|b| b.run_id != reset.execution_state.run_id)
                || reset.execution_state.run_id == winner.execution_state.run_id
                || reset.execution_state.state != crate::wire::workflow_state::COMPLETED
                || winner.execution_state.state != crate::wire::workflow_state::RUNNING
            {
                return Err(invalid());
            }
            for (batch, run) in [
                (
                    &request.current_workflow_events[0],
                    &winner.execution_state.run_id,
                ),
                (
                    &request.reset_workflow_events[0],
                    &reset.execution_state.run_id,
                ),
            ] {
                if batch.namespace_id != base.namespace_id
                    || batch.workflow_id != base.workflow_id
                    || &batch.run_id != run
                {
                    return Err(invalid());
                }
            }
        } else {
            validate::conflict_resolve_mode_state(
                request.mode,
                reset.execution_state.state,
                state_of(&request.new_workflow_snapshot),
                request
                    .current_workflow_mutation
                    .as_ref()
                    .map(|current| current.execution_state.state),
            )?;
        }
        let (reset_workflow_snapshot, reset_stats) = reset.serialize_with(&reset_batches)?;
        let (new_workflow_snapshot, new_stats) = request
            .new_workflow_snapshot
            .as_mut()
            .map(|new| new.serialize_with(&new_batches))
            .transpose()?
            .unzip();
        let (current_workflow_mutation, current_stats) = request
            .current_workflow_mutation
            .as_mut()
            .map(|current| current.serialize_with(&current_batches))
            .transpose()?
            .unzip();
        let store_request = types::ConflictResolveWorkflowExecutionRequest {
            shard_id,
            range_id: request.range_id,
            mode: request.mode,
            archetype_id: archetype(request.archetype_id, OPERATION),
            reset_workflow_snapshot,
            reset_workflow_new_events: reset_batches.requests.clone(),
            new_workflow_snapshot,
            new_workflow_new_events: new_batches.requests.clone(),
            current_workflow_mutation,
            current_workflow_new_events: current_batches.requests.clone(),
        };
        self.calls
            .run(Call::new(OPERATION).shard(shard_id), || async {
                if reset_signal {
                    // Nodes belong to the same SQL transaction. Never trim a concurrent writer's history.
                    return self.store.publish_reset_signal(&store_request).await;
                }
                let result = self
                    .store
                    .conflict_resolve_workflow_execution(&store_request)
                    .await;
                if result.as_ref().is_err_and(PersistenceError::is_conflict) {
                    let archetype_id = store_request.archetype_id;
                    let r = &store_request.reset_workflow_snapshot;
                    let ids = (&*r.namespace_id, &*r.workflow_id, &*r.run_id);
                    self.trim_history_node(shard_id, archetype_id, ids).await;
                    if let Some(c) = &store_request.current_workflow_mutation {
                        let ids = (&*c.namespace_id, &*c.workflow_id, &*c.run_id);
                        self.trim_history_node(shard_id, archetype_id, ids).await;
                    }
                }
                result
            })
            .await?;

        add_history_size(
            &mut request.reset_workflow_snapshot.execution_info,
            reset_batches.size_diff(),
        );
        if let Some(new) = &mut request.new_workflow_snapshot {
            add_history_size(&mut new.execution_info, new_batches.size_diff());
        }
        if let Some(current) = &mut request.current_workflow_mutation {
            add_history_size(&mut current.execution_info, current_batches.size_diff());
        }
        self.cache_events([reset_batches, new_batches, current_batches]);
        Ok(ConflictResolveWorkflowExecutionResponse {
            reset_stats,
            new_stats,
            current_stats,
        })
    }

    /// Overwrites a run without looking at its current record.
    pub async fn set_workflow_execution<T: ToHistoryTask>(
        &self,
        request: &SetWorkflowExecutionRequest<T>,
    ) -> Result<()> {
        const OPERATION: &str = "SetWorkflowExecution";
        let store_request = types::SetWorkflowExecutionRequest {
            shard_id: request.shard_id,
            range_id: request.range_id,
            archetype_id: archetype(request.archetype_id, OPERATION),
            set_workflow_snapshot: request.set_workflow_snapshot.serialize()?,
        };
        let run = &store_request.set_workflow_snapshot;
        let call = Call::new(OPERATION)
            .shard(request.shard_id)
            .run(&run.workflow_id, &run.run_id);
        self.calls
            .run(call, || self.store.set_workflow_execution(&store_request))
            .await
    }

    pub async fn get_workflow_execution(
        &self,
        request: &WorkflowKeyRequest,
    ) -> Result<GetWorkflowExecutionResponse> {
        const OPERATION: &str = "GetWorkflowExecution";
        let request = with_archetype(request, OPERATION);
        let call = Call::new(OPERATION)
            .shard(request.shard_id)
            .run(&request.workflow_id, &request.run_id);
        self.calls
            .run(call, || self.read_workflow_execution(&request))
            .await
    }

    async fn read_workflow_execution(
        &self,
        request: &WorkflowKeyRequest,
    ) -> Result<GetWorkflowExecutionResponse> {
        let response = self
            .store
            .get_workflow_execution(request)
            .await
            .map_err(|e| match e {
                PersistenceError::NotFound(_) => PersistenceError::NotFound(
                    workflow_execution_not_found(&request.workflow_id, &request.run_id),
                ),
                e => e,
            })?;
        let mut state = WorkflowMutableState::deserialize(response.state.clone())?;
        state
            .execution_info
            .execution_stats
            .get_or_insert_with(Default::default);
        Ok(GetWorkflowExecutionResponse {
            stats: MutableStateStatistics::of_state(&response.state, &state.execution_info),
            state,
            db_record_version: response.db_record_version,
        })
    }

    pub async fn delete_workflow_execution(&self, request: &WorkflowKeyRequest) -> Result<()> {
        const OPERATION: &str = "DeleteWorkflowExecution";
        let request = with_archetype(request, OPERATION);
        let call = Call::new(OPERATION)
            .shard(request.shard_id)
            .run(&request.workflow_id, &request.run_id);
        self.calls
            .run(call, || self.store.delete_workflow_execution(&request))
            .await
    }

    /// Deletes the current record if it points to the run.
    pub async fn delete_current_workflow_execution(
        &self,
        request: &WorkflowKeyRequest,
    ) -> Result<()> {
        const OPERATION: &str = "DeleteCurrentWorkflowExecution";
        let request = with_archetype(request, OPERATION);
        let call = Call::new(OPERATION)
            .shard(request.shard_id)
            .run(&request.workflow_id, &request.run_id);
        self.calls
            .run(call, || {
                self.store.delete_current_workflow_execution(&request)
            })
            .await
    }

    /// The run ID of the request is not used.
    pub async fn get_current_execution(
        &self,
        request: &WorkflowKeyRequest,
    ) -> Result<GetCurrentExecutionResponse> {
        const OPERATION: &str = "GetCurrentExecution";
        let request = with_archetype(request, OPERATION);
        let call = Call::new(OPERATION)
            .shard(request.shard_id)
            .run(&request.workflow_id, &request.run_id);
        let response = self
            .calls
            .run(call, || self.store.get_current_execution(&request))
            .await
            .map_err(|e| match e {
                PersistenceError::NotFound(_) => PersistenceError::NotFound(format!(
                    "workflow not found for ID: {}",
                    request.workflow_id
                )),
                e => e,
            })?;
        Ok(GetCurrentExecutionResponse {
            run_id: response.run_id,
            start_request_id: response.execution_state.create_request_id,
            state: response.execution_state.state,
            status: response.execution_state.status,
        })
    }

    /// Runs of a shard, with their execution info and state only.
    pub async fn list_concrete_executions(
        &self,
        shard_id: i32,
        page: &PageRequest,
    ) -> Result<ListConcreteExecutionsResponse> {
        let response = self
            .calls
            .run(Call::new("ListConcreteExecutions").shard(shard_id), || {
                self.store.list_concrete_executions(shard_id, page)
            })
            .await?;
        Ok(ListConcreteExecutionsResponse {
            states: response
                .states
                .into_iter()
                .map(WorkflowMutableState::deserialize)
                .collect::<Result<_>>()?,
            next_page_token: response.next_page_token,
        })
    }

    pub async fn add_history_tasks(&self, mut request: AddHistoryTasksRequest) -> Result<()> {
        const OPERATION: &str = "AddHistoryTasks";
        request.archetype_id = archetype(request.archetype_id, OPERATION);
        self.calls
            .run(Call::new(OPERATION).shard(request.shard_id), || {
                self.store.add_history_tasks(&request)
            })
            .await
    }

    /// See the module documentation for what to do with the keys.
    pub async fn get_history_tasks(
        &self,
        request: &GetHistoryTasksRequest,
    ) -> Result<GetHistoryTasksResponse> {
        validate::task_range(
            request.task_category.category_type,
            &request.inclusive_min_task_key,
            &request.exclusive_max_task_key,
        )?;
        let call = Call::new("GetHistoryTasks")
            .shard(request.shard_id)
            .category(request.task_category);
        self.calls
            .run(call, || self.store.get_history_tasks(request))
            .await
    }

    pub async fn complete_history_task(&self, request: &CompleteHistoryTaskRequest) -> Result<()> {
        let call = Call::new("CompleteHistoryTask")
            .shard(request.shard_id)
            .category(request.task_category);
        self.calls
            .run(call, || self.store.complete_history_task(request))
            .await
    }

    pub async fn range_complete_history_tasks(
        &self,
        request: &RangeCompleteHistoryTasksRequest,
    ) -> Result<()> {
        validate::task_range(
            request.task_category.category_type,
            &request.inclusive_min_task_key,
            &request.exclusive_max_task_key,
        )?;
        let call = Call::new("RangeCompleteHistoryTasks")
            .shard(request.shard_id)
            .category(request.task_category);
        self.calls
            .run(call, || self.store.range_complete_history_tasks(request))
            .await
    }

    pub async fn put_replication_task_to_dlq(
        &self,
        shard_id: i32,
        source_cluster_name: &str,
        task: &Stored<pb::ReplicationTaskInfo>,
    ) -> Result<()> {
        let request = types::PutReplicationTaskToDlqRequest {
            shard_id,
            source_cluster_name: source_cluster_name.to_owned(),
            task_id: task.task_id,
            task_info: task.to_blob()?,
        };
        self.calls
            .run(Call::new("PutReplicationTaskToDLQ").shard(shard_id), || {
                self.store.put_replication_task_to_dlq(&request)
            })
            .await
    }

    /// See the module documentation for what to do with the keys.
    pub async fn get_replication_tasks_from_dlq(
        &self,
        request: &GetReplicationTasksFromDlqRequest,
    ) -> Result<GetHistoryTasksResponse> {
        let call = Call::new("GetReplicationTasksFromDLQ").shard(request.request.shard_id);
        self.calls
            .run(call, || self.store.get_replication_tasks_from_dlq(request))
            .await
    }

    pub async fn delete_replication_task_from_dlq(
        &self,
        request: &DeleteReplicationTaskFromDlqRequest,
    ) -> Result<()> {
        let call = Call::new("DeleteReplicationTaskFromDLQ").shard(request.request.shard_id);
        self.calls
            .run(call, || {
                self.store.delete_replication_task_from_dlq(request)
            })
            .await
    }

    pub async fn range_delete_replication_task_from_dlq(
        &self,
        request: &RangeDeleteReplicationTaskFromDlqRequest,
    ) -> Result<()> {
        let call = Call::new("RangeDeleteReplicationTaskFromDLQ").shard(request.request.shard_id);
        self.calls
            .run(call, || {
                self.store.range_delete_replication_task_from_dlq(request)
            })
            .await
    }

    pub async fn is_replication_dlq_empty(
        &self,
        request: &GetReplicationTasksFromDlqRequest,
    ) -> Result<bool> {
        let call = Call::new("IsReplicationDLQEmpty").shard(request.request.shard_id);
        self.calls
            .run(call, || self.store.is_replication_dlq_empty(request))
            .await
    }

    fn serialize_batches(
        &self,
        shard_id: i32,
        info: &pb::WorkflowExecutionInfo,
        batches: &[WorkflowEvents],
    ) -> Result<EventBatches> {
        let mut result = EventBatches::default();
        for batch in batches {
            let (Some(first), Some(last)) = (batch.events.first(), batch.events.last()) else {
                // Go panics.
                return Err(PersistenceError::InvalidPersistenceRequest(
                    "events to be appended cannot be empty".into(),
                ));
            };
            let is_new_branch = first.event_id == FIRST_EVENT_ID;
            let request = self.serialize_append(&AppendHistoryNodesRequest {
                shard_id,
                is_new_branch,
                info: if is_new_branch {
                    build_garbage_cleanup_info(
                        &batch.namespace_id,
                        &batch.workflow_id,
                        &batch.run_id,
                    )
                } else {
                    String::new()
                },
                branch_token: batch.branch_token.clone(),
                events: batch.events.clone(),
                prev_transaction_id: batch.prev_transaction_id,
                transaction_id: batch.transaction_id,
            })?;
            let (version_history_items, _, base_workflow_info) =
                version_history_of_event(info, first.event_id, first.version)?;
            if self.options.xdc_cache.is_some() {
                result.cache.push((
                    XdcCacheKey {
                        namespace_id: batch.namespace_id.clone(),
                        workflow_id: batch.workflow_id.clone(),
                        run_id: batch.run_id.clone(),
                        min_event_id: first.event_id,
                        version: first.version,
                    },
                    XdcCacheValue {
                        base_workflow_info,
                        version_history_items,
                        event_blobs: vec![request.node.events.clone()],
                        next_event_id: last.event_id + 1,
                    },
                ));
            }
            result.history.size_diff += request.node.events.data.len();
            result.history.count_diff += batch.events.len();
            result.requests.push(request);
        }
        Ok(result)
    }

    fn cache_events(&self, batches: impl IntoIterator<Item = EventBatches>) {
        if let Some(cache) = &self.options.xdc_cache {
            for (key, value) in batches.into_iter().flat_map(|b| b.cache) {
                cache.put(key, value);
            }
        }
    }

    async fn assert_run_not_exists(
        &self,
        shard_id: i32,
        archetype_id: ArchetypeId,
        new: &types::WorkflowSnapshot,
    ) -> Result<()> {
        let existing = self
            .store
            .get_workflow_execution(&WorkflowKeyRequest {
                shard_id,
                namespace_id: new.namespace_id.clone(),
                workflow_id: new.workflow_id.clone(),
                run_id: new.run_id.clone(),
                archetype_id,
            })
            .await;
        let existing = match existing {
            Ok(existing) => existing,
            Err(PersistenceError::NotFound(_)) => return Ok(()),
            Err(e) => return Err(e),
        };
        let state = serialization::workflow_execution_state(&existing.state.execution_state)?;
        Err(PersistenceError::WorkflowRunAlreadyExists {
            msg: format!("Workflow run already exists, run ID: {}", new.run_id),
            run_id: new.run_id.clone(),
            status: state.status,
        })
    }

    async fn delete_history_tasks<T: Sync>(&self, shard_id: i32, mutation: &WorkflowMutation<T>) {
        if mutation.best_effort_delete_tasks.is_empty()
            || !(self.options.best_effort_delete_tasks)()
        {
            return;
        }
        for (category, keys) in &mutation.best_effort_delete_tasks {
            for key in keys {
                let result = self
                    .store
                    .complete_history_task(&CompleteHistoryTaskRequest {
                        shard_id,
                        task_category: *category,
                        task_key: *key,
                        best_effort: true,
                    })
                    .await;
                if let Err(error) = result {
                    tracing::warn!(
                        shard_id,
                        workflow_id = mutation.execution_info.workflow_id,
                        category = category.name,
                        ?key,
                        %error,
                        "Failed to delete history task after workflow update"
                    );
                }
            }
        }
    }

    /// Removes events left behind by a write that failed its condition. Best effort. `ids` are the
    /// namespace, workflow and run ID.
    async fn trim_history_node(
        &self,
        shard_id: i32,
        archetype_id: ArchetypeId,
        ids: (&str, &str, &str),
    ) {
        // Other archetypes have no events.
        if archetype_id != workflow_archetype_id() {
            return;
        }
        let (namespace_id, workflow_id, run_id) = ids;
        let result = self
            .read_workflow_execution(&WorkflowKeyRequest {
                shard_id,
                namespace_id: namespace_id.to_owned(),
                workflow_id: workflow_id.to_owned(),
                run_id: run_id.to_owned(),
                archetype_id,
            })
            .await;
        let info = match result {
            Ok(response) => response.state.execution_info,
            Err(error) => {
                tracing::error!(
                    namespace_id,
                    workflow_id,
                    run_id,
                    %error,
                    "ExecutionManager unable to get mutable state for trimming history branch"
                );
                return;
            }
        };
        let histories = info.version_histories.as_ref();
        let Some(Ok(history)) = histories.map(version_history::current) else {
            return;
        };
        if history.branch_token.is_empty() {
            return;
        }
        let result = self
            .trim(&TrimHistoryBranchRequest {
                shard_id,
                branch_token: history.branch_token.to_vec(),
                node_id: info.last_first_event_id,
                transaction_id: info.last_first_event_txn_id,
            })
            .await;
        if let Err(error) = result {
            tracing::error!(
                namespace_id,
                workflow_id,
                run_id,
                %error,
                "ExecutionManager unable to trim history branch"
            );
        }
    }
}

fn state_of<T>(snapshot: &Option<WorkflowSnapshot<T>>) -> Option<i32> {
    snapshot.as_ref().map(|s| s.execution_state.state)
}
