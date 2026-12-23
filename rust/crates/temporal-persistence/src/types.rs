//! Store requests and responses.
//!
//! The Go names are the `Internal*` types in `go/common/persistence/persistence_interface.go` and
//! the public types in `data_interfaces.go` that stores take directly. Maps are ordered, so rows
//! are always written, and locked, in the same order.

use std::collections::{BTreeMap, BTreeSet};
use std::net::IpAddr;
use std::time::Duration;

use crate::blob::DataBlob;
use crate::error::Result;
use crate::tasks::{Category, Key};
use crate::time::Time;
use crate::wire::{HistoryBranch, WorkflowExecutionState};

// Shards

pub type CreateShardInfo = Box<dyn FnOnce() -> Result<(i64, DataBlob)> + Send>;

pub struct GetOrCreateShardRequest {
    pub shard_id: i32,
    /// Returns the range ID and info of the shard to create if it does not exist.
    pub create_shard_info: Option<CreateShardInfo>,
}

#[derive(Clone, Debug)]
pub struct UpdateShardRequest {
    pub shard_id: i32,
    pub range_id: i64,
    pub owner: String,
    pub shard_info: DataBlob,
    pub previous_range_id: i64,
}

#[derive(Clone, Copy, Debug)]
pub struct AssertShardOwnershipRequest {
    pub shard_id: i32,
    pub range_id: i64,
}

// Matching

#[derive(Clone, Debug)]
pub struct CreateTaskQueueRequest {
    pub namespace_id: String,
    pub task_queue: String,
    pub task_type: i32,
    pub range_id: i64,
    pub task_queue_info: DataBlob,
    pub task_queue_kind: i32,
    pub expiry_time: Option<Time>,
}

#[derive(Clone, Debug)]
pub struct GetTaskQueueRequest {
    pub namespace_id: String,
    pub task_queue: String,
    pub task_type: i32,
}

#[derive(Clone, Debug, PartialEq)]
pub struct GetTaskQueueResponse {
    pub range_id: i64,
    pub task_queue_info: DataBlob,
}

#[derive(Clone, Debug)]
pub struct UpdateTaskQueueRequest {
    pub namespace_id: String,
    pub task_queue: String,
    pub task_type: i32,
    pub range_id: i64,
    pub task_queue_info: DataBlob,
    pub task_queue_kind: i32,
    pub expiry_time: Option<Time>,
    pub prev_range_id: i64,
}

#[derive(Clone, Debug, Default)]
pub struct ListTaskQueueRequest {
    pub page_size: i32,
    pub page_token: Vec<u8>,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct ListTaskQueueResponse {
    pub items: Vec<GetTaskQueueResponse>,
    pub next_page_token: Vec<u8>,
}

#[derive(Clone, Debug)]
pub struct DeleteTaskQueueRequest {
    pub namespace_id: String,
    pub task_queue: String,
    pub task_type: i32,
    pub range_id: i64,
}

#[derive(Clone, Debug)]
pub struct CreateTask {
    pub task_pass: i64,
    pub task_id: i64,
    pub expiry_time: Option<Time>,
    pub task: DataBlob,
    pub subqueue: u32,
}

#[derive(Clone, Debug)]
pub struct CreateTasksRequest {
    pub namespace_id: String,
    pub task_queue: String,
    pub task_type: i32,
    pub range_id: i64,
    pub task_queue_info: DataBlob,
    pub tasks: Vec<CreateTask>,
    pub update_metadata: bool,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CreateTasksResponse {
    pub updated_metadata: bool,
}

#[derive(Clone, Debug)]
pub struct GetTasksRequest {
    pub namespace_id: String,
    pub task_queue: String,
    pub task_type: i32,
    /// At least 1 for the fair (v2) store and 0 for the classic one.
    pub inclusive_min_pass: i64,
    pub inclusive_min_task_id: i64,
    pub exclusive_max_task_id: i64,
    pub subqueue: u32,
    pub page_size: i32,
    pub use_limit: bool,
    pub next_page_token: Vec<u8>,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct GetTasksResponse {
    pub tasks: Vec<DataBlob>,
    pub next_page_token: Vec<u8>,
}

#[derive(Clone, Debug)]
pub struct CompleteTasksLessThanRequest {
    pub namespace_id: String,
    pub task_queue_name: String,
    pub task_type: i32,
    pub exclusive_max_pass: i64,
    pub exclusive_max_task_id: i64,
    pub subqueue: u32,
    pub limit: i32,
    /// If not 0, delete only while the task queue has this range ID. Fair store only.
    pub condition_range_id: i64,
}

/// Returned by `complete_tasks_less_than` when the store cannot count deleted rows.
pub const UNKNOWN_NUM_ROWS_AFFECTED: i64 = -1;

#[derive(Clone, Debug, PartialEq)]
pub struct TaskQueueUserData {
    pub version: i64,
    pub user_data: DataBlob,
}

#[derive(Clone, Debug, Default)]
pub struct TaskQueueUserDataUpdate {
    pub version: i64,
    pub user_data: DataBlob,
    pub build_ids_added: Vec<String>,
    pub build_ids_removed: Vec<String>,
    /// Set by the store when this update was committed.
    pub applied: bool,
    /// Set by the store when this update is known to have failed on a version conflict.
    pub conflicting: bool,
    /// Set by the store to the stored version of a conflicting row, if known.
    pub conflict_version: Option<i64>,
}

#[derive(Clone, Debug, Default)]
pub struct UpdateTaskQueueUserDataRequest {
    pub namespace_id: String,
    pub updates: BTreeMap<String, TaskQueueUserDataUpdate>,
}

#[derive(Clone, Debug)]
pub struct ListTaskQueueUserDataEntriesRequest {
    pub namespace_id: String,
    pub page_size: i32,
    pub next_page_token: Vec<u8>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct TaskQueueUserDataEntry {
    pub task_queue: String,
    pub data: DataBlob,
    pub version: i64,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct ListTaskQueueUserDataEntriesResponse {
    pub entries: Vec<TaskQueueUserDataEntry>,
    pub next_page_token: Vec<u8>,
}

// Namespaces

#[derive(Clone, Debug)]
pub struct CreateNamespaceRequest {
    pub id: String,
    pub name: String,
    pub namespace: DataBlob,
    pub is_global: bool,
}

/// Exactly one of the two must be set.
#[derive(Clone, Debug, Default)]
pub struct GetNamespaceRequest {
    pub id: String,
    pub name: String,
}

#[derive(Clone, Debug, PartialEq)]
pub struct GetNamespaceResponse {
    pub namespace: DataBlob,
    pub is_global: bool,
    pub notification_version: i64,
}

#[derive(Clone, Debug)]
pub struct UpdateNamespaceRequest {
    pub id: String,
    pub name: String,
    pub namespace: DataBlob,
    pub notification_version: i64,
    pub is_global: bool,
}

#[derive(Clone, Debug)]
pub struct RenameNamespaceRequest {
    pub update: UpdateNamespaceRequest,
    pub previous_name: String,
}

#[derive(Clone, Debug, Default)]
pub struct PageRequest {
    pub page_size: i32,
    pub next_page_token: Vec<u8>,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct ListNamespacesResponse {
    pub namespaces: Vec<GetNamespaceResponse>,
    pub next_page_token: Vec<u8>,
}

// Cluster metadata and membership

#[derive(Clone, Debug, PartialEq)]
pub struct ClusterMetadata {
    pub cluster_metadata: DataBlob,
    pub version: i64,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct ListClusterMetadataResponse {
    pub cluster_metadata: Vec<ClusterMetadata>,
    pub next_page_token: Vec<u8>,
}

#[derive(Clone, Debug)]
pub struct SaveClusterMetadataRequest {
    pub cluster_name: String,
    pub cluster_metadata: DataBlob,
    pub version: i64,
}

/// `persistence.ServiceType`. Persisted in `cluster_membership.role`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
#[repr(i32)]
pub enum ServiceType {
    /// Matches every role in a filter.
    #[default]
    All = 0,
    Frontend = 1,
    History = 2,
    Matching = 3,
    Worker = 4,
    InternalFrontend = 5,
}

impl ServiceType {
    pub fn from_i64(v: i64) -> Option<Self> {
        Some(match v {
            0 => Self::All,
            1 => Self::Frontend,
            2 => Self::History,
            3 => Self::Matching,
            4 => Self::Worker,
            5 => Self::InternalFrontend,
            _ => return None,
        })
    }
}

#[derive(Clone, Debug, Default)]
pub struct GetClusterMembersRequest {
    pub last_heartbeat_within: Option<Duration>,
    pub rpc_address_equals: Option<IpAddr>,
    pub host_id_equals: Option<Vec<u8>>,
    pub role_equals: ServiceType,
    pub session_started_after: Option<Time>,
    pub next_page_token: Vec<u8>,
    /// 0 means no limit.
    pub page_size: i32,
}

#[derive(Clone, Debug, PartialEq)]
pub struct ClusterMember {
    pub role: ServiceType,
    pub host_id: Vec<u8>,
    pub rpc_address: Option<IpAddr>,
    pub rpc_port: u16,
    pub session_start: Time,
    pub last_heartbeat: Time,
    pub record_expiry: Time,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct GetClusterMembersResponse {
    pub active_members: Vec<ClusterMember>,
    pub next_page_token: Vec<u8>,
}

#[derive(Clone, Debug)]
pub struct UpsertClusterMembershipRequest {
    pub role: ServiceType,
    pub host_id: Vec<u8>,
    pub rpc_address: IpAddr,
    pub rpc_port: u16,
    pub session_start: Time,
    pub record_expiry: Duration,
}

// Executions

pub type ArchetypeId = u32;
pub const UNSPECIFIED_ARCHETYPE_ID: ArchetypeId = 0;

/// `chasm.WorkflowArchetypeID`.
pub fn workflow_archetype_id() -> ArchetypeId {
    temporal_common::farm::fingerprint32(b"workflow.workflow")
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CreateWorkflowMode {
    /// Fail if a current record exists.
    BrandNew,
    /// Replace the current record if that run is closed.
    UpdateCurrent,
    /// Leave the current record alone; the new run is a zombie.
    BypassCurrent,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum UpdateWorkflowMode {
    UpdateCurrent,
    /// The current record must not point to the updated run.
    BypassCurrent,
    /// Do not look at the current record.
    IgnoreCurrent,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ConflictResolveWorkflowMode {
    UpdateCurrent,
    BypassCurrent,
}

#[derive(Clone, Debug, PartialEq)]
pub struct HistoryTask {
    pub key: Key,
    pub blob: DataBlob,
}

pub type HistoryTasks = BTreeMap<Category, Vec<HistoryTask>>;

#[derive(Clone, Debug, Default, PartialEq)]
pub struct ChasmNode {
    pub metadata: DataBlob,
    pub data: Option<DataBlob>,
    /// Cassandra only: the whole node in one blob, with the other fields unset.
    pub cassandra_blob: Option<DataBlob>,
}

#[derive(Clone, Debug, Default)]
pub struct WorkflowMutation {
    pub namespace_id: String,
    pub workflow_id: String,
    pub run_id: String,

    pub execution_info: DataBlob,
    /// `WorkflowExecutionState`. Stores decode the columns they need and write these bytes.
    pub execution_state: DataBlob,
    pub next_event_id: i64,
    pub start_version: i64,
    pub last_write_version: i64,
    pub db_record_version: i64,

    pub upsert_activity_infos: BTreeMap<i64, DataBlob>,
    pub delete_activity_infos: BTreeSet<i64>,
    pub upsert_timer_infos: BTreeMap<String, DataBlob>,
    pub delete_timer_infos: BTreeSet<String>,
    pub upsert_child_execution_infos: BTreeMap<i64, DataBlob>,
    pub delete_child_execution_infos: BTreeSet<i64>,
    pub upsert_request_cancel_infos: BTreeMap<i64, DataBlob>,
    pub delete_request_cancel_infos: BTreeSet<i64>,
    pub upsert_signal_infos: BTreeMap<i64, DataBlob>,
    pub delete_signal_infos: BTreeSet<i64>,
    pub upsert_chasm_nodes: BTreeMap<String, ChasmNode>,
    pub delete_chasm_nodes: BTreeSet<String>,
    pub upsert_signal_requested_ids: BTreeSet<String>,
    pub delete_signal_requested_ids: BTreeSet<String>,
    pub new_buffered_events: Option<DataBlob>,
    pub clear_buffered_events: bool,

    pub tasks: HistoryTasks,
    /// Expected next event ID, used only when `db_record_version` is 0.
    pub condition: i64,
    pub checksum: Option<DataBlob>,
}

#[derive(Clone, Debug, Default)]
pub struct WorkflowSnapshot {
    pub namespace_id: String,
    pub workflow_id: String,
    pub run_id: String,

    pub execution_info: DataBlob,
    /// `WorkflowExecutionState`. Stores decode the columns they need and write these bytes.
    pub execution_state: DataBlob,
    pub start_version: i64,
    pub last_write_version: i64,
    pub next_event_id: i64,
    pub db_record_version: i64,

    pub activity_infos: BTreeMap<i64, DataBlob>,
    pub timer_infos: BTreeMap<String, DataBlob>,
    pub child_execution_infos: BTreeMap<i64, DataBlob>,
    pub request_cancel_infos: BTreeMap<i64, DataBlob>,
    pub signal_infos: BTreeMap<i64, DataBlob>,
    pub chasm_nodes: BTreeMap<String, ChasmNode>,
    pub signal_requested_ids: BTreeSet<String>,

    pub tasks: HistoryTasks,
    /// Expected next event ID, used only when `db_record_version` is 0.
    pub condition: i64,
    pub checksum: Option<DataBlob>,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct WorkflowMutableState {
    pub activity_infos: BTreeMap<i64, DataBlob>,
    pub timer_infos: BTreeMap<String, DataBlob>,
    pub child_execution_infos: BTreeMap<i64, DataBlob>,
    pub request_cancel_infos: BTreeMap<i64, DataBlob>,
    pub signal_infos: BTreeMap<i64, DataBlob>,
    pub chasm_nodes: BTreeMap<String, ChasmNode>,
    pub signal_requested_ids: Vec<String>,
    pub execution_info: DataBlob,
    pub execution_state: DataBlob,
    pub next_event_id: i64,
    pub buffered_events: Vec<DataBlob>,
    /// Set by Cassandra only. SQL keeps the checksum inside the execution info.
    pub checksum: Option<DataBlob>,
    pub db_record_version: i64,
}

#[derive(Clone, Debug)]
pub struct CreateWorkflowExecutionRequest {
    pub shard_id: i32,
    pub range_id: i64,
    pub mode: CreateWorkflowMode,
    pub previous_run_id: String,
    pub previous_last_write_version: i64,
    pub archetype_id: ArchetypeId,
    /// Only for stores whose `supports_check_run_already_exists` is true.
    pub check_run_already_exists: bool,
    pub new_workflow_snapshot: WorkflowSnapshot,
    pub new_workflow_new_events: Vec<AppendHistoryNodesRequest>,
}

#[derive(Clone, Debug)]
pub struct UpdateWorkflowExecutionRequest {
    pub shard_id: i32,
    pub range_id: i64,
    pub mode: UpdateWorkflowMode,
    pub archetype_id: ArchetypeId,
    /// As on `CreateWorkflowExecutionRequest`, for the new snapshot only.
    pub check_run_already_exists: bool,
    pub update_workflow_mutation: WorkflowMutation,
    pub update_workflow_new_events: Vec<AppendHistoryNodesRequest>,
    pub new_workflow_snapshot: Option<WorkflowSnapshot>,
    pub new_workflow_new_events: Vec<AppendHistoryNodesRequest>,
}

#[derive(Clone, Debug)]
pub struct ConflictResolveWorkflowExecutionRequest {
    pub shard_id: i32,
    pub range_id: i64,
    pub mode: ConflictResolveWorkflowMode,
    pub archetype_id: ArchetypeId,
    pub reset_workflow_snapshot: WorkflowSnapshot,
    pub reset_workflow_new_events: Vec<AppendHistoryNodesRequest>,
    pub new_workflow_snapshot: Option<WorkflowSnapshot>,
    pub new_workflow_new_events: Vec<AppendHistoryNodesRequest>,
    pub current_workflow_mutation: Option<WorkflowMutation>,
    pub current_workflow_new_events: Vec<AppendHistoryNodesRequest>,
}

#[derive(Clone, Debug)]
pub struct SetWorkflowExecutionRequest {
    pub shard_id: i32,
    pub range_id: i64,
    pub archetype_id: ArchetypeId,
    pub set_workflow_snapshot: WorkflowSnapshot,
}

/// Identifies one run. `run_id` is unused by `get_current_execution`.
#[derive(Clone, Debug)]
pub struct WorkflowKeyRequest {
    pub shard_id: i32,
    pub namespace_id: String,
    pub workflow_id: String,
    pub run_id: String,
    pub archetype_id: ArchetypeId,
}

#[derive(Clone, Debug, PartialEq)]
pub struct GetCurrentExecutionResponse {
    pub run_id: String,
    pub execution_state: WorkflowExecutionState,
}

#[derive(Clone, Debug, PartialEq)]
pub struct GetWorkflowExecutionResponse {
    pub state: WorkflowMutableState,
    pub db_record_version: i64,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct ListConcreteExecutionsResponse {
    pub states: Vec<WorkflowMutableState>,
    pub next_page_token: Vec<u8>,
}

// History tasks

#[derive(Clone, Debug)]
pub struct AddHistoryTasksRequest {
    pub shard_id: i32,
    pub range_id: i64,
    pub namespace_id: String,
    pub workflow_id: String,
    pub archetype_id: ArchetypeId,
    pub tasks: HistoryTasks,
}

#[derive(Clone, Debug)]
pub struct GetHistoryTasksRequest {
    pub shard_id: i32,
    pub task_category: Category,
    pub inclusive_min_task_key: Key,
    pub exclusive_max_task_key: Key,
    pub batch_size: i32,
    pub next_page_token: Vec<u8>,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct GetHistoryTasksResponse {
    pub tasks: Vec<HistoryTask>,
    pub next_page_token: Vec<u8>,
}

#[derive(Clone, Copy, Debug)]
pub struct CompleteHistoryTaskRequest {
    pub shard_id: i32,
    pub task_category: Category,
    pub task_key: Key,
    pub best_effort: bool,
}

#[derive(Clone, Copy, Debug)]
pub struct RangeCompleteHistoryTasksRequest {
    pub shard_id: i32,
    pub task_category: Category,
    pub inclusive_min_task_key: Key,
    pub exclusive_max_task_key: Key,
    /// Rows per statement. 0 or less deletes the range in one statement. SQL only.
    pub batch_size: i32,
}

#[derive(Clone, Debug)]
pub struct PutReplicationTaskToDlqRequest {
    pub shard_id: i32,
    pub source_cluster_name: String,
    pub task_id: i64,
    /// Serialized `ReplicationTaskInfo`.
    pub task_info: DataBlob,
}

#[derive(Clone, Debug)]
pub struct GetReplicationTasksFromDlqRequest {
    pub source_cluster_name: String,
    pub request: GetHistoryTasksRequest,
}

#[derive(Clone, Debug)]
pub struct DeleteReplicationTaskFromDlqRequest {
    pub source_cluster_name: String,
    pub request: CompleteHistoryTaskRequest,
}

#[derive(Clone, Debug)]
pub struct RangeDeleteReplicationTaskFromDlqRequest {
    pub source_cluster_name: String,
    pub request: RangeCompleteHistoryTasksRequest,
}

// History nodes and branches

#[derive(Clone, Debug, Default, PartialEq)]
pub struct HistoryNode {
    pub node_id: i64,
    pub transaction_id: i64,
    pub prev_transaction_id: i64,
    pub events: DataBlob,
}

#[derive(Clone, Debug, Default)]
pub struct AppendHistoryNodesRequest {
    pub branch_token: Vec<u8>,
    pub is_new_branch: bool,
    pub info: String,
    pub branch_info: HistoryBranch,
    /// Serialized `HistoryTreeInfo`. Used for a new branch only.
    pub tree_info: Option<DataBlob>,
    pub node: HistoryNode,
    pub shard_id: i32,
}

#[derive(Clone, Debug)]
pub struct ForkHistoryBranchRequest {
    pub new_branch_token: Vec<u8>,
    pub fork_branch_info: HistoryBranch,
    pub tree_info: DataBlob,
    pub fork_node_id: i64,
    pub new_branch_id: String,
    pub info: String,
    pub shard_id: i32,
}

#[derive(Clone, Debug)]
pub struct DeleteHistoryNodesRequest {
    pub branch_token: Vec<u8>,
    pub shard_id: i32,
    pub branch_info: HistoryBranch,
    pub node_id: i64,
    pub transaction_id: i64,
}

#[derive(Clone, Debug)]
pub struct DeleteHistoryBranchRange {
    pub branch_id: String,
    pub begin_node_id: i64,
}

#[derive(Clone, Debug)]
pub struct DeleteHistoryBranchRequest {
    pub branch_token: Vec<u8>,
    pub branch_info: HistoryBranch,
    pub shard_id: i32,
    pub branch_ranges: Vec<DeleteHistoryBranchRange>,
}

#[derive(Clone, Debug, Default)]
pub struct ReadHistoryBranchRequest {
    pub branch_token: Vec<u8>,
    pub branch_id: String,
    pub min_node_id: i64,
    pub max_node_id: i64,
    pub page_size: i32,
    pub next_page_token: Vec<u8>,
    pub shard_id: i32,
    pub metadata_only: bool,
    pub reverse_order: bool,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct ReadHistoryBranchResponse {
    pub nodes: Vec<HistoryNode>,
    pub next_page_token: Vec<u8>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct HistoryBranchDetail {
    pub tree_id: String,
    pub branch_id: String,
    pub encoding: String,
    pub data: Vec<u8>,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct GetAllHistoryTreeBranchesResponse {
    pub branches: Vec<HistoryBranchDetail>,
    pub next_page_token: Vec<u8>,
}

// Queues

/// `NamespaceReplicationQueueType`. The dead letter queue of a type is its negative.
pub const NAMESPACE_REPLICATION_QUEUE_TYPE: i32 = 1;
pub const EMPTY_QUEUE_MESSAGE_ID: i64 = -1;
pub const MAX_QUEUE_MESSAGE_ID: i64 = i64::MAX;

#[derive(Clone, Debug, PartialEq)]
pub struct QueueMessage {
    pub queue_type: i32,
    pub id: i64,
    pub data: Vec<u8>,
    pub encoding: String,
}

#[derive(Clone, Debug, PartialEq)]
pub struct QueueMetadata {
    pub blob: DataBlob,
    pub version: i64,
}

pub const QUEUE_V2_TYPE_HISTORY_NORMAL: i32 = 1;
pub const QUEUE_V2_TYPE_HISTORY_DLQ: i32 = 2;

#[derive(Clone, Debug, PartialEq)]
pub struct QueueV2Message {
    pub id: i64,
    pub data: DataBlob,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct ReadMessagesResponse {
    pub messages: Vec<QueueV2Message>,
    pub next_page_token: Vec<u8>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct QueueInfo {
    pub queue_name: String,
    pub message_count: i64,
    pub last_message_id: i64,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct ListQueuesResponse {
    pub queues: Vec<QueueInfo>,
    pub next_page_token: Vec<u8>,
}

// Nexus endpoints

#[derive(Clone, Debug, PartialEq)]
pub struct NexusEndpoint {
    pub id: String,
    pub version: i64,
    pub data: DataBlob,
}

#[derive(Clone, Debug, Default)]
pub struct ListNexusEndpointsRequest {
    /// 0 skips the check against the stored table version.
    pub last_known_table_version: i64,
    pub next_page_token: Vec<u8>,
    /// 0 reads the table version only.
    pub page_size: i32,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct ListNexusEndpointsResponse {
    pub table_version: i64,
    pub endpoints: Vec<NexusEndpoint>,
    pub next_page_token: Vec<u8>,
}
