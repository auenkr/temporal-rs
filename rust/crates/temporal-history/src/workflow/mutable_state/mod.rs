//! Mutable state of a workflow run (`mutable_state_impl.go`).
//!
//! `add_*` methods append an event to the history and apply it; `apply_*` methods only apply an
//! event that exists already. All methods are synchronous. After an error the state may be changed
//! halfway, so the caller must drop it and load the run again.

mod activities;
pub mod callbacks;
mod chain;
mod chasm;
mod chasm_backend;
mod children;
mod close;
mod external;
mod machines;
mod nexus_completion;
mod options;
mod pause;
mod rebuild;
mod refresh;
mod replication;
mod reset;
mod scheduler;
pub(crate) mod standalone;
mod start;
mod state_sync;
mod sticky;
mod tasks;
#[cfg(test)]
mod tests;
mod time_skipping;
mod timers;
mod transaction;
mod updates;
mod versioning;
pub(crate) mod worker_group;
mod workflow_task;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use bytes::Bytes;
use temporal_chasm::{hsm, transition_history};
use temporal_common::error::{ErrorKind, ServiceError};
use temporal_persistence::version_history;
use temporal_proto::temporal::api::common::v1::Payload;
use temporal_proto::temporal::api::enums::v1::{EventType, WorkflowExecutionStatus as Status};
use temporal_proto::temporal::api::history::v1::HistoryEvent;
use temporal_proto::temporal::api::sdk::v1::{EventGroupMarker, UserMetadata};
use temporal_proto::temporal::server::api::clock::v1::VectorClock;
use temporal_proto::temporal::server::api::enums::v1::WorkflowExecutionState as State;
use temporal_proto::temporal::server::api::history::v1::VersionHistory;
use temporal_proto::temporal::server::api::persistence::v1::{
    Checksum, ExecutionStats, RequestIdInfo, VersionedTransition, WorkflowExecutionInfo,
    WorkflowExecutionState,
};

pub use temporal_namespace::Namespace;
pub use temporal_persistence::Stored;
pub use temporal_persistence::manager::execution::{WorkflowEvents, WorkflowMutableState};

pub use self::activities::ActivityStart;
pub(crate) use self::activities::activity_not_found;
pub use self::chain::{ContinueAsNew, RetryOrCron};
pub use self::external::ExternalWorkflow;
pub use self::rebuild::NewRun;
pub use self::refresh::PartialRefresh;
pub use self::reset::ResetPoint;
pub use self::sticky::StickyClearReason;
pub(crate) use self::sticky::is_session_activity;
pub use self::transaction::TransactionPolicy;
pub use self::workflow_task::{
    ScheduledWorkflowTask, StartedWorkflowTask, WorkflowTask, WorkflowTaskCompletionLimits,
    WorkflowTaskFailure, WorkflowTaskStart,
};
use super::checksum;
use super::pending::Pending;
use super::query::QueryRegistry;
use super::state_status::set_state_status;
use crate::constants::{BUFFERED_EVENT_ID, EMPTY_VERSION, FIRST_EVENT_ID};
use crate::error::{Error, NamespaceKey, Result};
use crate::history_builder::{BufferedEventIds, HistoryBuilder};
use crate::tasks::{Category, Key, Task, WorkflowKey};
use crate::time::{
    Duration, Time, from_proto_timestamp, time_value, to_proto_duration, to_proto_timestamp,
};

pub type WorkflowMutation = temporal_persistence::manager::execution::WorkflowMutation<Task>;
pub type WorkflowSnapshot = temporal_persistence::manager::execution::WorkflowSnapshot<Task>;

/// Request ID of a workflow task that has not started.
const EMPTY_UUID: &str = "emptyUuid";

/// What mutable state needs from the shard that owns the run.
pub trait Shard: Send + Sync {
    fn now(&self) -> Time;
    fn generate_task_ids(&self, count: usize) -> Result<Vec<i64>>;
    /// Advances the clock of the shard.
    fn new_vector_clock(&self) -> Result<VectorClock>;
    fn current_vector_clock(&self) -> VectorClock;
    /// Puts the timeout of a speculative workflow task into the memory queue.
    fn add_speculative_workflow_task_timeout_task(&self, task: Task) -> Result<()>;
    fn cache_event(&self, workflow: &WorkflowKey, event: &HistoryEvent);
    fn current_cluster_name(&self) -> String;
    /// The cluster that writes events with this version. Local namespaces are always active in the
    /// current cluster.
    fn cluster_name_for_failover_version(&self, is_global: bool, version: i64) -> String;
    fn is_version_from_same_cluster(&self, a: i64, b: i64) -> bool;
    /// The token of a new history branch without ancestors, in a tree of its own.
    fn new_history_branch(
        &self,
        workflow: &WorkflowKey,
        run_timeout: Duration,
        execution_timeout: Duration,
        retention: Duration,
    ) -> Result<Bytes>;
    /// A random number in `0.0..1.0`.
    fn random(&self) -> f64;
}

/// Dynamic configuration for the namespace of the run. The default is Go's default.
#[derive(Clone, Debug, PartialEq)]
pub struct Settings {
    pub time_skipping_enabled: bool,
    pub max_skip: Duration,
    pub maximum_event_batch_size_in_bytes: usize,
    pub maximum_buffered_events_batch: usize,
    pub maximum_buffered_events_size_in_bytes: usize,
    pub history_size_suggest_continue_as_new: i64,
    pub history_count_suggest_continue_as_new: i64,
    pub workflow_task_retry_max_interval: Duration,
    pub enable_workflow_task_stamp_increment_on_failure: bool,
    pub discard_speculative_workflow_task_maximum_events_count: i64,
    /// Percentage of the written records that get a checksum.
    pub checksum_generate_probability: i64,
    /// Percentage of the loaded records whose checksum is verified.
    pub checksum_verify_probability: i64,
    /// Checksums of records written before this time, in seconds since 1970, are ignored.
    pub checksum_invalidate_before: i64,
    pub search_attributes_size_of_value_limit: usize,
    /// 0 turns the search attribute off.
    pub consecutive_workflow_task_problems_to_trigger_search_attribute: i32,
    pub enable_send_target_version_changed: bool,
    pub enable_workflow_execution_timeout_timer: bool,
    pub enable_transition_history: bool,
    /// Effective conjunction of EnableChasm and EnableCHASMWorkflowRootOnStart.
    pub chasm_workflow_root_on_start: bool,
    pub chasm_callbacks: bool,
    pub workflow_update_callbacks: bool,
    pub mirror_update_callback_ids: bool,
    pub callback_max_count: i64,
    pub callback_max_size: i64,
    pub callback_retry_initial: Duration,
    pub callback_retry_max: Duration,
    pub enable_activity_retry_stamp_increment: bool,
    pub enable_cancel_activity_worker_command: bool,
    pub activity_failure_size_limit_warn: usize,
    pub activity_failure_size_limit_error: usize,
    pub activity_failure_total_size_limit_warn: usize,
    /// Limit for all pending activities of a run together. 0 turns it off.
    pub activity_failure_total_size_limit_error: usize,
    pub history_archival_configured: bool,
    pub visibility_archival_configured: bool,
    pub archival_processor_archive_delay: Duration,
    pub retention_timer_jitter_duration: Duration,
    /// Number of deleted items to remember for state-based replication.
    pub tombstone_count_limit: usize,
    /// Whether one replication task may cover several event batches.
    pub replication_multiple_batches: bool,
    pub enable_principal_propagation: bool,
    pub external_payloads_enabled: bool,
    pub workflow_id_reuse_minimal_interval: Duration,
    /// For CHASM schedules without a positive catch-up window. It can be below the minimum.
    pub schedule_default_catchup_window: Duration,
    pub schedule_min_catchup_window: Duration,
    pub schedule_max_buffer_size: i64,
    pub schedule_max_actions_per_execution: i64,
    pub schedule_retry_initial_interval: Duration,
    pub schedule_retry_maximum_interval: Duration,
}

impl Default for Settings {
    fn default() -> Self {
        Self {
            time_skipping_enabled: false,
            max_skip: Duration::from_hours(87600),
            maximum_event_batch_size_in_bytes: 0,
            maximum_buffered_events_batch: 100,
            maximum_buffered_events_size_in_bytes: 2 << 20,
            history_size_suggest_continue_as_new: 4 << 20,
            history_count_suggest_continue_as_new: 4096,
            workflow_task_retry_max_interval: Duration::from_mins(10),
            enable_workflow_task_stamp_increment_on_failure: false,
            discard_speculative_workflow_task_maximum_events_count: 10,
            checksum_generate_probability: 0,
            checksum_verify_probability: 0,
            checksum_invalidate_before: 0,
            search_attributes_size_of_value_limit: 2048,
            consecutive_workflow_task_problems_to_trigger_search_attribute: 5,
            enable_send_target_version_changed: true,
            enable_workflow_execution_timeout_timer: true,
            enable_transition_history: true,
            chasm_workflow_root_on_start: true,
            chasm_callbacks: true,
            workflow_update_callbacks: false,
            mirror_update_callback_ids: true,
            callback_max_count: 2000,
            callback_max_size: 2097152,
            callback_retry_initial: Duration::from_secs(1),
            callback_retry_max: Duration::from_secs(3600),
            enable_activity_retry_stamp_increment: false,
            enable_cancel_activity_worker_command: true,
            activity_failure_size_limit_warn: 2 << 10,
            activity_failure_size_limit_error: 4 << 10,
            activity_failure_total_size_limit_warn: 2 << 20,
            activity_failure_total_size_limit_error: 4 << 20,
            history_archival_configured: false,
            visibility_archival_configured: false,
            archival_processor_archive_delay: Duration::from_mins(5),
            retention_timer_jitter_duration: Duration::from_mins(30),
            tombstone_count_limit: 16,
            replication_multiple_batches: false,
            enable_principal_propagation: false,
            external_payloads_enabled: true,
            workflow_id_reuse_minimal_interval: Duration::from_secs(1),
            schedule_default_catchup_window: Duration::from_hours(8760),
            schedule_min_catchup_window: Duration::from_secs(10),
            schedule_max_buffer_size: 1000,
            schedule_max_actions_per_execution: 5,
            schedule_retry_initial_interval: Duration::from_secs(1),
            schedule_retry_maximum_interval: Duration::from_mins(1),
        }
    }
}

pub struct MutableState {
    shard: Arc<dyn Shard>,
    settings: Settings,
    namespace: Arc<Namespace>,
    /// Results of namespace lookups for the current transaction, `None` if there is no such
    /// namespace. See [`Self::provide_namespace`].
    namespaces: BTreeMap<NamespaceKey, Option<Arc<Namespace>>>,

    execution_info: Stored<WorkflowExecutionInfo>,
    execution_state: Stored<WorkflowExecutionState>,
    pending: Pending,
    /// Go keeps event reapplication IDs only for the lifetime of this cached run.
    pub(crate) reapplied: BTreeSet<(String, i64, i64)>,
    chasm_nodes: BTreeMap<String, temporal_persistence::manager::execution::ChasmNode>,
    new_chasm_root: Option<VersionedTransition>,
    start_callbacks: Option<chasm::StartCallbacks>,
    chasm_updates: BTreeSet<String>,
    chasm_deletes: BTreeSet<String>,
    callback_regeneration: bool,
    callback_workflow_task: bool,
    /// Approximate size of the execution info and state. Like Go, only some changes adjust it.
    base_size: i64,

    history: HistoryBuilder,
    /// Failover version of new events and transitions.
    current_version: i64,
    transition_history_enabled: bool,
    pub(crate) administrative_rebuild: bool,
    replay_overdue_clock: bool,
    last_clock_event_id: i64,

    // The database record that this state was loaded from.
    buffered_events_in_db: Vec<Stored<HistoryEvent>>,
    state_in_db: State,
    next_event_id_in_db: i64,
    db_record_version: i64,
    versioned_transition_in_db: Option<VersionedTransition>,
    checksum: Option<Checksum>,
    /// For the storage usage, together with the next field.
    size_at_last_transaction: i64,
    /// [`crate::time::ZERO`] before the first transaction.
    last_transaction_time: Time,

    // Changes in the current transaction.
    visibility_updated: bool,
    execution_state_updated: bool,
    workflow_task_updated: bool,
    /// Whether information about a reset changed.
    reset_state_updated: bool,
    /// IDs of the changed `update_infos`.
    updated_updates: BTreeSet<String>,
    machine_changes: hsm::Changes,
    /// A machine was deleted for another cluster.
    machine_deleted: bool,
    /// An event of a machine needs a workflow task.
    machine_workflow_task: bool,
    insert_tasks: BTreeMap<Category, Vec<Task>>,
    /// Timers that are no longer needed. They would do nothing if they fired.
    best_effort_delete_tasks: BTreeMap<Category, Vec<Key>>,

    /// The workflow tried to close, but could not because of new events.
    workflow_close_attempted: bool,
    speculative_timeout_task: Option<Task>,
    schedule_to_start_timeout_task: Option<Task>,
    start_to_close_timeout_task: Option<Task>,
    query_registry: QueryRegistry,
}

impl MutableState {
    /// A run that does not exist in the database.
    pub fn new(
        shard: Arc<dyn Shard>,
        settings: Settings,
        namespace: Arc<Namespace>,
        workflow_id: &str,
        run_id: &str,
        start_time: Time,
    ) -> Self {
        let start_time = Some(to_proto_timestamp(start_time));
        let execution_info = Stored::new(WorkflowExecutionInfo {
            namespace_id: namespace.id().to_owned(),
            workflow_id: workflow_id.to_owned(),
            workflow_task_request_id: EMPTY_UUID.to_owned(),
            workflow_task_timeout: Some(to_proto_duration(Duration::ZERO)),
            workflow_task_attempt: 1,
            start_time,
            execution_time: start_time,
            version_histories: Some(version_history::new_histories(VersionHistory::default())),
            execution_stats: Some(ExecutionStats::default()),
            task_generation_shard_clock_timestamp: shard.current_vector_clock().clock,
            ..Default::default()
        });
        let mut execution_state = WorkflowExecutionState {
            run_id: run_id.to_owned(),
            start_time,
            ..Default::default()
        };
        execution_state.set_state(State::Created);
        execution_state.set_status(Status::Running);
        let execution_state = Stored::new(execution_state);

        let current_version = namespace.failover_version();
        let history = history_builder(
            &shard,
            &settings,
            current_version,
            FIRST_EVENT_ID,
            Vec::new(),
        );
        Self {
            base_size: size_of(&execution_info, &execution_state),
            execution_info,
            execution_state,
            pending: Pending::default(),
            reapplied: BTreeSet::new(),
            chasm_nodes: BTreeMap::new(),
            new_chasm_root: None,
            start_callbacks: None,
            chasm_updates: BTreeSet::new(),
            chasm_deletes: BTreeSet::new(),
            callback_regeneration: false,
            callback_workflow_task: false,
            history,
            current_version,
            transition_history_enabled: settings.enable_transition_history,
            administrative_rebuild: false,
            replay_overdue_clock: false,
            last_clock_event_id: 0,
            buffered_events_in_db: Vec::new(),
            state_in_db: State::Void,
            next_event_id_in_db: FIRST_EVENT_ID,
            db_record_version: 1,
            versioned_transition_in_db: None,
            checksum: None,
            size_at_last_transaction: 0,
            last_transaction_time: crate::time::ZERO,
            visibility_updated: false,
            execution_state_updated: false,
            workflow_task_updated: false,
            reset_state_updated: false,
            updated_updates: BTreeSet::new(),
            machine_changes: hsm::Changes::default(),
            machine_deleted: false,
            machine_workflow_task: false,
            insert_tasks: BTreeMap::new(),
            best_effort_delete_tasks: BTreeMap::new(),
            workflow_close_attempted: false,
            speculative_timeout_task: None,
            schedule_to_start_timeout_task: None,
            start_to_close_timeout_task: None,
            query_registry: QueryRegistry::default(),
            shard,
            settings,
            namespace,
            namespaces: BTreeMap::new(),
        }
    }

    /// A run from the database. Call [`Self::update_current_version`] before adding events.
    pub fn from_record(
        shard: Arc<dyn Shard>,
        settings: Settings,
        namespace: Arc<Namespace>,
        mut record: WorkflowMutableState,
        db_record_version: i64,
    ) -> Result<Self> {
        check_ported(&record, &settings, &namespace)?;
        let pending = Pending::take_from(&mut record);
        let execution_info = record.execution_info;
        let mut execution_state = record.execution_state;
        let state_in_db = match State::try_from(execution_state.state) {
            Ok(State::Unspecified) | Err(_) => {
                let state = execution_state.state;
                return Err(Error::internal(format!("unknown workflow state: {state}")));
            }
            Ok(state) => state,
        };
        if execution_state.first_execution_run_id.is_empty() {
            execution_state.first_execution_run_id = execution_info.first_execution_run_id.clone();
        }
        let base_size = size_of(&execution_info, &execution_state);
        if execution_state.start_time.is_none() {
            execution_state.start_time = execution_info.start_time;
        }

        let mut checksum = record.checksum;
        if let Some(stored) = checksum.take_if(|checksum| !checksum.value.is_empty()) {
            let updated = from_proto_timestamp(execution_info.last_update_time.as_ref());
            let invalidate_before = settings.checksum_invalidate_before;
            if invalidate_before <= 0 || updated.timestamp() >= invalidate_before {
                if shard.random() * 100.0 < settings.checksum_verify_probability as f64 {
                    let content = checksum::Content {
                        info: &execution_info,
                        state: execution_state.state,
                        next_event_id: record.next_event_id,
                        pending: &pending,
                        chasm_node_paths: &record.chasm_nodes.keys().cloned().collect::<Vec<_>>(),
                    };
                    if let Err(error) = checksum::verify(content, &stored) {
                        tracing::error!(%error, "mutable state checksum mismatch");
                    }
                }
                checksum = Some(stored);
            }
        }

        let history = history_builder(
            &shard,
            &settings,
            EMPTY_VERSION,
            record.next_event_id,
            record.buffered_events.clone(),
        );
        // The remaining fields are the same as for a new run.
        let new = Self::new(shard, settings, namespace, "", "", crate::time::ZERO);
        let mut state = Self {
            base_size,
            versioned_transition_in_db: execution_info.transition_history.last().copied(),
            last_transaction_time: time_value(execution_info.last_update_time.as_ref()),
            execution_info,
            execution_state,
            pending,
            chasm_nodes: record.chasm_nodes,
            history,
            current_version: EMPTY_VERSION,
            buffered_events_in_db: record.buffered_events,
            state_in_db,
            next_event_id_in_db: record.next_event_id,
            db_record_version,
            checksum,
            ..new
        };
        if !crate::time::is_zero(state.last_transaction_time) {
            state.last_transaction_time =
                crate::time::add(state.last_transaction_time, -state.skipped());
        }
        state.restore_clock();
        state.size_at_last_transaction = state.approximate_persisted_size();
        Ok(state)
    }

    /// `CloneToProto`: the state as a database record. Events of the current transaction that are
    /// still buffered are not part of it.
    pub fn to_record(&self) -> WorkflowMutableState {
        let mut record = WorkflowMutableState {
            execution_info: self.execution_info.clone(),
            execution_state: self.execution_state.clone(),
            next_event_id: self.next_event_id(),
            buffered_events: self.buffered_events_in_db.clone(),
            checksum: self.checksum.clone(),
            chasm_nodes: self.chasm_nodes.clone(),
            ..Default::default()
        };
        self.pending.copy_to(&mut record);
        record
    }

    pub fn namespace(&self) -> &Namespace {
        &self.namespace
    }

    pub fn execution_info(&self) -> &WorkflowExecutionInfo {
        &self.execution_info
    }

    pub fn execution_state(&self) -> &WorkflowExecutionState {
        &self.execution_state
    }

    pub fn query_registry(&self) -> &QueryRegistry {
        &self.query_registry
    }

    pub fn pending(&self) -> &Pending {
        &self.pending
    }

    pub fn workflow_key(&self) -> WorkflowKey {
        WorkflowKey::new(
            self.execution_info.namespace_id.as_str(),
            self.execution_info.workflow_id.as_str(),
            self.execution_state.run_id.as_str(),
        )
    }

    /// Records the result of a lookup in the namespace registry, after an operation failed with
    /// [`Error::NamespaceNotLoaded`]. Only a real "not found" may be recorded as such; all other
    /// errors are returned.
    pub fn provide_namespace(
        &mut self,
        key: NamespaceKey,
        found: std::result::Result<Arc<Namespace>, ServiceError>,
    ) -> Result<()> {
        let found = match found {
            Ok(namespace) => Some(namespace),
            Err(error) if matches!(error.kind(), ErrorKind::NamespaceNotFound { .. }) => None,
            Err(error) => return Err(error.into()),
        };
        self.namespaces.insert(key, found);
        Ok(())
    }

    /// `None` if there is certainly no such namespace.
    fn look_up_namespace(&self, key: NamespaceKey) -> Result<Option<&Arc<Namespace>>> {
        match self.namespaces.get(&key) {
            Some(found) => Ok(found.as_ref()),
            None => Err(Error::NamespaceNotLoaded(key)),
        }
    }

    /// The ID of the namespace that a command refers to. Old events only have the name.
    fn target_namespace_id(&self, name: &str, id: &str) -> Result<String> {
        if !id.is_empty() {
            return Ok(id.to_owned());
        }
        if name.is_empty() {
            return Ok(self.execution_info.namespace_id.clone());
        }
        let found = self.look_up_namespace(NamespaceKey::Name(name.to_owned()))?;
        found
            .map(|namespace| namespace.id().to_owned())
            .ok_or_else(|| ServiceError::namespace_not_found(name).into())
    }

    /// Current time of the run.
    pub fn now(&self) -> Time {
        crate::time::add(self.shard.now(), self.skipped())
    }

    /// Without buffered events, which `GetApproximatePersistedSize` adds in some cases.
    pub fn approximate_size(&self) -> i64 {
        self.base_size + self.pending.size()
    }

    /// `GetApproximatePersistedSize`.
    pub fn approximate_persisted_size(&self) -> i64 {
        let mut size = self.approximate_size();
        if self.is_buffer_size_acceptable() && self.has_started_workflow_task() {
            size += self.history.size_in_bytes_of_buffered_events() as i64;
        }
        size
    }

    /// Counts events that were written. Go's persistence layer does this in the execution info that
    /// it shares with mutable state.
    pub(crate) fn record_write(&mut self, written: &crate::shard::Written) {
        self.record_task_keys(&written.workflow_timeouts);
        if let Some(id) = written.close_transfer_task_id {
            self.execution_info.close_transfer_task_id = id;
        }
        if let Some(id) = written.close_visibility_task_id {
            self.execution_info.close_visibility_task_id = id;
        }
        if let Some(history) = &written.stats.history_statistics {
            self.add_history_size(history.size_diff as i64);
        }
    }

    pub fn add_history_size(&mut self, size: i64) {
        let stats = self.execution_info.execution_stats.get_or_insert_default();
        stats.history_size += size;
    }

    // Events

    pub fn next_event_id(&self) -> i64 {
        self.history.next_event_id()
    }

    pub(crate) fn persisted_buffer(&self) -> &[Stored<HistoryEvent>] {
        &self.buffered_events_in_db
    }

    pub fn has_buffered_events(&self) -> bool {
        self.history.has_buffer_events()
    }

    pub(crate) fn first_heartbeat_input(&self) -> Option<usize> {
        self.history
            .buffered_events()
            .position(|event| Self::heartbeat_eligible(event.event_type()))
    }

    pub(crate) fn new_heartbeat_inputs(
        &self,
        added: usize,
    ) -> impl Iterator<Item = EventType> + '_ {
        self.history
            .buffered_events()
            .skip(self.history.num_buffered_events().saturating_sub(added))
            .map(|event| event.event_type())
            .filter(|kind| Self::heartbeat_eligible(*kind))
    }

    fn heartbeat_eligible(kind: EventType) -> bool {
        use EventType::*;
        matches!(
            kind,
            WorkflowExecutionSignaled
                | ExternalWorkflowExecutionSignaled
                | SignalExternalWorkflowExecutionFailed
                | WorkflowExecutionCancelRequested
                | ExternalWorkflowExecutionCancelRequested
                | RequestCancelExternalWorkflowExecutionFailed
                | TimerFired
                | ChildWorkflowExecutionCompleted
                | ChildWorkflowExecutionFailed
                | ChildWorkflowExecutionTimedOut
                | ChildWorkflowExecutionCanceled
                | ChildWorkflowExecutionTerminated
                | ChildWorkflowExecutionStarted
                | StartChildWorkflowExecutionFailed
                | NexusOperationCompleted
                | NexusOperationFailed
                | NexusOperationTimedOut
                | NexusOperationCanceled
                | NexusOperationStarted
                | NexusOperationCancelRequestCompleted
                | NexusOperationCancelRequestFailed
                | ActivityTaskCompleted
                | ActivityTaskFailed
                | ActivityTaskTimedOut
                | ActivityTaskCanceled
        )
    }

    pub(crate) fn first_heartbeat_input_is_new(&self, added: usize) -> bool {
        let previous = self.history.num_buffered_events().saturating_sub(added);
        self.first_heartbeat_input()
            .is_some_and(|index| index >= previous)
    }

    /// Moves buffered events to the history unless a worker is processing a workflow task.
    pub fn flush_buffered_events(&mut self) {
        if !self.has_started_workflow_task() {
            self.flush_buffer_to_current_batch();
        }
    }

    fn flush_buffer_to_current_batch(&mut self) {
        let ids = self.history.flush_buffer_to_current_batch();
        update_pending_event_ids(&mut self.pending, &mut self.execution_state, ids);
    }

    /// Copies what is attached to a command to the event that it created.
    pub fn annotate_event(
        &mut self,
        event_id: i64,
        metadata: Option<&UserMetadata>,
        markers: &[EventGroupMarker],
    ) {
        if metadata.is_none() && markers.is_empty() {
            return;
        }
        let key = self.workflow_key();
        if let Some(event) = self.history.annotate(event_id, metadata, markers) {
            // Some events are already in the cache.
            self.shard.cache_event(&key, event);
        }
    }

    fn cache_event(&self, event: &HistoryEvent) {
        self.shard.cache_event(&self.workflow_key(), event);
    }

    /// `next_event_id` and version of the record that the next write expects in the database.
    pub fn update_condition(&self) -> (i64, i64) {
        (self.next_event_id_in_db, self.db_record_version)
    }

    pub fn set_update_condition(&mut self, next_event_id_in_db: i64, db_record_version: i64) {
        self.next_event_id_in_db = next_event_id_in_db;
        self.db_record_version = db_record_version;
    }

    // Versions

    /// Sets the version of new events to that of the last write, or to `version` if that is higher
    /// or `force` is set. Drops the events of the current transaction.
    pub fn update_current_version(&mut self, version: i64, force: bool) -> Result<()> {
        if let Some(last) = self.current_versioned_transition() {
            self.current_version = last.namespace_failover_version;
        } else if let Some(item) = self.current_version_history()?.items.last() {
            self.current_version = item.version;
        }
        if force || version > self.current_version {
            self.current_version = version;
        }
        self.history = history_builder(
            &self.shard,
            &self.settings,
            self.current_version,
            self.next_event_id_in_db,
            self.buffered_events_in_db.clone(),
        );
        self.restore_clock();
        Ok(())
    }

    fn current_version_history(&self) -> Result<&VersionHistory> {
        let histories = self.execution_info.version_histories.as_ref();
        let histories =
            histories.ok_or_else(|| Error::internal("version histories index is out of range."))?;
        Ok(version_history::current(histories)?)
    }

    pub fn current_branch_token(&self) -> Result<&[u8]> {
        Ok(&self.current_version_history()?.branch_token)
    }

    /// The version of the cluster that wrote an event of this run.
    pub(crate) fn event_version(&self, event_id: i64) -> Result<i64> {
        let history = self.current_version_history()?;
        Ok(version_history::event_version(history, event_id)?)
    }

    /// The latest state transition, if transition history is enabled.
    pub fn current_versioned_transition(&self) -> Option<&VersionedTransition> {
        self.transition_history_enabled
            .then(|| transition_history::last(&self.execution_info.transition_history))
            .flatten()
    }

    pub fn current_version(&self) -> i64 {
        let known = self.execution_info.version_histories.is_some()
            || self.current_versioned_transition().is_some();
        if known {
            self.current_version
        } else {
            EMPTY_VERSION
        }
    }

    pub fn next_transition_count(&self) -> i64 {
        if !self.transition_history_enabled {
            return 0;
        }
        self.current_versioned_transition()
            .map_or(1, |last| last.transition_count + 1)
    }

    pub fn start_version(&self) -> Result<i64> {
        if self.execution_info.version_histories.is_some()
            && let Some(first) = self.current_version_history()?.items.first()
        {
            return Ok(first.version);
        }
        let first = self.execution_info.transition_history.first();
        Ok(first
            .filter(|_| self.transition_history_enabled)
            .map_or(EMPTY_VERSION, |first| first.namespace_failover_version))
    }

    pub fn close_version(&self) -> Result<i64> {
        match self.execution_state.state() {
            State::Zombie => return self.last_write_version(),
            State::Completed => {}
            state => {
                return Err(Error::internal(format!(
                    "workflow still running, current state: {state:?}"
                )));
            }
        }
        if let Some(version) = self.history.last_event_version() {
            return Ok(version);
        }
        if self.execution_info.version_histories.is_some()
            && !self.current_version_history()?.items.is_empty()
        {
            return self.last_event_version();
        }
        if !self.transition_history_enabled {
            return Ok(EMPTY_VERSION);
        }
        if self.execution_state_updated {
            return Ok(self.current_version());
        }
        let updated = self.execution_state.last_update_versioned_transition;
        Ok(updated.map_or(EMPTY_VERSION, |t| t.namespace_failover_version))
    }

    pub fn last_write_version(&self) -> Result<i64> {
        match self.current_versioned_transition() {
            Some(last) => Ok(last.namespace_failover_version),
            None => self.last_event_version(),
        }
    }

    pub fn last_event_version(&self) -> Result<i64> {
        if self.execution_info.version_histories.is_none() {
            return Ok(EMPTY_VERSION);
        }
        Ok(version_history::last_item(self.current_version_history()?)?.version)
    }

    // State and status

    pub fn is_running(&self) -> bool {
        matches!(
            self.execution_state.state(),
            State::Created | State::Running
        )
    }

    pub fn is_paused(&self) -> bool {
        self.execution_state.status() == Status::Paused
    }

    /// Whether the record in the database is certainly the current run of the workflow ID.
    pub fn is_current_run_guaranteed(&self) -> bool {
        matches!(self.state_in_db, State::Created | State::Running)
    }

    /// Whether the run in the database is certainly not the current run of the workflow ID.
    pub fn is_non_current_run_guaranteed(&self) -> bool {
        matches!(self.state_in_db, State::Void | State::Zombie)
    }

    /// Returns whether anything changed.
    pub fn update_state_status(&mut self, state: State, status: Status) -> Result<bool> {
        let (old_state, old_status) = (self.execution_state.state(), self.execution_state.status());
        if (state, status) == (old_state, old_status) {
            return Ok(false);
        }
        if state != State::Zombie && old_state != State::Zombie {
            self.execution_state_updated = true;
            self.visibility_updated |= status != old_status;
        }
        set_state_status(&mut self.execution_state, state, status)?;
        Ok(true)
    }

    pub fn is_workflow_close_attempted(&self) -> bool {
        self.workflow_close_attempted
    }

    /// Whether anything changed that other clusters must see.
    pub fn is_state_dirty(&self) -> bool {
        (!self.chasm_updates.is_empty() && !self.callback_regeneration)
            || !self.chasm_deletes.is_empty()
            || self.history.is_dirty()
            || self.pending.is_user_data_dirty()
            || self.visibility_updated
            || self.execution_state_updated
            || self.workflow_task_updated
            || self.reset_state_updated
            || !self.updated_updates.is_empty()
            || self.machine_changes.is_dirty()
    }

    fn check_mutability(&self, action: &str) -> Result<()> {
        if self.is_running() {
            return Ok(());
        }
        tracing::warn!(action, "invalid history builder state for action");
        Err(Error::internal(
            "invalid mutable state action: mutation after finish",
        ))
    }

    /// Records which event a client request led to, so that the request can be repeated.
    pub fn has_request_id(&self, request_id: &str) -> bool {
        self.execution_state.request_ids.contains_key(request_id)
    }

    pub fn attach_request_id(&mut self, request_id: &str, event_type: EventType, event_id: i64) {
        let before = self.execution_state.encoded_len() as i64;
        let info = RequestIdInfo {
            event_type: event_type as i32,
            event_id,
            ..Default::default()
        };
        let state = &mut *self.execution_state;
        state.request_ids.insert(request_id.to_owned(), info);
        if event_type == EventType::WorkflowExecutionStarted {
            state.create_request_id = request_id.to_owned();
        }
        self.base_size += self.execution_state.encoded_len() as i64 - before;
    }

    fn update_memo(&mut self, values: impl IntoIterator<Item = (String, Payload)>) {
        temporal_common::payload::merge(&mut self.execution_info.memo, values);
        self.visibility_updated = true;
    }

    /// Merges the values into the search attributes. An empty payload deletes one.
    fn update_search_attributes(&mut self, values: impl IntoIterator<Item = (String, Payload)>) {
        temporal_common::payload::merge(&mut self.execution_info.search_attributes, values);
        self.visibility_updated = true;
    }
}

fn invalid_action(action: &str) -> Error {
    tracing::warn!(action, "invalid history builder state for action");
    Error::internal(format!("{action} operation failed"))
}

/// For errors that a client caused.
fn caller_error(action: &str, details: &str) -> Error {
    tracing::warn!(action, details, "invalid history builder state for action");
    Error::invalid_argument(format!(
        "invalid history builder state for action: {action}, {details}"
    ))
}

fn size_of(info: &Stored<WorkflowExecutionInfo>, state: &Stored<WorkflowExecutionState>) -> i64 {
    (info.encoded_len() + state.encoded_len()) as i64
}

fn history_builder(
    shard: &Arc<dyn Shard>,
    settings: &Settings,
    version: i64,
    next_event_id: i64,
    buffered_events: Vec<Stored<HistoryEvent>>,
) -> HistoryBuilder {
    let (clock, task_ids) = (Arc::clone(shard), Arc::clone(shard));
    HistoryBuilder::new(
        Arc::new(move || clock.now()),
        Arc::new(move |count| task_ids.generate_task_ids(count)),
        version,
        next_event_id,
        buffered_events,
        settings.maximum_event_batch_size_in_bytes,
    )
}

/// Parts of a record that would be ignored, and therefore lost or never executed.
fn check_ported(
    record: &WorkflowMutableState,
    settings: &Settings,
    namespace: &Namespace,
) -> Result<()> {
    let info = &record.execution_info;
    if let Some(ts) = &info.time_skipping_info {
        if namespace.is_global() && time_skipping::inert(ts) {
            return Ok(());
        }
        // Clearing an options session retains the virtual clock and the
        // transition stamp that invalidates the old fast-forward task.
        let cleared = ts.config.is_none()
            && ts.session_skip_count == 0
            && ts.fast_forward_info.is_none()
            && ts.accumulated_skipped_duration.is_some();
        let bounded = ts.config.as_ref().is_some_and(|c| {
            c.max_session_skip_count > 0
                && c.fast_forward_config.as_ref().is_some_and(|f| {
                    let duration = crate::time::from_proto_duration(f.duration.as_ref());
                    !f.id.is_empty() && duration > Duration::ZERO && duration <= settings.max_skip
                })
        }) && ts
            .fast_forward_info
            .as_ref()
            .is_some_and(|f| f.target_time.is_some());
        let child = !info.parent_workflow_id.is_empty()
            && info.parent_namespace_id == info.namespace_id
            && !info.parent_run_id.is_empty()
            && info.parent_run_id != record.execution_state.run_id
            && info.parent_initiated_id > 0
            && (info.first_execution_run_id == record.execution_state.run_id
                || (ts.initial_skipped_duration.is_some()
                    && ((!info.cron_schedule.is_empty() && info.attempt == 1)
                        || (info.has_retry_policy
                            && info.attempt > 1
                            && info.attempt <= info.retry_maximum_attempts))));
        let offset_only = child
            && ts.initial_skipped_duration.is_some()
            && ts.initial_skipped_duration == ts.accumulated_skipped_duration
            && ts.session_skip_count == 0
            && ts.fast_forward_info.is_none()
            && ts.config.as_ref().is_none_or(time_skipping::inert_config);
        if settings.time_skipping_enabled
            && !namespace.is_global()
            && !info.first_execution_run_id.is_empty()
            && (child
                || (info.parent_workflow_id.is_empty()
                    && ts.initial_skipped_duration.is_some()
                        == (info.first_execution_run_id != record.execution_state.run_id)))
            && (Duration::ZERO
                ..=crate::time::from_proto_duration(ts.accumulated_skipped_duration.as_ref()))
                .contains(&crate::time::from_proto_duration(
                    ts.initial_skipped_duration.as_ref(),
                ))
            && (offset_only
                || ((bounded || cleared)
                    && ts
                        .fast_forward_info_last_update_versioned_transition
                        .is_some()))
            && (Duration::ZERO..=settings.max_skip).contains(&crate::time::from_proto_duration(
                ts.accumulated_skipped_duration.as_ref(),
            ))
            && (info.cron_schedule.is_empty() || (child && bounded))
            && (!info.has_retry_policy || info.retry_maximum_attempts > 0)
            && info.sub_state_machines_by_type.is_empty()
            && record.activity_infos.is_empty()
            && record
                .child_execution_infos
                .values()
                .all(|c| c.namespace_id == info.namespace_id)
            && record.request_cancel_infos.is_empty()
            && record.signal_infos.is_empty()
            && ts.session_skip_count >= 0
            && ts.config.as_ref().is_none_or(|c| {
                ts.session_skip_count <= c.max_session_skip_count
                    && (!c.enabled
                        || (ts.session_skip_count < c.max_session_skip_count
                            && ts
                                .fast_forward_info
                                .as_ref()
                                .is_some_and(|f| !f.has_reached)))
            })
        {
            return Ok(());
        }
        return Err(Error::NotPorted("a run with time skipping"));
    }
    Ok(())
}

/// Replaces the ID of buffered events by the ID that they got when they were flushed.
fn update_pending_event_ids(
    pending: &mut Pending,
    state: &mut WorkflowExecutionState,
    ids: &BufferedEventIds,
) {
    for (scheduled_event_id, started_event_id) in &ids.scheduled_to_started {
        pending.set_started_event_id(*scheduled_event_id, *started_event_id);
    }
    let buffered = |info: &&mut RequestIdInfo| info.event_id == BUFFERED_EVENT_ID;
    for (request_id, event_id) in &ids.request_to_event {
        let info = state.request_ids.get_mut(request_id).filter(buffered);
        if let Some(info) = info.filter(|info| info.buffered_event_position == 0) {
            info.event_id = *event_id;
        }
    }
    for (key, event_id) in &ids.callback_mirrors {
        let info = state.request_ids.get_mut(&key.request_id).filter(buffered);
        if let Some(info) = info.filter(|info| {
            info.buffered_event_position == key.buffered_event_index + 1
                && info.event_type == key.event_type
        }) {
            info.event_id = *event_id;
            info.buffered_event_position = 0;
        }
    }
}
