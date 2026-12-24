//! What a transaction writes.
// TODO(shared): replace with `temporal_persistence::manager::execution`, once its tasks are generic (M3).

use std::collections::{BTreeMap, BTreeSet};

use temporal_persistence::Stored;
use temporal_proto::temporal::api::history::v1::HistoryEvent;
use temporal_proto::temporal::server::api::persistence::v1::{
    ActivityInfo, Checksum, ChildExecutionInfo, RequestCancelInfo, SignalInfo,
    TimerInfo, WorkflowExecutionInfo, WorkflowExecutionState,
};

use crate::tasks::{Category, Key, Task};

/// Changes to a run.
#[derive(Clone, Debug, PartialEq)]
pub struct WorkflowMutation {
    pub execution_info: Stored<WorkflowExecutionInfo>,
    pub execution_state: Stored<WorkflowExecutionState>,
    pub next_event_id: i64,

    pub upsert_activity_infos: BTreeMap<i64, Stored<ActivityInfo>>,
    pub delete_activity_infos: BTreeSet<i64>,
    pub upsert_timer_infos: BTreeMap<String, Stored<TimerInfo>>,
    pub delete_timer_infos: BTreeSet<String>,
    pub upsert_child_execution_infos: BTreeMap<i64, Stored<ChildExecutionInfo>>,
    pub delete_child_execution_infos: BTreeSet<i64>,
    pub upsert_request_cancel_infos: BTreeMap<i64, Stored<RequestCancelInfo>>,
    pub delete_request_cancel_infos: BTreeSet<i64>,
    pub upsert_signal_infos: BTreeMap<i64, Stored<SignalInfo>>,
    pub delete_signal_infos: BTreeSet<i64>,
    pub upsert_signal_requested_ids: BTreeSet<String>,
    pub delete_signal_requested_ids: BTreeSet<String>,
    pub new_buffered_events: Vec<Stored<HistoryEvent>>,
    pub clear_buffered_events: bool,

    pub tasks: BTreeMap<Category, Vec<Task>>,
    pub best_effort_delete_tasks: BTreeMap<Category, Vec<Key>>,

    /// Expected next event ID, used only when `db_record_version` is 0.
    pub condition: i64,
    pub db_record_version: i64,
    pub checksum: Option<Checksum>,
}

/// The whole state of a run.
#[derive(Clone, Debug, PartialEq)]
pub struct WorkflowSnapshot {
    pub execution_info: Stored<WorkflowExecutionInfo>,
    pub execution_state: Stored<WorkflowExecutionState>,
    pub next_event_id: i64,

    pub activity_infos: BTreeMap<i64, Stored<ActivityInfo>>,
    pub timer_infos: BTreeMap<String, Stored<TimerInfo>>,
    pub child_execution_infos: BTreeMap<i64, Stored<ChildExecutionInfo>>,
    pub request_cancel_infos: BTreeMap<i64, Stored<RequestCancelInfo>>,
    pub signal_infos: BTreeMap<i64, Stored<SignalInfo>>,
    pub signal_requested_ids: BTreeSet<String>,

    pub tasks: BTreeMap<Category, Vec<Task>>,

    /// Expected next event ID, used only when `db_record_version` is 0.
    pub condition: i64,
    pub db_record_version: i64,
    pub checksum: Option<Checksum>,
}
