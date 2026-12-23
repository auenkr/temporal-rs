//! Records exchanged with the database.
// TODO(shared): replace with `temporal_persistence::{Stored, manager}` (M3).

use std::collections::{BTreeMap, BTreeSet};
use std::ops::{Deref, DerefMut};

use prost::Message;
use temporal_proto::temporal::api::common::v1::DataBlob;
use temporal_proto::temporal::api::history::v1::HistoryEvent;
use temporal_proto::temporal::server::api::persistence::v1::{
    ActivityInfo, ChasmNodeMetadata, Checksum, ChildExecutionInfo, RequestCancelInfo, SignalInfo,
    TimerInfo, WorkflowExecutionInfo, WorkflowExecutionState,
};

/// A message read from a store and written back later. The replacement also carries the fields that
/// this version does not know, so change the message in place and never store a copy of it.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Stored<T>(T);

impl<T> Stored<T> {
    pub fn new(message: T) -> Self {
        Self(message)
    }

    /// The message alone. Unknown fields are lost, so do not store the result.
    pub fn into_message(self) -> T {
        self.0
    }
}

impl<T: Message> Stored<T> {
    /// Go's `proto.Size`. The replacement also counts the unknown fields, so do not measure the
    /// message inside instead.
    pub fn encoded_len(&self) -> usize {
        self.0.encoded_len()
    }
}

impl<T> Deref for Stored<T> {
    type Target = T;

    fn deref(&self) -> &T {
        &self.0
    }
}

impl<T> DerefMut for Stored<T> {
    fn deref_mut(&mut self) -> &mut T {
        &mut self.0
    }
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct ChasmNode {
    pub metadata: Stored<ChasmNodeMetadata>,
    pub data: Option<DataBlob>,
}

/// Mutable state as it was read.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct WorkflowMutableState {
    pub activity_infos: BTreeMap<i64, Stored<ActivityInfo>>,
    pub timer_infos: BTreeMap<String, Stored<TimerInfo>>,
    pub child_execution_infos: BTreeMap<i64, Stored<ChildExecutionInfo>>,
    pub request_cancel_infos: BTreeMap<i64, Stored<RequestCancelInfo>>,
    pub signal_infos: BTreeMap<i64, Stored<SignalInfo>>,
    pub chasm_nodes: BTreeMap<String, ChasmNode>,
    pub signal_requested_ids: BTreeSet<String>,
    pub execution_info: Stored<WorkflowExecutionInfo>,
    pub execution_state: Stored<WorkflowExecutionState>,
    pub next_event_id: i64,
    pub buffered_events: Vec<Stored<HistoryEvent>>,
    pub checksum: Option<Checksum>,
}
