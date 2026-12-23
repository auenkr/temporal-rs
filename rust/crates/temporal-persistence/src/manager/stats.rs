//! Sizes of mutable state, for metrics and size limits (`size.go` and `size_util.go`).

use std::collections::{BTreeMap, BTreeSet};

use prost::encoding::encoded_len_varint;
use temporal_proto::temporal::server::api::persistence::v1::WorkflowExecutionInfo;

use crate::blob::{DataBlob, EncodingType};
use crate::types::{
    ChasmNode, HistoryTasks, WorkflowMutableState, WorkflowMutation, WorkflowSnapshot,
};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct HistoryStatistics {
    pub size_diff: usize,
    pub count_diff: usize,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct MutableStateStatistics {
    pub total_size: usize,
    /// `None` for reads.
    pub history_statistics: Option<HistoryStatistics>,

    pub execution_info_size: usize,
    pub execution_state_size: usize,

    pub activity_info_size: usize,
    pub activity_info_count: usize,
    pub total_activity_count: i64,

    pub timer_info_size: usize,
    pub timer_info_count: usize,
    pub total_user_timer_count: i64,

    pub child_info_size: usize,
    pub child_info_count: usize,
    pub total_child_execution_count: i64,

    pub request_cancel_info_size: usize,
    pub request_cancel_info_count: usize,
    pub total_request_cancel_external_count: i64,

    pub signal_info_size: usize,
    pub signal_info_count: usize,
    pub total_signal_external_count: i64,

    pub signal_request_id_size: usize,
    pub signal_request_id_count: usize,
    pub total_signal_count: i64,

    pub buffered_events_size: usize,
    pub buffered_events_count: usize,

    /// By category name. Empty for reads.
    pub task_count_by_category: BTreeMap<&'static str, usize>,

    pub update_info_count: usize,
    pub total_update_count: i64,

    pub chasm_total_size: usize,
}

/// The size of the blob as a protobuf message.
pub(super) fn blob_size(blob: &DataBlob) -> usize {
    let encoding = match blob.encoding_type {
        EncodingType::Unspecified => 0,
        EncodingType::Proto3 | EncodingType::Json => 2,
    };
    let data = match blob.data.len() {
        0 => 0,
        n => 1 + encoded_len_varint(n as u64) + n,
    };
    encoding + data
}

trait KeySize {
    fn key_size(&self) -> usize;
}

impl KeySize for i64 {
    fn key_size(&self) -> usize {
        8
    }
}

impl KeySize for String {
    fn key_size(&self) -> usize {
        self.len()
    }
}

fn map_size<K: KeySize>(map: &BTreeMap<K, DataBlob>) -> usize {
    map.iter().map(|(k, v)| k.key_size() + blob_size(v)).sum()
}

fn keys_size<'a, K: KeySize + 'a>(keys: impl IntoIterator<Item = &'a K>) -> usize {
    keys.into_iter().map(KeySize::key_size).sum()
}

fn changes<K: KeySize>(upserts: &BTreeMap<K, DataBlob>, deletes: &BTreeSet<K>) -> (usize, usize) {
    (
        map_size(upserts) + keys_size(deletes),
        upserts.len() + deletes.len(),
    )
}

fn chasm_size(nodes: &BTreeMap<String, ChasmNode>) -> usize {
    nodes
        .iter()
        .map(|(path, node)| {
            path.len() + blob_size(&node.metadata) + node.data.as_ref().map_or(0, blob_size)
        })
        .sum()
}

fn task_counts(tasks: &HistoryTasks) -> BTreeMap<&'static str, usize> {
    tasks.iter().map(|(c, t)| (c.name, t.len())).collect()
}

impl MutableStateStatistics {
    /// Fills in the totals of the execution info and sums up the sizes.
    fn finish(mut self, info: &WorkflowExecutionInfo) -> Self {
        self.total_activity_count = info.activity_count;
        self.total_user_timer_count = info.user_timer_count;
        self.total_child_execution_count = info.child_execution_count;
        self.total_request_cancel_external_count = info.request_cancel_external_count;
        self.total_signal_external_count = info.signal_external_count;
        self.total_signal_count = info.signal_count;
        self.total_update_count = info.update_count;
        self.update_info_count = info.update_infos.len();
        self.total_size = self.execution_info_size
            + self.execution_state_size
            + self.activity_info_size
            + self.timer_info_size
            + self.child_info_size
            + self.request_cancel_info_size
            + self.signal_info_size
            + self.signal_request_id_size
            + self.buffered_events_size
            + self.chasm_total_size;
        self
    }

    pub(super) fn of_state(state: &WorkflowMutableState, info: &WorkflowExecutionInfo) -> Self {
        Self {
            execution_info_size: blob_size(&state.execution_info),
            execution_state_size: blob_size(&state.execution_state),
            activity_info_size: map_size(&state.activity_infos),
            activity_info_count: state.activity_infos.len(),
            timer_info_size: map_size(&state.timer_infos),
            timer_info_count: state.timer_infos.len(),
            child_info_size: map_size(&state.child_execution_infos),
            child_info_count: state.child_execution_infos.len(),
            request_cancel_info_size: map_size(&state.request_cancel_infos),
            request_cancel_info_count: state.request_cancel_infos.len(),
            signal_info_size: map_size(&state.signal_infos),
            signal_info_count: state.signal_infos.len(),
            signal_request_id_size: keys_size(&state.signal_requested_ids),
            signal_request_id_count: state.signal_requested_ids.len(),
            buffered_events_size: state.buffered_events.iter().map(blob_size).sum(),
            buffered_events_count: state.buffered_events.len(),
            chasm_total_size: chasm_size(&state.chasm_nodes),
            ..Default::default()
        }
        .finish(info)
    }

    pub(super) fn of_mutation(
        mutation: &WorkflowMutation,
        info: &WorkflowExecutionInfo,
        history: HistoryStatistics,
    ) -> Self {
        let m = mutation;
        let (activity_info_size, activity_info_count) =
            changes(&m.upsert_activity_infos, &m.delete_activity_infos);
        let (timer_info_size, timer_info_count) =
            changes(&m.upsert_timer_infos, &m.delete_timer_infos);
        let (child_info_size, child_info_count) = changes(
            &m.upsert_child_execution_infos,
            &m.delete_child_execution_infos,
        );
        let (request_cancel_info_size, request_cancel_info_count) = changes(
            &m.upsert_request_cancel_infos,
            &m.delete_request_cancel_infos,
        );
        let (signal_info_size, signal_info_count) =
            changes(&m.upsert_signal_infos, &m.delete_signal_infos);
        Self {
            history_statistics: Some(history),
            execution_info_size: blob_size(&m.execution_info),
            execution_state_size: blob_size(&m.execution_state),
            activity_info_size,
            activity_info_count,
            timer_info_size,
            timer_info_count,
            child_info_size,
            child_info_count,
            request_cancel_info_size,
            request_cancel_info_count,
            signal_info_size,
            signal_info_count,
            signal_request_id_size: keys_size(&m.upsert_signal_requested_ids)
                + keys_size(&m.delete_signal_requested_ids),
            signal_request_id_count: m.upsert_signal_requested_ids.len()
                + m.delete_signal_requested_ids.len(),
            buffered_events_size: m.new_buffered_events.as_ref().map_or(0, blob_size),
            buffered_events_count: usize::from(m.new_buffered_events.is_some()),
            task_count_by_category: task_counts(&m.tasks),
            chasm_total_size: chasm_size(&m.upsert_chasm_nodes) + keys_size(&m.delete_chasm_nodes),
            ..Default::default()
        }
        .finish(info)
    }

    pub(super) fn of_snapshot(
        snapshot: &WorkflowSnapshot,
        info: &WorkflowExecutionInfo,
        history: HistoryStatistics,
    ) -> Self {
        let s = snapshot;
        Self {
            history_statistics: Some(history),
            execution_info_size: blob_size(&s.execution_info),
            execution_state_size: blob_size(&s.execution_state),
            activity_info_size: map_size(&s.activity_infos),
            activity_info_count: s.activity_infos.len(),
            timer_info_size: map_size(&s.timer_infos),
            timer_info_count: s.timer_infos.len(),
            child_info_size: map_size(&s.child_execution_infos),
            child_info_count: s.child_execution_infos.len(),
            request_cancel_info_size: map_size(&s.request_cancel_infos),
            request_cancel_info_count: s.request_cancel_infos.len(),
            signal_info_size: map_size(&s.signal_infos),
            signal_info_count: s.signal_infos.len(),
            signal_request_id_size: keys_size(&s.signal_requested_ids),
            signal_request_id_count: s.signal_requested_ids.len(),
            task_count_by_category: task_counts(&s.tasks),
            chasm_total_size: chasm_size(&s.chasm_nodes),
            ..Default::default()
        }
        .finish(info)
    }
}
