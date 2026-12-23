//! Checksum of mutable state, stored with the record (`checksum.go`).

use temporal_proto::temporal::server::api::checksum::v1::MutableStateChecksumPayload;
use temporal_proto::temporal::server::api::persistence::v1::{Checksum, WorkflowMutableState};

use crate::checksum::{generate_crc32, verify as verify_crc32};
use crate::error::{Error, Result};

const PAYLOAD_VERSION: i32 = 1;

pub fn generate(state: &WorkflowMutableState) -> Checksum {
    generate_crc32(&payload(state), PAYLOAD_VERSION)
}

pub fn verify(state: &WorkflowMutableState, checksum: &Checksum) -> Result<()> {
    if checksum.version != PAYLOAD_VERSION {
        return Err(Error::internal(format!(
            "invalid checksum payload version {}",
            checksum.version
        )));
    }
    verify_crc32(&payload(state), checksum).map_err(|err| Error::internal(err.to_string()))
}

/// The IDs must be sorted. The maps are ordered by key; timers are keyed by name.
fn payload(state: &WorkflowMutableState) -> MutableStateChecksumPayload {
    let info = state.execution_info.clone().unwrap_or_default();
    let mut timers: Vec<i64> = state
        .timer_infos
        .values()
        .map(|timer| timer.started_event_id)
        .collect();
    timers.sort_unstable();
    MutableStateChecksumPayload {
        cancel_requested: info.cancel_requested,
        state: state.execution_state.as_ref().map_or(0, |s| s.state),
        last_first_event_id: info.last_first_event_id,
        next_event_id: state.next_event_id,
        last_processed_event_id: info.last_completed_workflow_task_started_event_id,
        activity_count: info.activity_count,
        child_execution_count: info.child_execution_count,
        user_timer_count: info.user_timer_count,
        request_cancel_external_count: info.request_cancel_external_count,
        signal_external_count: info.signal_external_count,
        signal_count: info.signal_count,
        workflow_task_attempt: info.workflow_task_attempt,
        workflow_task_scheduled_event_id: info.workflow_task_scheduled_event_id,
        workflow_task_started_event_id: info.workflow_task_started_event_id,
        workflow_task_version: info.workflow_task_version,
        sticky_task_queue_name: info.sticky_task_queue,
        version_histories: info.version_histories,
        pending_timer_started_event_ids: timers,
        pending_activity_scheduled_event_ids: state.activity_infos.keys().copied().collect(),
        pending_child_initiated_event_ids: state.child_execution_infos.keys().copied().collect(),
        pending_signal_initiated_event_ids: state.signal_infos.keys().copied().collect(),
        pending_req_cancel_initiated_event_ids: state
            .request_cancel_infos
            .keys()
            .copied()
            .collect(),
        pending_chasm_node_paths: state.chasm_nodes.keys().cloned().collect(),
        // Go never sets these.
        status: 0,
        last_write_version: 0,
        last_write_event_id: 0,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use temporal_proto::temporal::server::api::persistence::v1::{
        ActivityInfo, TimerInfo, WorkflowExecutionInfo,
    };

    fn state() -> WorkflowMutableState {
        let timer = |id| TimerInfo {
            started_event_id: id,
            ..Default::default()
        };
        WorkflowMutableState {
            execution_info: Some(WorkflowExecutionInfo {
                workflow_task_attempt: 1,
                ..Default::default()
            }),
            next_event_id: 12,
            timer_infos: [("a".to_owned(), timer(9)), ("b".to_owned(), timer(5))].into(),
            activity_infos: [(7, ActivityInfo::default()), (6, ActivityInfo::default())].into(),
            ..Default::default()
        }
    }

    #[test]
    fn ids_are_sorted() {
        let payload = payload(&state());
        assert_eq!(payload.pending_timer_started_event_ids, [5, 9]);
        assert_eq!(payload.pending_activity_scheduled_event_ids, [6, 7]);
    }

    #[test]
    fn detects_changes() {
        let mut state = state();
        let checksum = generate(&state);
        assert_eq!(verify(&state, &checksum), Ok(()));
        state.next_event_id += 1;
        assert!(verify(&state, &checksum).is_err());
        let other_version = Checksum {
            version: 2,
            ..checksum
        };
        assert!(verify(&state, &other_version).is_err());
    }
}
