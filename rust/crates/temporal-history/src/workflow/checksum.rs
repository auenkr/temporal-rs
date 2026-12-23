//! Checksum of mutable state, stored with the record (`checksum.go`).

use temporal_proto::temporal::server::api::checksum::v1::MutableStateChecksumPayload;
use temporal_proto::temporal::server::api::persistence::v1::{Checksum, WorkflowExecutionInfo};

use super::pending::Pending;
use crate::checksum::{generate_crc32, verify as verify_crc32};
use crate::error::{Error, Result};

const PAYLOAD_VERSION: i32 = 1;

/// The parts of mutable state that the checksum covers.
#[derive(Clone, Copy)]
pub struct Content<'a> {
    pub info: &'a WorkflowExecutionInfo,
    /// `WorkflowExecutionState.state`.
    pub state: i32,
    pub next_event_id: i64,
    pub pending: &'a Pending,
    /// Sorted.
    pub chasm_node_paths: &'a [String],
}

pub fn generate(content: Content<'_>) -> Checksum {
    generate_crc32(&payload(content), PAYLOAD_VERSION)
}

pub fn verify(content: Content<'_>, checksum: &Checksum) -> Result<()> {
    if checksum.version != PAYLOAD_VERSION {
        return Err(Error::internal(format!(
            "invalid checksum payload version {}",
            checksum.version
        )));
    }
    verify_crc32(&payload(content), checksum).map_err(|err| Error::internal(err.to_string()))
}

/// The IDs must be sorted. The maps are ordered by key; timers are keyed by name.
fn payload(content: Content<'_>) -> MutableStateChecksumPayload {
    let Content { info, pending, .. } = content;
    let timers = pending.timers().items().values();
    let mut timers: Vec<i64> = timers.map(|timer| timer.started_event_id).collect();
    timers.sort_unstable();
    MutableStateChecksumPayload {
        cancel_requested: info.cancel_requested,
        state: content.state,
        last_first_event_id: info.last_first_event_id,
        next_event_id: content.next_event_id,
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
        sticky_task_queue_name: info.sticky_task_queue.clone(),
        version_histories: info.version_histories.clone(),
        pending_timer_started_event_ids: timers,
        pending_activity_scheduled_event_ids: pending.activities().ids(),
        pending_child_initiated_event_ids: pending.children().ids(),
        pending_signal_initiated_event_ids: pending.signals().ids(),
        pending_req_cancel_initiated_event_ids: pending.request_cancels().ids(),
        pending_chasm_node_paths: content.chasm_node_paths.to_vec(),
        // Go never sets these.
        status: 0,
        last_write_version: 0,
        last_write_event_id: 0,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use temporal_proto::temporal::server::api::persistence::v1::{ActivityInfo, TimerInfo};

    fn pending() -> Pending {
        let mut pending = Pending::default();
        for (id, started_event_id) in [("a", 9), ("b", 5)] {
            pending.add_timer(TimerInfo {
                timer_id: id.to_owned(),
                started_event_id,
                ..Default::default()
            });
        }
        for scheduled_event_id in [7, 6] {
            pending.add_activity(ActivityInfo {
                scheduled_event_id,
                ..Default::default()
            });
        }
        pending
    }

    #[test]
    fn covers_sorted_ids_and_detects_changes() {
        let (info, pending) = (WorkflowExecutionInfo::default(), pending());
        let content = Content {
            info: &info,
            state: 2,
            next_event_id: 12,
            pending: &pending,
            chasm_node_paths: &[],
        };
        let payload = payload(content);
        assert_eq!(payload.pending_timer_started_event_ids, [5, 9]);
        assert_eq!(payload.pending_activity_scheduled_event_ids, [6, 7]);

        let checksum = generate(content);
        assert_eq!(verify(content, &checksum), Ok(()));
        let changed = Content {
            next_event_id: 13,
            ..content
        };
        assert!(verify(changed, &checksum).is_err());
        let other_version = Checksum {
            version: 2,
            ..checksum
        };
        assert!(verify(content, &other_version).is_err());
    }
}
