//! Fields of a pending activity that change together (`activity.go`).

use prost_types::Timestamp;
use temporal_proto::temporal::api::enums::v1::PendingActivityState;
use temporal_proto::temporal::api::failure::v1::Failure;
use temporal_proto::temporal::server::api::persistence::v1::ActivityInfo;

use crate::constants::{EMPTY_EVENT_ID, EMPTY_VERSION};

/// Bits of `ActivityInfo.timer_task_status`: timers for which a task exists. Persisted.
pub mod timer_task_status {
    pub const NONE: i32 = 0;
    pub const START_TO_CLOSE: i32 = 1 << 0;
    pub const SCHEDULE_TO_START: i32 = 1 << 1;
    pub const SCHEDULE_TO_CLOSE: i32 = 1 << 2;
    pub const HEARTBEAT: i32 = 1 << 3;
    /// Timers that start again with every attempt.
    pub const PER_ATTEMPT: i32 = START_TO_CLOSE | SCHEDULE_TO_START | HEARTBEAT;
}

pub fn state(ai: &ActivityInfo) -> PendingActivityState {
    if ai.cancel_requested {
        PendingActivityState::CancelRequested
    } else if ai.started_event_id != EMPTY_EVENT_ID {
        PendingActivityState::Started
    } else {
        PendingActivityState::Scheduled
    }
}

/// Whether the activity waits for the next attempt.
pub fn is_pending_retry(ai: &ActivityInfo) -> bool {
    state(ai) == PendingActivityState::Scheduled
        && !ai.paused
        && ai.has_retry_policy
        && ai.attempt > 1
}

pub fn clear_started_state(ai: &mut ActivityInfo) {
    ai.started_event_id = EMPTY_EVENT_ID;
    ai.start_version = EMPTY_VERSION;
    ai.request_id.clear();
    ai.started_time = None;
    ai.started_clock = None;
    ai.limiters.clear();
}

/// Prepares the activity for its next attempt.
pub fn update_for_retry(
    ai: &mut ActivityInfo,
    version: i64,
    attempt: i32,
    failure: Option<Failure>,
    next_scheduled_time: Option<Timestamp>,
    increment_stamp: bool,
) {
    let previous_attempt = ai.attempt;
    ai.attempt = attempt;
    ai.version = version;
    ai.scheduled_time = next_scheduled_time;
    clear_started_state(ai);
    ai.timer_task_status &= !timer_task_status::PER_ATTEMPT;
    ai.retry_last_worker_identity = ai.started_identity.clone();
    ai.retry_last_failure = failure;
    // Set when the user resets the activity including its heartbeat. The running attempt may still
    // send heartbeats, so the details are dropped only here.
    if ai.reset_heartbeats {
        ai.last_heartbeat_details = None;
        ai.last_heartbeat_update_time = None;
    }
    ai.activity_reset = false;
    ai.reset_heartbeats = false;
    // Invalidates tasks of the previous attempt.
    if increment_stamp && attempt > previous_attempt {
        ai.stamp += 1;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use temporal_proto::temporal::api::common::v1::Payloads;

    fn started() -> ActivityInfo {
        ActivityInfo {
            attempt: 1,
            has_retry_policy: true,
            started_event_id: 7,
            start_version: 3,
            request_id: "request".to_owned(),
            started_time: Some(Timestamp::default()),
            started_identity: "worker".to_owned(),
            timer_task_status: timer_task_status::PER_ATTEMPT
                | timer_task_status::SCHEDULE_TO_CLOSE,
            last_heartbeat_details: Some(Payloads::default()),
            last_heartbeat_update_time: Some(Timestamp::default()),
            ..Default::default()
        }
    }

    #[test]
    fn states() {
        let mut ai = started();
        assert_eq!(state(&ai), PendingActivityState::Started);
        assert!(!is_pending_retry(&ai));
        ai.cancel_requested = true;
        assert_eq!(state(&ai), PendingActivityState::CancelRequested);
    }

    #[test]
    fn retry() {
        let next = Some(Timestamp {
            seconds: 5,
            nanos: 0,
        });
        let mut ai = started();
        update_for_retry(&mut ai, 4, 2, Some(Failure::default()), next, true);
        let expected = ActivityInfo {
            version: 4,
            attempt: 2,
            has_retry_policy: true,
            scheduled_time: next,
            started_identity: "worker".to_owned(),
            retry_last_worker_identity: "worker".to_owned(),
            retry_last_failure: Some(Failure::default()),
            timer_task_status: timer_task_status::SCHEDULE_TO_CLOSE,
            last_heartbeat_details: Some(Payloads::default()),
            last_heartbeat_update_time: Some(Timestamp::default()),
            stamp: 1,
            ..Default::default()
        };
        assert_eq!(ai, expected);
        assert!(is_pending_retry(&ai));

        // The same attempt again: no new stamp. A reset drops the heartbeat.
        ai.reset_heartbeats = true;
        ai.activity_reset = true;
        update_for_retry(&mut ai, 4, 2, None, next, true);
        assert_eq!(ai.stamp, 1);
        assert_eq!(ai.last_heartbeat_details, None);
        assert_eq!(ai.last_heartbeat_update_time, None);
        assert!(!ai.reset_heartbeats && !ai.activity_reset);
    }
}
