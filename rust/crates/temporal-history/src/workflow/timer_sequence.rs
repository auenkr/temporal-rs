//! Order in which the timers of an execution fire (`timer_sequence.go`).
//!
//! Only the first timer of each kind has a task in the timer queue. The next one is created when
//! that task runs or when a transaction closes.

use temporal_proto::temporal::api::enums::v1::TimeoutType;
use temporal_proto::temporal::server::api::persistence::v1::{ActivityInfo, TimerInfo};

use super::activity::timer_task_status;
use crate::constants::EMPTY_EVENT_ID;
use crate::time::{Time, add, from_proto_duration, time_value};

/// `TimerInfo.task_status` if a task exists for the user timer. Persisted.
pub const USER_TIMER_TASK_CREATED: i64 = 1;

/// The order of the fields is the order of the timers.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Timer {
    pub time: Time,
    /// Scheduled event of an activity, or started event of a user timer.
    pub event_id: i64,
    pub timeout_type: TimeoutType,
    pub task_created: bool,
    pub attempt: i32,
}

pub fn user_timers<'a>(infos: impl IntoIterator<Item = &'a TimerInfo>) -> Vec<Timer> {
    let mut timers: Vec<Timer> = infos.into_iter().map(user_timer).collect();
    timers.sort_unstable();
    timers
}

fn user_timer(info: &TimerInfo) -> Timer {
    Timer {
        time: time_value(info.expiry_time.as_ref()),
        event_id: info.started_event_id,
        timeout_type: TimeoutType::StartToClose,
        task_created: info.task_status == USER_TIMER_TASK_CREATED,
        attempt: 1,
    }
}

/// Paused activities have no timers.
pub fn activity_timers<'a>(infos: impl IntoIterator<Item = &'a ActivityInfo>) -> Vec<Timer> {
    let mut timers: Vec<Timer> = infos
        .into_iter()
        .filter(|ai| !ai.paused)
        .flat_map(|ai| deadlines(ai).into_iter().flatten())
        .collect();
    timers.sort_unstable();
    timers
}

const ACTIVITY_TIMEOUTS: [TimeoutType; 4] = [
    TimeoutType::ScheduleToClose,
    TimeoutType::ScheduleToStart,
    TimeoutType::StartToClose,
    TimeoutType::Heartbeat,
];

/// The timers of one activity, in the order of [`ACTIVITY_TIMEOUTS`]. `None` if a timer does not
/// apply in the current state or has no timeout.
fn deadlines(ai: &ActivityInfo) -> [Option<Timer>; 4] {
    ACTIVITY_TIMEOUTS.map(|timeout_type| activity_timer(ai, timeout_type))
}

pub fn activity_timer(ai: &ActivityInfo, timeout_type: TimeoutType) -> Option<Timer> {
    if ai.scheduled_event_id == EMPTY_EVENT_ID {
        return None;
    }
    let started = ai.started_event_id != EMPTY_EVENT_ID;
    let (applies, timeout, since) = match timeout_type {
        // Old records have no first scheduled time.
        TimeoutType::ScheduleToClose => (
            true,
            &ai.schedule_to_close_timeout,
            time_value(
                ai.first_scheduled_time
                    .as_ref()
                    .or(ai.scheduled_time.as_ref()),
            ),
        ),
        TimeoutType::ScheduleToStart => (
            !started,
            &ai.schedule_to_start_timeout,
            time_value(ai.scheduled_time.as_ref()),
        ),
        TimeoutType::StartToClose => (
            started,
            &ai.start_to_close_timeout,
            time_value(ai.started_time.as_ref()),
        ),
        TimeoutType::Heartbeat => (
            started,
            &ai.heartbeat_timeout,
            time_value(ai.started_time.as_ref())
                .max(time_value(ai.last_heartbeat_update_time.as_ref())),
        ),
        TimeoutType::Unspecified => return None,
    };
    let timeout = from_proto_duration(timeout.as_ref());
    if !applies || timeout.is_zero() {
        return None;
    }
    Some(Timer {
        time: add(since, timeout),
        event_id: ai.scheduled_event_id,
        timeout_type,
        task_created: ai.timer_task_status & timer_mask(timeout_type) != 0,
        attempt: ai.attempt,
    })
}

/// Bit of the timer in `ActivityInfo.timer_task_status`.
pub fn timer_mask(timeout_type: TimeoutType) -> i32 {
    match timeout_type {
        TimeoutType::Unspecified => timer_task_status::NONE,
        TimeoutType::StartToClose => timer_task_status::START_TO_CLOSE,
        TimeoutType::ScheduleToStart => timer_task_status::SCHEDULE_TO_START,
        TimeoutType::ScheduleToClose => timer_task_status::SCHEDULE_TO_CLOSE,
        TimeoutType::Heartbeat => timer_task_status::HEARTBEAT,
    }
}

/// Bits of the timers that fire at another time after the change, or that exist in only one of
/// the two versions. Their tasks must be created again.
pub fn changed_timers(before: &ActivityInfo, after: &ActivityInfo) -> i32 {
    let time = |timer: Option<Timer>| timer.map(|timer| timer.time);
    ACTIVITY_TIMEOUTS
        .into_iter()
        .filter(|&t| time(activity_timer(before, t)) != time(activity_timer(after, t)))
        .fold(timer_task_status::NONE, |mask, t| mask | timer_mask(t))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::time::{Duration, to_proto_duration, to_proto_timestamp};
    use chrono::{TimeDelta, TimeZone, Utc};
    use timer_task_status as status;

    fn at(millis: i64) -> Time {
        Utc.with_ymd_and_hms(2026, 1, 2, 3, 4, 5).unwrap() + TimeDelta::milliseconds(millis)
    }

    /// Timeouts as in the Go tests: 10 s, 1000 s, 100 s and 1 s.
    fn activity() -> ActivityInfo {
        let seconds = |s| Some(to_proto_duration(Duration::from_secs(s)));
        ActivityInfo {
            scheduled_event_id: 234,
            scheduled_time: Some(to_proto_timestamp(at(0))),
            first_scheduled_time: Some(to_proto_timestamp(at(0))),
            schedule_to_start_timeout: seconds(10),
            schedule_to_close_timeout: seconds(1000),
            start_to_close_timeout: seconds(100),
            heartbeat_timeout: seconds(1),
            attempt: 12,
            ..Default::default()
        }
    }

    fn started() -> ActivityInfo {
        ActivityInfo {
            started_event_id: 345,
            started_time: Some(to_proto_timestamp(at(200))),
            ..activity()
        }
    }

    fn summary(ai: &ActivityInfo) -> Vec<(TimeoutType, Time, bool)> {
        activity_timers([ai])
            .into_iter()
            .map(|t| {
                assert_eq!((t.event_id, t.attempt), (234, 12));
                (t.timeout_type, t.time, t.task_created)
            })
            .collect()
    }

    #[test]
    fn user_timers_are_sorted() {
        let info = |event_id, millis, task_status| TimerInfo {
            started_event_id: event_id,
            expiry_time: Some(to_proto_timestamp(at(millis))),
            task_status,
            ..Default::default()
        };
        let timer = |event_id, millis, task_created| Timer {
            time: at(millis),
            event_id,
            timeout_type: TimeoutType::StartToClose,
            task_created,
            attempt: 1,
        };
        let infos = [info(4567, 200, 0), info(456, 100, 1), info(9, 200, 0)];
        assert_eq!(
            user_timers(&infos),
            [
                timer(456, 100, true),
                timer(9, 200, false),
                timer(4567, 200, false)
            ]
        );
        assert_eq!(user_timers([]), []);
    }

    #[test]
    fn not_started() {
        let mut ai = activity();
        ai.timer_task_status = status::SCHEDULE_TO_CLOSE | status::SCHEDULE_TO_START;
        assert_eq!(
            summary(&ai),
            [
                (TimeoutType::ScheduleToStart, at(10_000), true),
                (TimeoutType::ScheduleToClose, at(1_000_000), true)
            ]
        );
        ai.paused = true;
        assert_eq!(summary(&ai), []);
        ai.paused = false;
        ai.scheduled_event_id = EMPTY_EVENT_ID;
        assert_eq!(activity_timers([&ai]), []);
    }

    #[test]
    fn started_and_heartbeat() {
        let mut ai = started();
        ai.timer_task_status = status::SCHEDULE_TO_CLOSE | status::HEARTBEAT;
        let rest = [
            (TimeoutType::StartToClose, at(100_200), false),
            (TimeoutType::ScheduleToClose, at(1_000_000), true),
        ];
        assert_eq!(summary(&ai)[0], (TimeoutType::Heartbeat, at(1200), true));
        assert_eq!(summary(&ai)[1..], rest);

        ai.last_heartbeat_update_time = Some(to_proto_timestamp(at(400)));
        assert_eq!(summary(&ai)[0], (TimeoutType::Heartbeat, at(1400), true));
        // A heartbeat of an earlier attempt does not count.
        ai.last_heartbeat_update_time = Some(to_proto_timestamp(at(100)));
        assert_eq!(summary(&ai)[0], (TimeoutType::Heartbeat, at(1200), true));

        ai.heartbeat_timeout = None;
        assert_eq!(summary(&ai), rest);
    }

    #[test]
    fn schedule_to_close_covers_all_attempts() {
        let mut ai = activity();
        ai.scheduled_time = Some(to_proto_timestamp(at(5000)));
        let time = |ai: &ActivityInfo| activity_timer(ai, TimeoutType::ScheduleToClose).unwrap();
        assert_eq!(time(&ai).time, at(1_000_000));
        ai.first_scheduled_time = None;
        assert_eq!(time(&ai).time, at(1_005_000));
    }

    #[test]
    fn order() {
        let timer = |millis, event_id, timeout_type| Timer {
            time: at(millis),
            event_id,
            timeout_type,
            task_created: false,
            attempt: 1,
        };
        let timers = [
            timer(1, 9, TimeoutType::Heartbeat),
            timer(2, 3, TimeoutType::StartToClose),
            timer(2, 3, TimeoutType::ScheduleToStart),
            timer(2, 4, TimeoutType::StartToClose),
        ];
        assert!(timers.is_sorted());
    }

    #[test]
    fn changes() {
        assert_eq!(changed_timers(&activity(), &activity()), status::NONE);
        // Schedule-to-close is the only timer that both have.
        assert_eq!(changed_timers(&activity(), &started()), status::PER_ATTEMPT);
        let mut moved = activity();
        moved.schedule_to_close_timeout = None;
        assert_eq!(
            changed_timers(&activity(), &moved),
            status::SCHEDULE_TO_CLOSE
        );
    }
}
