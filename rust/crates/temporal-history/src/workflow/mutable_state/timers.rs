//! Timers of the workflow, and the tasks for the next timer that fires.

use temporal_common::enums::GoEnum;
use temporal_common::failure;
use temporal_proto::temporal::api::command::v1::StartTimerCommandAttributes;
use temporal_proto::temporal::api::enums::v1::{RetryState, TimeoutType};
use temporal_proto::temporal::api::failure::v1::failure::FailureInfo;
use temporal_proto::temporal::api::history::v1::{
    HistoryEvent, TimerCanceledEventAttributes, TimerFiredEventAttributes,
    TimerStartedEventAttributes,
};
use temporal_proto::temporal::server::api::persistence::v1::TimerInfo;
use temporal_worker_versioning::Version;

use super::{MutableState, caller_error, invalid_action};
use crate::constants::EMPTY_EVENT_ID;
use crate::error::{Error, Result};
use crate::history_builder::EventAttributes;
use crate::tasks::TaskKind;
use crate::time::{self, from_proto_duration, time_value, to_proto_timestamp};
use crate::workflow::activity_metrics::{Attempt, TimedOut};
use crate::workflow::timer_sequence::{
    Timer, USER_TIMER_TASK_CREATED, activity_timers, timer_mask, user_timers,
};

/// `common.FailureReasonActivityRetryScheduleToCloseTimeout`.
pub(super) const NO_TIME_FOR_RETRY: &str = "Not enough time to schedule next retry before activity ScheduleToClose timeout, giving up retrying";

const STARTED: &str = "add-timer-started-event";
const FIRED: &str = "add-timer-fired-event";
const CANCELED: &str = "add-timer-canceled-event";

fn duplicate_or_unknown(action: &str, timer_id: &str) -> Error {
    caller_error(action, &format!("TimerID: {timer_id}"))
}

impl MutableState {
    /// A queue task wakes the whole timer sequence, even when the original
    /// timer has since been canceled. SQL can truncate deadlines to milliseconds.
    pub(crate) fn fire_due_user_timers(&mut self, fire_time: time::Time) -> Result<bool> {
        let cutoff = self.now().max(fire_time).timestamp_millis();
        let infos = self.pending.timers().items().values();
        let timers = user_timers(infos.map(|info| &**info));
        let mut fired = false;
        for timer in timers {
            if timer.time.timestamp_millis() > cutoff {
                break;
            }
            let id = self
                .pending
                .timer_by_event_id(timer.event_id)
                .ok_or_else(|| Error::internal(format!("missing timer {}", timer.event_id)))?
                .timer_id
                .clone();
            self.add_timer_fired(&id)?;
            fired = true;
        }
        Ok(fired)
    }

    /// Times out the attempts whose deadline has passed and retries the activities that allow it.
    /// `timeout_type` and `event_id` are those of the timer that fired at `fire_time`, but it wakes
    /// the whole sequence. Returns whether anything changed, and the attempts that timed out. Go
    /// ignores errors of a retry and here they keep the task, but a pending activity of a running
    /// workflow gives neither a reason for one.
    pub(crate) fn time_out_due_activities(
        &mut self,
        timeout_type: TimeoutType,
        event_id: i64,
        fire_time: time::Time,
    ) -> Result<(bool, Vec<TimedOut>)> {
        let mut changed = false;
        let mut timed_out = Vec::new();
        if timeout_type == TimeoutType::Heartbeat
            && let Some(ai) = self.pending.activity(event_id)
        {
            let status = ai.timer_task_status & !timer_mask(TimeoutType::Heartbeat);
            let expected = self.pending.heartbeat_timer(event_id);
            if expected.is_none_or(|t| t.timestamp_millis() <= fire_time.timestamp_millis()) {
                // This was the last heartbeat timer, so the transaction has to create the next one.
                self.pending
                    .set_activity_timer_status(event_id, status, None)?;
                changed = true;
            }
        }
        let cutoff = self.now().max(fire_time).timestamp_millis();
        let infos = self.pending.activities().items().values();
        let mut resolved = false;
        for timer in activity_timers(infos.map(|info| &**info)) {
            if timer.time.timestamp_millis() > cutoff {
                break;
            }
            // An earlier timer may have ended the activity or its attempt.
            let Some(ai) = self.pending.activity(timer.event_id) else {
                continue;
            };
            if timer.attempt < ai.attempt {
                continue;
            }
            let started_event_id = ai.started_event_id;
            let last_heartbeat = ai.last_heartbeat_details.clone();
            let message = format!("activity {} timeout", timer.timeout_type.go_name());
            let mut failure = failure::timeout(message, timer.timeout_type);
            let retry_state = self.retry_activity(timer.event_id, Some(&failure))?;
            changed = true;
            let closed = retry_state != RetryState::InProgress;
            // A retry keeps the version of the worker that ran the attempt.
            if let Some(ai) = self.pending.activity(timer.event_id) {
                let version = ai.last_deployment_version.as_ref();
                let version = version.filter(|_| started_event_id != EMPTY_EVENT_ID);
                let version = version.map(|version| Version {
                    deployment_name: version.deployment_name.clone(),
                    build_id: version.build_id.clone(),
                });
                let activity_type = ai.activity_type.as_ref().map_or("", |t| t.name.as_str());
                timed_out.push(TimedOut {
                    info: Attempt::new(self, ai, activity_type, version),
                    timeout_type: timer.timeout_type,
                    attempt: ai.attempt,
                    closed,
                });
            }
            if !closed {
                continue;
            }
            if retry_state == RetryState::Timeout
                && timer.timeout_type != TimeoutType::ScheduleToStart
            {
                failure = failure::timeout(NO_TIME_FOR_RETRY, TimeoutType::ScheduleToClose);
            }
            if let Some(FailureInfo::TimeoutFailureInfo(info)) = &mut failure.failure_info {
                info.last_heartbeat_details = last_heartbeat;
            }
            self.add_activity_task_timed_out(
                timer.event_id,
                started_event_id,
                failure,
                retry_state,
            )?;
            resolved = true;
        }
        if resolved {
            self.schedule_workflow_task()?;
        }
        Ok((changed, timed_out))
    }

    pub fn add_timer_started(
        &mut self,
        workflow_task_completed_event_id: i64,
        command: StartTimerCommandAttributes,
    ) -> Result<HistoryEvent> {
        self.check_mutability(STARTED)?;
        if self.pending.timer(&command.timer_id).is_some() {
            return Err(duplicate_or_unknown(STARTED, &command.timer_id));
        }
        let attributes = TimerStartedEventAttributes {
            timer_id: command.timer_id,
            start_to_fire_timeout: command.start_to_fire_timeout,
            workflow_task_completed_event_id,
        };
        let (event, _) = self.history.record(attributes);
        self.apply_timer_started(&event)?;
        Ok(event)
    }

    /// The task of the timer is created when the transaction closes.
    pub fn apply_timer_started(&mut self, event: &HistoryEvent) -> Result<()> {
        let attributes = TimerStartedEventAttributes::of(event)?;
        let timeout = from_proto_duration(attributes.start_to_fire_timeout.as_ref());
        let expiry_time = time::add(time_value(event.event_time.as_ref()), timeout);
        self.pending.add_timer(TimerInfo {
            version: event.version,
            timer_id: attributes.timer_id.clone(),
            expiry_time: Some(to_proto_timestamp(expiry_time)),
            started_event_id: event.event_id,
            ..Default::default()
        });
        self.execution_info.user_timer_count += 1;
        Ok(())
    }

    pub fn add_timer_fired(&mut self, timer_id: &str) -> Result<HistoryEvent> {
        self.check_mutability(FIRED)?;
        let timer = self.pending.timer(timer_id);
        let timer = timer.ok_or_else(|| invalid_action(FIRED))?;
        let attributes = TimerFiredEventAttributes {
            timer_id: timer_id.to_owned(),
            started_event_id: timer.started_event_id,
        };
        let (event, _) = self.history.record(attributes);
        self.pending.delete_timer(timer_id);
        Ok(event)
    }

    /// A timer that has fired can still be canceled while the workflow does not know it: this
    /// removes the event from the buffer.
    pub fn add_timer_canceled(
        &mut self,
        workflow_task_completed_event_id: i64,
        timer_id: String,
        identity: String,
    ) -> Result<HistoryEvent> {
        self.check_mutability(CANCELED)?;
        let pending = self.pending.timer(&timer_id).map(|t| t.started_event_id);
        let started_event_id = match pending {
            Some(id) => id,
            None => {
                let fired = self.history.get_and_remove_timer_fire_event(&timer_id);
                let fired = fired.ok_or_else(|| duplicate_or_unknown(CANCELED, &timer_id))?;
                TimerFiredEventAttributes::of(&fired)?.started_event_id
            }
        };
        let attributes = TimerCanceledEventAttributes {
            timer_id: timer_id.clone(),
            started_event_id,
            workflow_task_completed_event_id,
            identity,
        };
        let (event, _) = self.history.record(attributes);
        if pending.is_some() {
            self.pending.delete_timer(&timer_id);
        }
        Ok(event)
    }

    /// The first timer, unless it has a task already or the run times out before.
    fn next_timer(&self, timers: &[Timer]) -> Option<Timer> {
        let first = *timers.first()?;
        let run_expiration = self.execution_info.workflow_run_expiration_time.as_ref();
        let run_expiration = time_value(run_expiration);
        let is_too_late = !time::is_zero(run_expiration) && first.time > run_expiration;
        (!is_too_late && !first.task_created).then_some(first)
    }

    /// Returns whether a task was created.
    pub fn create_next_user_timer(&mut self) -> Result<bool> {
        let Some(timer) = self.mark_next_user_timer()? else {
            return Ok(false);
        };
        let event_id = timer.event_id;
        self.add_task(self.new_task(timer.time, TaskKind::UserTimer { event_id }));
        Ok(true)
    }

    pub(super) fn mark_next_user_timer(&mut self) -> Result<Option<Timer>> {
        let infos = self.pending.timers().items().values();
        let timers = user_timers(infos.map(|info| &**info));
        let Some(timer) = self.next_timer(&timers) else {
            return Ok(None);
        };
        let event_id = timer.event_id;
        let info = self
            .pending
            .timer_by_event_id(event_id)
            .ok_or_else(|| Error::internal(format!("unable to load timer info {event_id}")))?;
        let timer_id = info.timer_id.clone();
        self.pending
            .set_timer_status(&timer_id, USER_TIMER_TASK_CREATED)?;
        Ok(Some(timer))
    }

    /// Returns whether a task was created.
    pub fn create_next_activity_timer(&mut self) -> Result<bool> {
        let infos = self.pending.activities().items().values();
        let timers = activity_timers(infos.map(|info| &**info));
        let Some(timer) = self.next_timer(&timers) else {
            return Ok(false);
        };
        let event_id = timer.event_id;
        let ai = self
            .pending
            .activity(event_id)
            .ok_or_else(|| Error::internal(format!("unable to load activity info {event_id}")))?;
        let stamp = ai.stamp;
        let status = ai.timer_task_status | timer_mask(timer.timeout_type);
        let heartbeat = (timer.timeout_type == TimeoutType::Heartbeat).then_some(timer.time);
        self.pending
            .set_activity_timer_status(event_id, status, heartbeat)?;
        let kind = TaskKind::ActivityTimeout {
            timeout_type: timer.timeout_type,
            event_id,
            attempt: timer.attempt,
            stamp,
        };
        self.add_task(self.new_task(timer.time, kind));
        Ok(true)
    }
}
