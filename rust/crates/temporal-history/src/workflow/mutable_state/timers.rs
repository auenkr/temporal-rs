//! Timers of the workflow, and the tasks for the next timer that fires.

use temporal_proto::temporal::api::command::v1::StartTimerCommandAttributes;
use temporal_proto::temporal::api::enums::v1::TimeoutType;
use temporal_proto::temporal::api::history::v1::{
    HistoryEvent, TimerCanceledEventAttributes, TimerFiredEventAttributes,
    TimerStartedEventAttributes,
};
use temporal_proto::temporal::server::api::persistence::v1::TimerInfo;

use super::{MutableState, caller_error, invalid_action};
use crate::error::{Error, Result};
use crate::history_builder::EventAttributes;
use crate::tasks::TaskKind;
use crate::time::{self, from_proto_duration, time_value, to_proto_timestamp};
use crate::workflow::timer_sequence::{
    Timer, USER_TIMER_TASK_CREATED, activity_timers, timer_mask, user_timers,
};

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
        let infos = self.pending.timers().items().values();
        let timers = user_timers(infos.map(|info| &**info));
        let Some(timer) = self.next_timer(&timers) else {
            return Ok(false);
        };
        let event_id = timer.event_id;
        let info = self
            .pending
            .timer_by_event_id(event_id)
            .ok_or_else(|| Error::internal(format!("unable to load timer info {event_id}")))?;
        let timer_id = info.timer_id.clone();
        self.pending
            .set_timer_status(&timer_id, USER_TIMER_TASK_CREATED)?;
        self.add_task(self.new_task(timer.time, TaskKind::UserTimer { event_id }));
        Ok(true)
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
