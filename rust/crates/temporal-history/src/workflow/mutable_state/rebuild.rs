//! Mutable state from the events of a run (`mutable_state_rebuilder.go`).

use temporal_common::enums::GoEnum;
use temporal_proto::temporal::api::common::v1::WorkflowExecution;
use temporal_proto::temporal::api::history::v1::{
    ActivityTaskCanceledEventAttributes, ActivityTaskCompletedEventAttributes,
    ActivityTaskFailedEventAttributes, ActivityTaskTimedOutEventAttributes,
    ChildWorkflowExecutionCanceledEventAttributes, ChildWorkflowExecutionCompletedEventAttributes,
    ChildWorkflowExecutionFailedEventAttributes, ChildWorkflowExecutionTerminatedEventAttributes,
    ChildWorkflowExecutionTimedOutEventAttributes,
    ExternalWorkflowExecutionCancelRequestedEventAttributes,
    ExternalWorkflowExecutionSignaledEventAttributes,
    RequestCancelExternalWorkflowExecutionFailedEventAttributes,
    SignalExternalWorkflowExecutionFailedEventAttributes,
    StartChildWorkflowExecutionFailedEventAttributes, TimerCanceledEventAttributes,
    TimerFiredEventAttributes, WorkflowExecutionContinuedAsNewEventAttributes,
    WorkflowExecutionStartedEventAttributes, WorkflowTaskScheduledEventAttributes,
    WorkflowTaskStartedEventAttributes, WorkflowTaskTimedOutEventAttributes,
    history_event::Attributes,
};
use temporal_proto::temporal::server::api::enums::v1::WorkflowTaskType;
use temporal_proto::temporal::server::api::persistence::v1::WorkflowMutableState;
use uuid::Uuid;

use super::*;
use crate::history_builder::EventAttributes;
use crate::time::from_proto_duration;

/// The run that follows a closed one and arrives together with its last events.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct NewRun {
    /// Empty if only the event that ended the previous run knows it.
    pub run_id: String,
    /// The first batch. Empty if there is no new run.
    pub history: Vec<Stored<HistoryEvent>>,
}

impl MutableState {
    /// `ApplyEvents`: applies batches of events that were written by this or another cluster and
    /// generates the tasks that follow from them. Returns the state of `new_run`.
    ///
    /// Namespaces are looked up as for commands, see [`Self::provide_namespace`].
    pub fn apply_events(
        &mut self,
        request_id: &str,
        history: Vec<Vec<Stored<HistoryEvent>>>,
        new_run: NewRun,
    ) -> Result<Option<Self>> {
        self.apply_events_with_closed_snapshot(request_id, history, new_run, None)
    }

    pub(crate) fn apply_events_with_closed_snapshot(
        &mut self,
        request_id: &str,
        mut history: Vec<Vec<Stored<HistoryEvent>>>,
        new_run: NewRun,
        closed: Option<&WorkflowMutableState>,
    ) -> Result<Option<Self>> {
        let mut new_run_id = String::new();
        let last = history.len().saturating_sub(1);
        for (index, batch) in history.iter_mut().enumerate() {
            if index == last {
                new_run_id.clone_from(&new_run.run_id);
            }
            self.apply_batch(request_id, batch, &mut new_run_id, closed)?;
        }
        if let Some(snapshot) = closed {
            let status = self.execution_state.status();
            if matches!(status, Status::Terminated | Status::TimedOut) {
                self.mark_next_user_timer()?;
            }
            let timers = self.pending.timers().items();
            if timers.len() != snapshot.timer_infos.len()
                || timers
                    .iter()
                    .any(|(id, row)| snapshot.timer_infos.get(id) != Some(&**row))
            {
                return Err(Error::invalid_argument("snapshot timer mismatch"));
            }
            let activities = self.pending.activities().items();
            if activities.len() != snapshot.activity_infos.len()
                || activities
                    .iter()
                    .any(|(id, row)| snapshot.activity_infos.get(id) != Some(&**row))
            {
                return Err(Error::invalid_argument("snapshot activity mismatch"));
            }
        }
        let new_state = if new_run.history.is_empty() {
            None
        } else {
            Some(self.apply_new_run(&new_run_id, new_run.history)?)
        };
        if closed.is_none() {
            self.create_next_activity_timer()?;
            self.create_next_user_timer()?;
        }
        self.history = HistoryBuilder::immutable(history)?;
        Ok(new_state)
    }

    fn apply_batch(
        &mut self,
        request_id: &str,
        batch: &mut [Stored<HistoryEvent>],
        new_run_id: &mut String,
        closed: Option<&WorkflowMutableState>,
    ) -> Result<()> {
        let [first, ..] = &*batch else {
            return Err(Error::internal("encounter history size being zero"));
        };
        let batch_id = first.event_id;
        let last = &batch[batch.len() - 1];

        self.clear_sticky_task_queue(StickyClearReason::StateRebuild);
        self.execution_info.last_first_event_id = batch_id;
        self.update_current_version(last.version, true)?;
        let histories = self.execution_info.version_histories.as_mut();
        let histories =
            histories.ok_or_else(|| Error::internal("version histories index is out of range."))?;
        let item = version_history::item(last.event_id, last.version);
        version_history::add_or_update_item(version_history::current_mut(histories)?, &item)?;
        self.execution_info.last_running_clock = last.task_id;

        let closed_signal = closed.map(|snapshot| &snapshot.signal_infos);
        for event in batch {
            if let Some(snapshot) = closed
                && event.event_type() == EventType::ActivityTaskScheduled
            {
                self.apply_activity_task_scheduled(batch_id, event)?;
                if let Some(row) = snapshot.activity_infos.get(&event.event_id) {
                    self.pending.change_activity(event.event_id, |activity| {
                        activity.timer_task_status = row.timer_task_status;
                        if row.started_event_id == 0 && row.attempt == 1 {
                            return;
                        }
                        activity.attempt = row.attempt;
                        activity.scheduled_time = row.scheduled_time;
                        activity.started_event_id = row.started_event_id;
                        activity.start_version = row.start_version;
                        activity.started_time = row.started_time;
                        activity.started_identity.clone_from(&row.started_identity);
                        activity.started_clock = row.started_clock;
                        activity.request_id.clone_from(&row.request_id);
                        activity.last_heartbeat_details = row.last_heartbeat_details.clone();
                        activity.last_heartbeat_update_time = row.last_heartbeat_update_time;
                        activity.retry_last_failure = row.retry_last_failure.clone();
                        activity.last_attempt_complete_time = row.last_attempt_complete_time;
                        activity.retry_last_worker_identity =
                            row.retry_last_worker_identity.clone();
                        activity.stamp = row.stamp;
                    })?;
                }
                continue;
            }
            if closed_signal.is_some()
                && let Some(id) = ended_signal(event)
            {
                match (event.event_type(), id, event.event_id) {
                    (EventType::ExternalWorkflowExecutionSignaled, 5, 6)
                    | (EventType::SignalExternalWorkflowExecutionFailed, 10, 11) => continue,
                    _ => return Err(Error::invalid_argument("unexpected signal result")),
                }
            }
            if let Some(signals) = closed_signal
                && event.event_type() == EventType::SignalExternalWorkflowExecutionInitiated
            {
                if matches!((event.event_id, batch_id), (5, 4) | (10, 9))
                    && !signals.contains_key(&event.event_id)
                    && signals.len() == 2
                {
                    self.execution_info.signal_external_count += 1;
                    self.cache_event(event);
                    continue;
                }
                let signal = signals
                    .get(&event.event_id)
                    .ok_or_else(|| Error::invalid_argument("missing pending signal"))?;
                if signal.initiated_event_id != event.event_id
                    || signal.initiated_event_batch_id != batch_id
                    || signal.version != event.version
                {
                    return Err(Error::invalid_argument(
                        "snapshot signal initiation mismatch",
                    ));
                }
                self.apply_signal_external_initiated(batch_id, event, signal.request_id.clone());
                continue;
            }
            if closed.is_some() {
                let invalid = || Error::invalid_argument("invalid snapshot timer link");
                let ended = match event.event_type() {
                    EventType::TimerFired => {
                        let fire = TimerFiredEventAttributes::of(event)?;
                        let next = self.mark_next_user_timer()?.ok_or_else(invalid)?;
                        if next.event_id != fire.started_event_id {
                            return Err(invalid());
                        }
                        Some((&fire.timer_id, fire.started_event_id))
                    }
                    EventType::TimerCanceled => {
                        let cancel = TimerCanceledEventAttributes::of(event)?;
                        Some((&cancel.timer_id, cancel.started_event_id))
                    }
                    _ => None,
                };
                if let Some((id, started)) = ended
                    && self.pending.timer(id).map(|row| row.started_event_id) != Some(started)
                {
                    return Err(invalid());
                }
            }
            self.apply_event(request_id, batch_id, event, new_run_id)?;
            if closed.is_some() && event.event_type() == EventType::WorkflowTaskScheduled {
                self.mark_next_user_timer()?;
            }
        }
        Ok(())
    }

    fn apply_event(
        &mut self,
        request_id: &str,
        batch_id: i64,
        event: &mut Stored<HistoryEvent>,
        new_run_id: &mut String,
    ) -> Result<()> {
        let event_type = EventType::try_from(event.event_type).map_err(|_| {
            Error::invalid_argument(format!("Unknown event type: {}", event.event_type))
        })?;
        match event_type {
            EventType::WorkflowExecutionStarted => return self.apply_start(request_id, event),
            EventType::WorkflowTaskScheduled => {
                let attributes = WorkflowTaskScheduledEventAttributes::of(event)?;
                let time = from_proto_timestamp(event.event_time.as_ref());
                let timeout = from_proto_duration(attributes.start_to_close_timeout.as_ref());
                let task = self.apply_workflow_task_scheduled(ScheduledWorkflowTask {
                    version: event.version,
                    scheduled_event_id: event.event_id,
                    task_queue: attributes.task_queue.clone(),
                    start_to_close_timeout: timeout,
                    attempt: attributes.attempt,
                    scheduled_time: time,
                    original_scheduled_time: time,
                    // Speculative workflow tasks are not replicated.
                    kind: WorkflowTaskType::Normal,
                })?;
                self.generate_schedule_workflow_task_tasks(task.scheduled_event_id)?;
            }
            EventType::WorkflowTaskStarted => {
                let attributes = WorkflowTaskStartedEventAttributes::of(event)?;
                let started = StartedWorkflowTask {
                    version: event.version,
                    scheduled_event_id: attributes.scheduled_event_id,
                    started_event_id: event.event_id,
                    request_id: attributes.request_id.clone(),
                    started_time: time_value(event.event_time.as_ref()),
                    suggest_continue_as_new: attributes.suggest_continue_as_new,
                    suggest_continue_as_new_reasons: attributes
                        .suggest_continue_as_new_reasons
                        .clone(),
                    history_size_bytes: attributes.history_size_bytes,
                    version_stamp: attributes.worker_version.clone(),
                    redirect_counter: attributes.build_id_redirect_counter,
                };
                let task = self.apply_workflow_task_started(None, started)?;
                self.apply_session_info(attributes.session_info.as_ref());
                self.generate_start_workflow_task_tasks(task.scheduled_event_id)?;
            }
            EventType::WorkflowTaskCompleted => self.apply_workflow_task_completed(event)?,
            EventType::WorkflowTaskTimedOut => {
                let attributes = WorkflowTaskTimedOutEventAttributes::of(event)?;
                self.apply_workflow_task_timed_out(attributes.timeout_type())?;
                self.schedule_transient_workflow_task()?;
            }
            EventType::WorkflowTaskFailed => {
                self.apply_workflow_task_failed()?;
                self.schedule_transient_workflow_task()?;
            }

            EventType::ActivityTaskScheduled => {
                self.apply_activity_task_scheduled(batch_id, event)?;
                self.generate_activity_tasks(event.event_id)?;
            }
            EventType::ActivityTaskStarted => self.apply_activity_task_started(event)?,
            EventType::ActivityTaskCancelRequested => {
                self.apply_activity_task_cancel_requested(event)?;
            }

            EventType::TimerStarted => self.apply_timer_started(event)?,

            EventType::StartChildWorkflowExecutionInitiated => {
                self.apply_start_child_workflow_initiated(batch_id, event)?;
                self.generate_child_workflow_tasks(event.event_id)?;
            }
            EventType::ChildWorkflowExecutionStarted => {
                // The clock of the shard is local to a cluster.
                self.apply_child_workflow_started(event, None)?;
            }

            EventType::RequestCancelExternalWorkflowExecutionInitiated => {
                self.apply_request_cancel_external_initiated(batch_id, event, new_request_id());
                self.generate_request_cancel_external_tasks(event)?;
            }
            EventType::SignalExternalWorkflowExecutionInitiated => {
                self.apply_signal_external_initiated(batch_id, event, new_request_id());
                self.generate_signal_external_tasks(event)?;
            }

            EventType::MarkerRecorded => {}
            EventType::WorkflowExecutionSignaled => self.apply_workflow_execution_signaled(),
            EventType::WorkflowExecutionCancelRequested => {
                self.apply_workflow_execution_cancel_requested();
            }
            EventType::UpsertWorkflowSearchAttributes => {
                self.apply_upsert_search_attributes(event)?;
                self.generate_upsert_visibility_task();
            }
            EventType::WorkflowPropertiesModified => {
                self.apply_workflow_properties_modified(event)?;
                self.generate_upsert_visibility_task();
            }

            EventType::WorkflowExecutionCompleted
            | EventType::WorkflowExecutionFailed
            | EventType::WorkflowExecutionTimedOut
            | EventType::WorkflowExecutionCanceled
            | EventType::WorkflowExecutionTerminated => self.apply_close(batch_id, event)?,
            EventType::WorkflowExecutionContinuedAsNew => {
                let attributes = WorkflowExecutionContinuedAsNewEventAttributes::of(event)?;
                let continued = &attributes.new_execution_run_id;
                if new_run_id.is_empty() {
                    new_run_id.clone_from(continued);
                } else if *new_run_id != *continued {
                    return Err(Error::internal(format!(
                        "ApplyEvents encounted newRunID mismatch for continuedAsNew event, \
                         task newRunID: {new_run_id}, event newRunID: {continued}"
                    )));
                }
                self.apply_close(batch_id, event)?;
            }

            EventType::WorkflowExecutionUpdateAdmitted => {
                self.apply_workflow_execution_update_admitted(batch_id, event)?;
            }
            EventType::WorkflowExecutionUpdateAccepted => {
                self.apply_workflow_execution_update_accepted(event)?;
            }
            EventType::WorkflowExecutionUpdateCompleted => {
                self.apply_workflow_execution_update_completed(batch_id, event)?;
            }
            EventType::WorkflowExecutionOptionsUpdated => {
                self.apply_workflow_execution_options_updated(event)?;
            }
            EventType::WorkflowExecutionPaused => self.apply_workflow_execution_paused(event)?,
            EventType::WorkflowExecutionUnpaused => self.apply_workflow_execution_unpaused()?,

            EventType::ActivityPropertiesModifiedExternally
            | EventType::WorkflowPropertiesModifiedExternally => {
                return Err(ServiceError::unimplemented(
                    "Workflow/activity property modification not implemented",
                )
                .into());
            }
            EventType::WorkflowExecutionTimeSkippingTransitioned => {
                self.replay_time_transition(event)?;
            }
            EventType::NexusOperationScheduled
            | EventType::NexusOperationStarted
            | EventType::NexusOperationCompleted
            | EventType::NexusOperationFailed
            | EventType::NexusOperationCanceled
            | EventType::NexusOperationTimedOut
            | EventType::NexusOperationCancelRequested
            | EventType::NexusOperationCancelRequestCompleted
            | EventType::NexusOperationCancelRequestFailed => {
                self.apply_nexus_event(batch_id, event)?;
            }
            _ => {
                if !self.apply_end_of_pending_item(event) {
                    return Err(Error::invalid_argument(format!(
                        "Unknown event type: {}",
                        event_type.go_name()
                    )));
                }
            }
        }
        Ok(())
    }

    fn apply_start(&mut self, request_id: &str, event: &mut Stored<HistoryEvent>) -> Result<()> {
        if let Some(Attributes::WorkflowExecutionStartedEventAttributes(a)) = &event.attributes
            && (a.time_skipping_config.is_some() || a.time_skipping_state_propagation.is_some())
        {
            if !self.administrative_rebuild {
                return Err(Error::NotPorted("replay of timed workflow"));
            }
            if a.time_skipping_state_propagation.is_some()
                && a.parent_workflow_execution.is_none()
                && (a.first_execution_run_id.is_empty()
                    || a.first_execution_run_id == self.execution_state.run_id
                    || a.continued_execution_run_id == self.execution_state.run_id)
            {
                return Err(Error::invalid_argument("invalid inherited clock ancestry"));
            }
        }
        if let Some(Attributes::WorkflowExecutionStartedEventAttributes(attributes)) =
            &mut event.attributes
            && !attributes.parent_workflow_namespace.is_empty()
        {
            // Old events only have the name.
            attributes.parent_workflow_namespace_id = self.target_namespace_id(
                &attributes.parent_workflow_namespace,
                &attributes.parent_workflow_namespace_id,
            )?;
        }
        let execution = WorkflowExecution {
            workflow_id: self.execution_info.workflow_id.clone(),
            run_id: self.execution_state.run_id.clone(),
        };
        // The clock of the parent's shard is local to a cluster.
        self.apply_workflow_execution_started(None, &execution, request_id, event)?;
        self.generate_record_workflow_started_tasks(event.version);
        let status = self.generate_workflow_start_tasks(event.version);
        self.execution_info.workflow_execution_timer_task_status = status;
        if first_workflow_task_backoff(event)? > Duration::ZERO {
            self.generate_delayed_workflow_tasks(event)?;
        }
        self.create_history_branch()
    }

    fn apply_close(&mut self, batch_id: i64, event: &HistoryEvent) -> Result<()> {
        self.apply_workflow_execution_closed(batch_id, event)?;
        let close_time = from_proto_timestamp(event.event_time.as_ref());
        self.generate_workflow_close_tasks(close_time, false, false)
    }

    fn schedule_transient_workflow_task(&mut self) -> Result<()> {
        match self.apply_transient_workflow_task_scheduled() {
            Some(task) => self.generate_schedule_workflow_task_tasks(task.scheduled_event_id),
            None => Ok(()),
        }
    }

    /// Applies an event that ends an activity, timer, child or external request. Returns whether
    /// it is one.
    fn apply_end_of_pending_item(&mut self, event: &HistoryEvent) -> bool {
        let pending = &mut self.pending;
        if let Some(id) = ended_activity(event) {
            pending.delete_activity(id);
        } else if let Some(id) = ended_child(event) {
            pending.delete_child(id);
        } else if let Some(id) = ended_timer(event) {
            pending.delete_timer(id);
        } else if let Some(id) = ended_request_cancel(event) {
            pending.delete_request_cancel(id);
        } else if let Some(id) = ended_signal(event) {
            pending.delete_signal(id);
        } else {
            return false;
        }
        true
    }

    fn apply_new_run(&self, run_id: &str, history: Vec<Stored<HistoryEvent>>) -> Result<Self> {
        if self.execution_state.status() == Status::Running {
            return Err(Error::internal(
                "Cannot apply events for new run when current run is still running",
            ));
        }
        let first = history.first();
        let first = first.ok_or_else(|| Error::internal("encounter history size being zero"))?;
        let start_time = time_value(first.event_time.as_ref());
        let start = WorkflowExecutionStartedEventAttributes::get(first);
        let is_same_chain = start.is_some_and(|start| {
            start.first_execution_run_id == self.execution_info.first_execution_run_id
        });
        let mut next = if is_same_chain {
            self.next_run_in_chain(run_id, start_time)
        } else {
            Self::new(
                self.shard.clone(),
                self.settings.clone(),
                self.namespace.clone(),
                &self.execution_info.workflow_id,
                run_id,
                start_time,
            )
        };
        next.namespaces = self.namespaces.clone();
        next.apply_events(&new_request_id(), vec![history], NewRun::default())?;
        Ok(next)
    }
}

pub(super) fn first_workflow_task_backoff(start_event: &HistoryEvent) -> Result<Duration> {
    let attributes = WorkflowExecutionStartedEventAttributes::of(start_event)?;
    Ok(from_proto_duration(
        attributes.first_workflow_task_backoff.as_ref(),
    ))
}

fn new_request_id() -> String {
    Uuid::new_v4().to_string()
}

/// The field of whichever attributes the event has, if any.
macro_rules! field_of {
    ($event:expr, $field:ident: $($attributes:ident)*) => {
        None$(.or_else(|| $attributes::get($event).map(|a| &a.$field)))*
    };
}

fn ended_activity(event: &HistoryEvent) -> Option<i64> {
    let id: Option<&i64> = field_of!(event, scheduled_event_id:
        ActivityTaskCompletedEventAttributes ActivityTaskFailedEventAttributes
        ActivityTaskTimedOutEventAttributes ActivityTaskCanceledEventAttributes);
    id.copied()
}

fn ended_child(event: &HistoryEvent) -> Option<i64> {
    let id: Option<&i64> = field_of!(event, initiated_event_id:
        StartChildWorkflowExecutionFailedEventAttributes
        ChildWorkflowExecutionCompletedEventAttributes ChildWorkflowExecutionFailedEventAttributes
        ChildWorkflowExecutionCanceledEventAttributes ChildWorkflowExecutionTimedOutEventAttributes
        ChildWorkflowExecutionTerminatedEventAttributes);
    id.copied()
}

fn ended_timer(event: &HistoryEvent) -> Option<&str> {
    let id: Option<&String> =
        field_of!(event, timer_id: TimerFiredEventAttributes TimerCanceledEventAttributes);
    id.map(String::as_str)
}

fn ended_request_cancel(event: &HistoryEvent) -> Option<i64> {
    let id: Option<&i64> = field_of!(event, initiated_event_id:
        RequestCancelExternalWorkflowExecutionFailedEventAttributes
        ExternalWorkflowExecutionCancelRequestedEventAttributes);
    id.copied()
}

fn ended_signal(event: &HistoryEvent) -> Option<i64> {
    let id: Option<&i64> = field_of!(event, initiated_event_id:
        SignalExternalWorkflowExecutionFailedEventAttributes
        ExternalWorkflowExecutionSignaledEventAttributes);
    id.copied()
}

impl MutableState {
    /// Preserve the old branch and the database compare-and-swap condition
    /// while selecting the newly forked prefix for the incoming events.
    pub(crate) fn adopt_replication_fork(&mut self, old: &Self) -> Result<()> {
        let prefix = self.current_version_history()?.clone();
        let mut histories = old
            .execution_info
            .version_histories
            .clone()
            .ok_or_else(|| Error::internal("missing original histories"))?;
        let index = version_history::add(&mut histories, prefix)?;
        version_history::set_current_index(&mut histories, index)?;
        self.execution_info.version_histories = Some(histories);
        self.execution_info.execution_stats = old.execution_info.execution_stats;
        self.execution_info
            .previous_transition_history
            .clone_from(&old.execution_info.previous_transition_history);
        self.execution_info.last_transition_history_break_point =
            old.execution_info.last_transition_history_break_point;
        self.execution_info.mutable_state_rebuild_time =
            old.execution_info.mutable_state_rebuild_time;
        let (next, record) = old.update_condition();
        self.set_update_condition(next, record);
        Ok(())
    }
}
