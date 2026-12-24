//! Applies the events of a history to a run (`ProcessEvent` in the Go SDK).

use std::fmt::Debug;

use chrono::{DateTime, SecondsFormat, Utc};
use temporal_common::timestamp::from_proto_timestamp;
use temporal_proto::temporal::api::{
    common::v1::{Payloads, WorkflowExecution, WorkflowType},
    enums::v1::{
        CancelExternalWorkflowExecutionFailedCause, RetryState,
        SignalExternalWorkflowExecutionFailedCause, StartChildWorkflowExecutionFailedCause,
        TimeoutType, WorkflowTaskFailedCause,
    },
    failure::v1::Failure,
    history::v1::{HistoryEvent, MarkerRecordedEventAttributes, history_event::Attributes},
    protocol::v1::Message,
};

use crate::{
    Context, Duration, Error, FailedActivity, FailedChild,
    command::{IllegalState, Reached},
    context::{already_started_cause, child_failure, plain},
    env::{CancelTarget, Env, Outcome, Slot, lock, metadata},
    execution::Execution,
    flags, local,
    markers::{self, LocalActivityData, Marker},
    task::TaskError,
    update, value,
};

/// Why an event or a message could not be applied.
pub(crate) enum Refused {
    /// As a panic in Go, this ends the run.
    Illegal(IllegalState),
    Task(TaskError),
}

impl From<IllegalState> for Refused {
    fn from(error: IllegalState) -> Self {
        Self::Illegal(error)
    }
}

fn error(message: impl Into<String>) -> Refused {
    Refused::Task(TaskError::History(message.into()))
}

impl Execution {
    /// `last` lets the workflow run after an event that is not the start of a workflow task.
    pub fn process(
        &mut self,
        event: &HistoryEvent,
        replaying: bool,
        last: bool,
    ) -> Result<(), TaskError> {
        lock(&self.env).replaying = replaying;
        let is_start = matches!(
            event.attributes,
            Some(Attributes::WorkflowTaskStartedEventAttributes(_))
        );
        let applied = match &event.attributes {
            Some(Attributes::WorkflowExecutionStartedEventAttributes(started)) => {
                self.start(started.input.clone())?;
                lock(&self.env).try_use(flags::PROTOCOL_MESSAGE_COMMAND);
                Ok(())
            }
            Some(Attributes::MarkerRecordedEventAttributes(marker)) => {
                self.apply_marker(event.event_id, marker)
            }
            _ => apply(&mut lock(&self.env), event),
        };
        let is_applied = applied.is_ok();
        self.check(applied)?;
        if is_applied && (is_start || last) {
            self.run();
        }
        Ok(())
    }

    /// Takes a message of the server. The workflow sees it when it runs next.
    pub fn receive(&mut self, message: &Message) -> Result<(), TaskError> {
        let received = update::receive(&Context::new(self.env.clone()), message);
        self.check(received)
    }

    fn check(&mut self, applied: Result<(), Refused>) -> Result<(), TaskError> {
        match applied {
            Ok(()) => Ok(()),
            Err(Refused::Illegal(error)) => {
                self.break_off(error);
                Ok(())
            }
            Err(Refused::Task(error)) => Err(error),
        }
    }

    fn apply_marker(
        &mut self,
        event_id: i64,
        attributes: &MarkerRecordedEventAttributes,
    ) -> Result<(), Refused> {
        let marker = markers::read(event_id, attributes).map_err(error)?;
        let mut env = lock(&self.env);
        match marker {
            Marker::SideEffect { id, data } => {
                env.side_effects.insert(id, data);
            }
            Marker::Version {
                change_id,
                version,
                upserted,
            } => {
                env.versions.insert(change_id.clone(), version);
                env.commands
                    .version_marker(event_id, &change_id, upserted)?;
            }
            Marker::MutableSideEffect {
                position,
                id,
                data,
                call,
            } => {
                // Older workers did not write the number of the call.
                let calls = env.mutable_side_effect_calls.get(&id).copied();
                let call = call.unwrap_or(calls.unwrap_or_default());
                env.mutable_side_effects
                    .entry(id)
                    .or_default()
                    .insert(call, data);
                env.mutable_side_effects_recorded.insert(position);
            }
            Marker::LocalActivity { data, result } => {
                if apply_local_activity(&mut env, attributes, &data, result)? {
                    drop(env);
                    self.run();
                }
            }
        }
        Ok(())
    }

    /// Records what a local activity ended with, and lets the workflow go on. `backoff` is how long the
    /// workflow has to wait before it tries again.
    pub fn finish_local_activity(
        &mut self,
        id: &str,
        result: Result<Option<Payloads>, Error>,
        backoff: Duration,
    ) -> Result<(), TaskError> {
        let marker = {
            let env = lock(&self.env);
            let Some(task) = env.local.iter().find(|task| task.id == id) else {
                return Ok(());
            };
            let time = local::elapsed_time(env.replay_time, env.replay_time_set);
            let data = LocalActivityData {
                activity_id: id.to_owned(),
                activity_type: task.activity_type.clone(),
                replay_time: format_time(time),
                attempt: task.attempt,
                backoff: if result.is_err() { backoff.0 } else { 0 },
            };
            match result {
                Ok(result) => markers::local_activity(&data, result, None),
                Err(error) => markers::local_activity(&data, None, Some(Failure::from(error))),
            }
        };
        let event = HistoryEvent {
            attributes: Some(Attributes::MarkerRecordedEventAttributes(marker)),
            ..Default::default()
        };
        self.process(&event, false, false)
    }
}

/// As Go's `time.RFC3339Nano`.
fn format_time(time: DateTime<Utc>) -> String {
    let text = time.to_rfc3339_opts(SecondsFormat::Nanos, true);
    let text = text
        .trim_end_matches('Z')
        .trim_end_matches('0')
        .trim_end_matches('.');
    format!("{text}Z")
}

/// False if the workflow does not wait for this activity.
fn apply_local_activity(
    env: &mut Env,
    attributes: &MarkerRecordedEventAttributes,
    data: &LocalActivityData,
    result: Option<Payloads>,
) -> Result<bool, Refused> {
    let Some(position) = env
        .local
        .iter()
        .position(|task| task.id == data.activity_id)
    else {
        return Ok(false);
    };
    let replay_time = DateTime::parse_from_rfc3339(&data.replay_time)
        .map_err(|e| error(format!("invalid replay time {:?}: {e}", data.replay_time)))?;
    let task = &env.local[position];
    if !data.activity_type.is_empty() && data.activity_type != task.activity_type {
        return Err(IllegalState(format!(
            "[TMPRL1100] code executed local activity {}, but history event found {}, markerData: \
             {data:?}",
            task.activity_type, data.activity_type
        ))
        .into());
    }
    let command = temporal_proto::temporal::api::command::v1::RecordMarkerCommandAttributes {
        marker_name: markers::LOCAL_ACTIVITY.to_owned(),
        details: attributes.details.clone(),
        failure: attributes.failure.clone(),
        ..Default::default()
    };
    let summary = metadata(&task.options.summary, "");
    let event_groups = task.event_groups.clone();
    // Skips the markers of versions, which would otherwise be counted wrongly.
    env.commands.next_id()?;
    let id = format!("{}_{}", markers::LOCAL_ACTIVITY, data.activity_id);
    env.commands.event_groups = event_groups;
    env.commands.record_marker(id, command, summary)?;
    env.commands.event_groups.clear();
    let task = env.local.remove(position);
    env.local_attempts_completed += task.metered_attempts();
    let outcome = match &attributes.failure {
        Some(failure) => {
            let error = Error::from(failure.clone());
            if data.backoff > 0 && !error.is_canceled() {
                env.local_retries
                    .insert(task.future, (Duration(data.backoff), data.attempt));
            }
            Err(error)
        }
        None => Ok(result),
    };
    env.resolve(task.future, outcome)?;
    env.set_replay_time(replay_time.with_timezone(&Utc));
    Ok(true)
}

fn close_activity(
    env: &mut Env,
    reached: Reached<Slot>,
    activity: FailedActivity,
    outcome: Result<Option<Payloads>, Option<Error>>,
) -> Result<(), IllegalState> {
    let Some(Slot::Activity {
        future,
        activity_type,
        ..
    }) = reached.data
    else {
        return Ok(());
    };
    let activity = FailedActivity {
        activity_type,
        ..activity
    };
    env.resolve(
        future,
        outcome.map_err(|cause| Error::activity(activity, cause)),
    )
}

fn close_child(
    env: &mut Env,
    reached: Reached<Slot>,
    outcome: Outcome,
) -> Result<(), IllegalState> {
    match reached.data {
        Some(Slot::Child { result, .. }) => env.resolve(result, outcome),
        _ => Ok(()),
    }
}

fn close_external(
    env: &mut Env,
    reached: Option<Reached<Slot>>,
    outcome: Outcome,
) -> Result<(), IllegalState> {
    match reached.and_then(|reached| reached.data) {
        Some(Slot::External { future }) => env.resolve(future, outcome),
        _ => Ok(()),
    }
}

fn namespace_not_found() -> Error {
    Error::application("namespace not found", "NamespaceNotFoundError", false)
}

fn unknown_workflow() -> Error {
    let text = "unknown external workflow execution";
    Error::application(text, "UnknownExternalWorkflowExecutionError", false)
}

fn unknown_cause(action: &str, cause: impl Debug) -> Error {
    plain(format!("unable to {action} for unknown cause: {cause:?}"))
}

fn workflow_id(execution: &Option<WorkflowExecution>) -> &str {
    execution
        .as_ref()
        .map_or("", |execution| &execution.workflow_id)
}

/// The fields that the last events of all child workflows have.
macro_rules! failed_child {
    ($attributes:expr, $retry_state:expr) => {
        FailedChild {
            namespace: $attributes.namespace.clone(),
            execution: $attributes.workflow_execution.clone().unwrap_or_default(),
            workflow_type: type_name(&$attributes.workflow_type),
            initiated_event_id: $attributes.initiated_event_id,
            started_event_id: $attributes.started_event_id,
            retry_state: $retry_state,
        }
    };
}

fn type_name(workflow_type: &Option<WorkflowType>) -> String {
    workflow_type
        .as_ref()
        .map_or_else(String::new, |t| t.name.clone())
}

#[allow(deprecated)]
fn apply(env: &mut Env, event: &HistoryEvent) -> Result<(), Refused> {
    use Attributes::*;
    let Some(attributes) = &event.attributes else {
        return unknown(event);
    };
    let id = event.event_id;
    match attributes {
        WorkflowTaskStartedEventAttributes(a) => {
            env.set_replay_time(from_proto_timestamp(event.event_time.as_ref()));
            env.info.history_length = id;
            env.info.continue_as_new_suggested = a.suggest_continue_as_new;
            env.info.target_version_changed = a.target_worker_deployment_version_changed;
            env.info.history_size = a.history_size_bytes;
            env.commands.workflow_task_started(id);
        }
        WorkflowTaskFailedEventAttributes(a) => {
            if a.cause() == WorkflowTaskFailedCause::ResetWorkflow {
                env.info.current_run_id.clone_from(&a.new_run_id);
            }
        }

        ActivityTaskScheduledEventAttributes(a) => {
            env.commands.activity_scheduled(&a.activity_id, id)?;
        }
        ActivityTaskCancelRequestedEventAttributes(a) => {
            env.commands
                .activity_cancel_requested(a.scheduled_event_id)?;
        }
        ActivityTaskCompletedEventAttributes(a) => {
            let reached = env.commands.activity_closed(a.scheduled_event_id)?;
            close_activity(
                env,
                reached,
                FailedActivity::default(),
                Ok(a.result.clone()),
            )?;
        }
        ActivityTaskFailedEventAttributes(a) => {
            let activity = FailedActivity {
                scheduled_event_id: a.scheduled_event_id,
                started_event_id: a.started_event_id,
                identity: a.identity.clone(),
                activity_id: env.commands.activity_id(a.scheduled_event_id)?,
                retry_state: a.retry_state,
                ..Default::default()
            };
            let reached = env.commands.activity_closed(a.scheduled_event_id)?;
            close_activity(
                env,
                reached,
                activity,
                Err(a.failure.clone().map(Error::from)),
            )?;
        }
        ActivityTaskTimedOutEventAttributes(a) => {
            let activity = FailedActivity {
                scheduled_event_id: a.scheduled_event_id,
                started_event_id: a.started_event_id,
                activity_id: env.commands.activity_id(a.scheduled_event_id)?,
                retry_state: a.retry_state,
                ..Default::default()
            };
            let reached = env.commands.activity_closed(a.scheduled_event_id)?;
            close_activity(
                env,
                reached,
                activity,
                Err(a.failure.clone().map(Error::from)),
            )?;
        }
        ActivityTaskCanceledEventAttributes(a) => {
            let activity = FailedActivity {
                scheduled_event_id: a.scheduled_event_id,
                started_event_id: a.started_event_id,
                identity: a.identity.clone(),
                activity_id: env.commands.activity_id(a.scheduled_event_id)?,
                retry_state: RetryState::NonRetryableFailure as i32,
                ..Default::default()
            };
            let reached = env.commands.activity_canceled(a.scheduled_event_id)?;
            let waits = matches!(
                reached.data,
                Some(Slot::Activity {
                    wait_for_cancel: true,
                    ..
                })
            );
            if reached.done || !waits {
                let cause = Error::canceled(a.details.clone());
                close_activity(env, reached, activity, Err(Some(cause)))?;
            }
        }

        TimerStartedEventAttributes(a) => env.commands.timer_started(&a.timer_id)?,
        TimerCanceledEventAttributes(a) => env.commands.timer_canceled(&a.timer_id)?,
        TimerFiredEventAttributes(a) => {
            let reached = env.commands.timer_fired(&a.timer_id)?;
            if let Some(Slot::Timer { future }) = reached.data {
                env.resolve(future, Ok(None))?;
            }
        }

        WorkflowExecutionCancelRequestedEventAttributes(_) => env.cancel(0, false)?,
        WorkflowExecutionSignaledEventAttributes(a) => {
            let channel = env.signal_channel(&a.signal_name);
            if !env.send(channel, a.input.clone())? {
                let text = format!("Exceeded channel buffer size for signal: {}", a.signal_name);
                return Err(IllegalState(text).into());
            }
        }

        RequestCancelExternalWorkflowExecutionInitiatedEventAttributes(a) => {
            let target = workflow_id(&a.workflow_execution);
            env.commands
                .external_cancel_initiated(id, target, &a.control)?;
        }
        ExternalWorkflowExecutionCancelRequestedEventAttributes(a) => {
            let target = workflow_id(&a.workflow_execution);
            let reached = env
                .commands
                .external_cancel_requested(a.initiated_event_id, target)?;
            close_external(env, reached, Ok(None))?;
        }
        RequestCancelExternalWorkflowExecutionFailedEventAttributes(a) => {
            use CancelExternalWorkflowExecutionFailedCause as Cause;
            let target = workflow_id(&a.workflow_execution);
            let reached = env
                .commands
                .external_cancel_failed(a.initiated_event_id, target)?;
            let error = match a.cause() {
                Cause::ExternalWorkflowExecutionNotFound => unknown_workflow(),
                Cause::NamespaceNotFound => namespace_not_found(),
                cause => unknown_cause("cancel external workflow", cause),
            };
            close_external(env, reached, Err(error))?;
        }
        SignalExternalWorkflowExecutionInitiatedEventAttributes(a) => {
            env.commands.external_signal_initiated(id, &a.control)?;
        }
        ExternalWorkflowExecutionSignaledEventAttributes(a) => {
            let reached = env.commands.external_signal_closed(a.initiated_event_id)?;
            close_external(env, Some(reached), Ok(None))?;
        }
        SignalExternalWorkflowExecutionFailedEventAttributes(a) => {
            use SignalExternalWorkflowExecutionFailedCause as Cause;
            let reached = env.commands.external_signal_closed(a.initiated_event_id)?;
            let error = match a.cause() {
                Cause::ExternalWorkflowExecutionNotFound => unknown_workflow(),
                Cause::NamespaceNotFound => namespace_not_found(),
                cause => unknown_cause("signal external workflow", cause),
            };
            close_external(env, Some(reached), Err(error))?;
        }

        StartChildWorkflowExecutionInitiatedEventAttributes(a) => {
            env.commands.child_initiated(&a.workflow_id)?;
        }
        StartChildWorkflowExecutionFailedEventAttributes(a) => {
            use StartChildWorkflowExecutionFailedCause as Cause;
            let reached = env.commands.child_start_failed(&a.workflow_id)?;
            let cause = match a.cause() {
                Cause::WorkflowAlreadyExists => already_started_cause(),
                Cause::NamespaceNotFound => namespace_not_found(),
                Cause::InvalidVersioningOverride => {
                    let text = "invalid versioning override";
                    Error::application(text, "InvalidVersioningOverrideError", false)
                }
                cause => unknown_cause("start child workflow", cause),
            };
            let child = FailedChild {
                namespace: a.namespace.clone(),
                execution: WorkflowExecution {
                    workflow_id: a.workflow_id.clone(),
                    ..Default::default()
                },
                workflow_type: type_name(&a.workflow_type),
                initiated_event_id: a.initiated_event_id,
                started_event_id: 0,
                retry_state: RetryState::NonRetryableFailure,
            };
            if let Some(Slot::Child {
                started, result, ..
            }) = reached.data
                && !env.is_ready(result)
            {
                let outcome = child_failure(child, Some(cause));
                env.resolve(result, outcome.clone())?;
                env.resolve(started, outcome)?;
            }
        }
        ChildWorkflowExecutionStartedEventAttributes(a) => {
            let child = a.workflow_execution.clone().unwrap_or_default();
            let reached = env.commands.child_started(&child.workflow_id)?;
            if let Some(Slot::Child {
                started,
                result,
                scope,
            }) = reached.data
                && !env.is_ready(result)
            {
                let workflow_id = child.workflow_id.clone();
                env.cancel_with(
                    scope,
                    CancelTarget::Child {
                        workflow_id,
                        result,
                    },
                    result,
                )?;
                env.resolve(started, Ok(Some(value::single(value::message(&child)))))?;
            }
        }
        ChildWorkflowExecutionCompletedEventAttributes(a) => {
            let reached = env
                .commands
                .child_closed(workflow_id(&a.workflow_execution))?;
            close_child(env, reached, Ok(a.result.clone()))?;
        }
        ChildWorkflowExecutionFailedEventAttributes(a) => {
            let reached = env
                .commands
                .child_closed(workflow_id(&a.workflow_execution))?;
            let cause = a.failure.clone().map(Error::from);
            let child = failed_child!(a, a.retry_state());
            close_child(env, reached, child_failure(child, cause))?;
        }
        ChildWorkflowExecutionTimedOutEventAttributes(a) => {
            let reached = env
                .commands
                .child_closed(workflow_id(&a.workflow_execution))?;
            let cause = Error::timeout("Child workflow timeout", TimeoutType::StartToClose);
            let child = failed_child!(a, a.retry_state());
            close_child(env, reached, child_failure(child, Some(cause)))?;
        }
        ChildWorkflowExecutionCanceledEventAttributes(a) => {
            let reached = env
                .commands
                .child_canceled(workflow_id(&a.workflow_execution))?;
            let cause = Error::canceled(a.details.clone());
            let child = failed_child!(a, RetryState::NonRetryableFailure);
            close_child(env, reached, child_failure(child, Some(cause)))?;
        }
        ChildWorkflowExecutionTerminatedEventAttributes(a) => {
            let reached = env
                .commands
                .child_closed(workflow_id(&a.workflow_execution))?;
            let child = failed_child!(a, RetryState::NonRetryableFailure);
            close_child(
                env,
                reached,
                child_failure(child, Some(Error::terminated())),
            )?;
        }

        UpsertWorkflowSearchAttributesEventAttributes(a) => {
            env.merge_search_attributes(a.search_attributes.as_ref());
        }
        WorkflowPropertiesModifiedEventAttributes(a) => env.merge_memo(a.upserted_memo.as_ref()),

        // Those that the caller handles, and those that need nothing.
        WorkflowExecutionStartedEventAttributes(_)
        | MarkerRecordedEventAttributes(_)
        | WorkflowExecutionCompletedEventAttributes(_)
        | WorkflowExecutionFailedEventAttributes(_)
        | WorkflowExecutionTimedOutEventAttributes(_)
        | WorkflowExecutionCanceledEventAttributes(_)
        | WorkflowExecutionTerminatedEventAttributes(_)
        | WorkflowExecutionContinuedAsNewEventAttributes(_)
        | WorkflowTaskScheduledEventAttributes(_)
        | WorkflowTaskTimedOutEventAttributes(_)
        | WorkflowTaskCompletedEventAttributes(_)
        | ActivityTaskStartedEventAttributes(_)
        | WorkflowExecutionUpdateAdmittedEventAttributes(_)
        | WorkflowExecutionUpdateAcceptedEventAttributes(_)
        | WorkflowExecutionUpdateRejectedEventAttributes(_)
        | WorkflowExecutionUpdateCompletedEventAttributes(_) => {}
        _ => return unknown(event),
    }
    Ok(())
}

fn unknown(event: &HistoryEvent) -> Result<(), Refused> {
    if event.worker_may_ignore {
        return Ok(());
    }
    tracing::error!(id = event.event_id, kind = ?event.event_type(), "unknown event type");
    Err(error("unknown history event"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn times_are_written_as_in_go() {
        for (nanos, expected) in [
            (0, "2026-12-24T08:00:00Z"),
            (120_000_000, "2026-12-24T08:00:00.12Z"),
            (1, "2026-12-24T08:00:00.000000001Z"),
        ] {
            let time = DateTime::from_timestamp(1_798_099_200, nanos).unwrap();
            assert_eq!(format_time(time), expected);
        }
    }
}
