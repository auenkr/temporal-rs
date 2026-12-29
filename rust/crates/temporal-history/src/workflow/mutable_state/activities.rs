//! Activities.
//!
//! The started event of an activity with a retry policy is written only when the activity ends,
//! so that attempts do not fill the history. Until then its ID is `TRANSIENT_EVENT_ID`.

use std::sync::Arc;

use temporal_proto::temporal::api::activity::v1::ActivityOptions;
use temporal_proto::temporal::api::common::v1::{Payloads, RetryPolicy, WorkerVersionStamp};
use temporal_proto::temporal::api::deployment::v1::Deployment;
use temporal_proto::temporal::api::enums::v1::{PendingActivityState, RetryState, TimeoutType};
use temporal_proto::temporal::api::failure::v1::{Failure, failure::FailureInfo};
use temporal_proto::temporal::api::history::v1::{
    ActivityTaskCancelRequestedEventAttributes, ActivityTaskCanceledEventAttributes,
    ActivityTaskCompletedEventAttributes, ActivityTaskFailedEventAttributes,
    ActivityTaskScheduledEventAttributes, ActivityTaskStartedEventAttributes,
    ActivityTaskTimedOutEventAttributes, HistoryEvent,
};
use temporal_proto::temporal::api::rules::v1::WorkflowRuleAction;
use temporal_proto::temporal::api::rules::v1::workflow_rule_action::Variant;
use temporal_proto::temporal::server::api::clock::v1::VectorClock;
use temporal_proto::temporal::server::api::persistence::v1::activity_info::{
    BuildIdInfo, PauseInfo, UseWorkflowBuildIdInfo, pause_info::PausedBy,
};
use temporal_proto::temporal::server::api::persistence::v1::{
    ActivityInfo, ActivitySessionState, activity_session_state::Placement,
};
use temporal_proto::temporal::server::api::taskqueue::v1::BuildIdRedirectInfo;
use temporal_searchattribute::{encode_keyword_list, sadefs as attributes};
use temporal_worker_versioning::{capabilities, version};

use super::{MutableState, caller_error, invalid_action};
use crate::constants::{EMPTY_EVENT_ID, TRANSIENT_EVENT_ID};
use crate::error::{Error, Result};
use crate::history_builder::EventAttributes;
use crate::tasks::TaskKind;
use crate::time::{
    self, Duration, Time, from_proto_duration, from_proto_timestamp, to_proto_timestamp,
};
use crate::workflow::activity::{clear_started_state, state, timer_task_status, update_for_retry};
use crate::workflow::pending::missing;
use crate::workflow::retry::{is_retryable, next_backoff, requested_delay};
use crate::workflow::rules;

const SCHEDULED: &str = "add-activitytask-scheduled-event";
const STARTED: &str = "add-activitytask-started-event";
const COMPLETED: &str = "add-activitytask-completed-event";
const FAILED: &str = "add-activitytask-failed-event";
const TIMED_OUT: &str = "add-activitytask-timed-event";
const CANCEL_REQUESTED: &str = "add-activitytask-cancel-requested-event";
const CANCELED: &str = "add-activitytask-canceled-event";
const RETRY: &str = "add-activitytask-retry-event";

/// What is left of a failure if all failures of a run together are too large.
const MIN_RETAINED_FAILURE_SIZE: usize = 128;
const FAILURE_TOO_LARGE: &str = "Failure exceeds size limit.";

/// A worker that starts an activity.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct ActivityStart {
    pub scheduled_event_id: i64,
    pub request_id: String,
    pub identity: String,
    pub version_stamp: Option<WorkerVersionStamp>,
    pub deployment: Option<Deployment>,
    pub redirect_info: Option<BuildIdRedirectInfo>,
    pub worker_control_task_queue: String,
    pub started_clock: Option<VectorClock>,
}

pub(crate) fn activity_not_found() -> Error {
    Error::not_found(
        "Can't find pending activity with such ID. Invalid activityID or activity already completed",
    )
}

impl MutableState {
    pub(super) fn pending_activity(&self, scheduled_event_id: i64) -> Result<&ActivityInfo> {
        let ai = self.pending.activity(scheduled_event_id);
        ai.ok_or_else(activity_not_found)
    }

    // Schedule

    /// `bypass_task_generation` is set if the worker that scheduled the activity starts it at once.
    pub fn add_activity_task_scheduled(
        &mut self,
        attributes: ActivityTaskScheduledEventAttributes,
        bypass_task_generation: bool,
    ) -> Result<HistoryEvent> {
        self.check_mutability(SCHEDULED)?;
        let id = &attributes.activity_id;
        if self.pending.activity_by_id(id).is_some() {
            return Err(caller_error(SCHEDULED, &format!("ActivityID: {id}")));
        }
        let (event, batch_id) = self.history.record(attributes);
        self.apply_activity_task_scheduled(batch_id, &event)?;
        if !bypass_task_generation {
            self.generate_activity_tasks(event.event_id)?;
        }
        Ok(event)
    }

    pub fn apply_activity_task_scheduled(
        &mut self,
        batch_id: i64,
        event: &HistoryEvent,
    ) -> Result<()> {
        let attributes = ActivityTaskScheduledEventAttributes::of(event)?;
        let mut ai = ActivityInfo {
            version: event.version,
            scheduled_event_id: event.event_id,
            scheduled_event_batch_id: batch_id,
            scheduled_time: event.event_time,
            first_scheduled_time: event.event_time,
            activity_id: attributes.activity_id.clone(),
            schedule_to_start_timeout: attributes.schedule_to_start_timeout,
            schedule_to_close_timeout: attributes.schedule_to_close_timeout,
            start_to_close_timeout: attributes.start_to_close_timeout,
            heartbeat_timeout: attributes.heartbeat_timeout,
            task_queue: attributes
                .task_queue
                .as_ref()
                .map_or_else(String::new, |queue| queue.name.clone()),
            attempt: 1,
            activity_type: attributes.activity_type.clone(),
            priority: attributes.priority.clone(),
            ..Default::default()
        };
        let session = attributes.session_options.as_ref();
        if session.is_some_and(|options| options.placement.is_some()) {
            ai.session_state = Some(ActivitySessionState {
                placement: Some(Placement::WorkflowSession(())),
            });
        }
        if attributes.use_workflow_build_id {
            if self.execution_info.assigned_build_id.is_empty() {
                // The old versioning with sets of compatible build IDs.
                ai.use_compatible_version = true;
            } else {
                let info = UseWorkflowBuildIdInfo::default();
                ai.build_id_info = Some(BuildIdInfo::UseWorkflowBuildIdInfo(info));
            }
        }
        if let Some(policy) = &attributes.retry_policy {
            ai.has_retry_policy = true;
            set_retry_policy(&mut ai, policy);
            ai.retry_non_retryable_error_types = policy.non_retryable_error_types.clone();
            let timeout = from_proto_duration(attributes.schedule_to_close_timeout.as_ref());
            if timeout > Duration::ZERO {
                let scheduled = from_proto_timestamp(event.event_time.as_ref());
                ai.retry_expiration_time = Some(to_proto_timestamp(time::add(scheduled, timeout)));
            }
        }
        self.pending.add_activity(ai);
        self.execution_info.activity_count += 1;
        self.cache_event(event);
        Ok(())
    }

    // Start

    /// Returns no event for an activity with a retry policy.
    pub fn add_activity_task_started(
        &mut self,
        start: ActivityStart,
    ) -> Result<Option<HistoryEvent>> {
        self.check_mutability(STARTED)?;
        let id = start.scheduled_event_id;
        let ai = self.pending_activity(id)?;
        let has_retry_policy = ai.has_retry_policy;
        let stamp = start.version_stamp.as_ref();
        let build_id = capabilities::build_id_if_using_versioning(stamp).to_owned();
        let uses_workflow_build_id = workflow_build_id_info(ai).is_some();
        let redirect_counter = if !build_id.is_empty() && uses_workflow_build_id {
            self.validate_build_id_redirect(stamp, start.redirect_info.as_ref())?
        } else {
            0
        };

        let version = start
            .deployment
            .as_ref()
            .map(version::external_from_deployment);
        self.pending.change_activity(id, |ai| {
            ai.last_worker_deployment_version = match &version {
                Some(version) => version::external_to_string_v31(Some(version)),
                None => String::new(),
            };
            ai.last_deployment_version = version;
            ai.worker_control_task_queue = start.worker_control_task_queue;
            ai.started_clock = start.started_clock;
        })?;
        if !has_retry_policy {
            let ai = self.pending_activity(id)?;
            let attributes = ActivityTaskStartedEventAttributes {
                scheduled_event_id: id,
                attempt: ai.attempt,
                identity: start.identity,
                request_id: start.request_id,
                last_failure: ai.retry_last_failure.clone(),
                worker_version: start.version_stamp,
                build_id_redirect_counter: redirect_counter,
            };
            let (event, _) = self.history.record(attributes);
            self.apply_activity_task_started(&event)?;
            return Ok(Some(event));
        }

        self.apply_activity_build_id_redirect(id, &build_id, redirect_counter)?;
        let version = self.current_version();
        let now = to_proto_timestamp(self.now());
        self.pending.change_and_sync_activity(id, |ai| {
            ai.version = version;
            ai.started_event_id = TRANSIENT_EVENT_ID;
            ai.start_version = version;
            ai.request_id = start.request_id;
            ai.started_time = Some(now);
            ai.started_identity = start.identity;
        })?;
        Ok(None)
    }

    pub fn apply_activity_task_started(&mut self, event: &HistoryEvent) -> Result<()> {
        let attributes = ActivityTaskStartedEventAttributes::of(event)?;
        let id = attributes.scheduled_event_id;
        self.pending.change_activity(id, |ai| {
            ai.version = event.version;
            ai.started_event_id = event.event_id;
            ai.start_version = event.version;
            ai.request_id = attributes.request_id.clone();
            ai.started_time = event.event_time;
        })?;
        let build_id =
            capabilities::build_id_if_using_versioning(attributes.worker_version.as_ref());
        self.apply_activity_build_id_redirect(id, build_id, attributes.build_id_redirect_counter)
    }

    pub(super) fn apply_activity_build_id_redirect(
        &mut self,
        scheduled_event_id: i64,
        build_id: &str,
        redirect_counter: i64,
    ) -> Result<()> {
        if build_id.is_empty() {
            return Ok(());
        }
        let ai = self.pending.activity(scheduled_event_id);
        let ai = ai.ok_or_else(|| missing("activity"))?;
        if workflow_build_id_info(ai).is_some() {
            self.apply_build_id_redirect(scheduled_event_id, build_id, redirect_counter)?;
        }
        self.pending
            .change_activity(scheduled_event_id, |ai| match &mut ai.build_id_info {
                Some(BuildIdInfo::UseWorkflowBuildIdInfo(info)) => {
                    info.last_redirect_counter = redirect_counter;
                    info.last_used_build_id = build_id.to_owned();
                }
                info => {
                    let build_id = build_id.to_owned();
                    *info = Some(BuildIdInfo::LastIndependentlyAssignedBuildId(build_id));
                }
            })
    }

    /// Writes the started event of the last attempt if it was postponed.
    fn write_postponed_started_event(
        &mut self,
        scheduled_event_id: i64,
        stamp: Option<WorkerVersionStamp>,
    ) -> Result<()> {
        let Some(ai) = self.pending.activity(scheduled_event_id) else {
            return Ok(());
        };
        if ai.started_event_id != TRANSIENT_EVENT_ID {
            return Ok(());
        }
        let stamp = stamp.or_else(|| {
            let build_id = match &ai.build_id_info {
                Some(BuildIdInfo::UseWorkflowBuildIdInfo(info)) => &info.last_used_build_id,
                Some(BuildIdInfo::LastIndependentlyAssignedBuildId(build_id)) => build_id,
                None => return None,
            };
            (!build_id.is_empty()).then(|| WorkerVersionStamp {
                build_id: build_id.clone(),
                use_versioning: true,
            })
        });
        let attributes = ActivityTaskStartedEventAttributes {
            scheduled_event_id,
            attempt: ai.attempt,
            identity: ai.started_identity.clone(),
            request_id: ai.request_id.clone(),
            last_failure: ai.retry_last_failure.clone(),
            worker_version: stamp,
            build_id_redirect_counter: workflow_build_id_info(ai)
                .map_or(0, |info| info.last_redirect_counter),
        };
        let started_time = ai.started_time;
        let mut event = self.history.create(attributes, self.now());
        if started_time.is_some() {
            event.event_time = started_time;
        }
        let (event, _) = self.history.add(event);
        self.apply_activity_task_started(&event)
    }

    // End

    fn check_activity_started(
        &self,
        action: &str,
        scheduled_event_id: i64,
        started_event_id: i64,
    ) -> Result<&ActivityInfo> {
        self.check_mutability(action)?;
        self.pending
            .activity(scheduled_event_id)
            .filter(|ai| ai.started_event_id == started_event_id)
            .ok_or_else(|| invalid_action(action))
    }

    /// `stamp` is that of the worker that completed the activity. The event keeps the
    /// `started_event_id` of the attributes, even if that is `TRANSIENT_EVENT_ID`: the history
    /// builder replaces it with the real ID.
    pub fn add_activity_task_completed(
        &mut self,
        attributes: ActivityTaskCompletedEventAttributes,
        stamp: Option<WorkerVersionStamp>,
    ) -> Result<HistoryEvent> {
        let id = attributes.scheduled_event_id;
        self.check_activity_started(COMPLETED, id, attributes.started_event_id)?;
        self.end_activity(id, stamp, attributes)
    }

    pub fn add_activity_task_failed(
        &mut self,
        attributes: ActivityTaskFailedEventAttributes,
        stamp: Option<WorkerVersionStamp>,
    ) -> Result<HistoryEvent> {
        let id = attributes.scheduled_event_id;
        self.check_activity_started(FAILED, id, attributes.started_event_id)?;
        self.end_activity(id, stamp, attributes)
    }

    pub fn add_activity_task_timed_out(
        &mut self,
        scheduled_event_id: i64,
        started_event_id: i64,
        mut failure: Failure,
        retry_state: RetryState,
    ) -> Result<HistoryEvent> {
        let ai = self.check_activity_started(TIMED_OUT, scheduled_event_id, started_event_id)?;
        let needs_start = matches!(
            timeout_type(&failure),
            Some(TimeoutType::StartToClose | TimeoutType::Heartbeat)
        );
        if needs_start && started_event_id == EMPTY_EVENT_ID {
            return Err(invalid_action(TIMED_OUT));
        }
        failure.cause = ai.retry_last_failure.clone().map(Box::new);
        let attributes = ActivityTaskTimedOutEventAttributes {
            failure: Some(failure),
            scheduled_event_id,
            started_event_id,
            retry_state: retry_state as i32,
        };
        self.end_activity(scheduled_event_id, None, attributes)
    }

    pub fn add_activity_task_canceled(
        &mut self,
        scheduled_event_id: i64,
        started_event_id: i64,
        latest_cancel_requested_event_id: i64,
        details: Option<Payloads>,
        identity: String,
    ) -> Result<HistoryEvent> {
        let ai = self.check_activity_started(CANCELED, scheduled_event_id, started_event_id)?;
        if !ai.cancel_requested {
            return Err(invalid_action(CANCELED));
        }
        let attributes = ActivityTaskCanceledEventAttributes {
            details,
            latest_cancel_requested_event_id,
            scheduled_event_id,
            started_event_id,
            identity,
            ..Default::default()
        };
        self.end_activity(scheduled_event_id, None, attributes)
    }

    fn end_activity(
        &mut self,
        scheduled_event_id: i64,
        stamp: Option<WorkerVersionStamp>,
        attributes: impl EventAttributes,
    ) -> Result<HistoryEvent> {
        self.write_postponed_started_event(scheduled_event_id, stamp)?;
        let (event, _) = self.history.record(attributes);
        self.pending.delete_activity(scheduled_event_id);
        Ok(event)
    }

    // Cancel

    pub fn add_activity_task_cancel_requested(
        &mut self,
        workflow_task_completed_event_id: i64,
        scheduled_event_id: i64,
    ) -> Result<HistoryEvent> {
        self.check_mutability(CANCEL_REQUESTED)?;
        let is_allowed = match self.pending.activity(scheduled_event_id) {
            Some(ai) => !ai.cancel_requested,
            // The activity has ended, but the workflow does not know it yet.
            None => self.history.has_activity_finish_event(scheduled_event_id),
        };
        if !is_allowed {
            let details = format!("ScheduledEventID: {scheduled_event_id}");
            return Err(caller_error(CANCEL_REQUESTED, &details));
        }
        let attributes = ActivityTaskCancelRequestedEventAttributes {
            scheduled_event_id,
            workflow_task_completed_event_id,
        };
        let (event, _) = self.history.record(attributes);
        self.apply_activity_task_cancel_requested(&event)?;
        Ok(event)
    }

    pub fn apply_activity_task_cancel_requested(&mut self, event: &HistoryEvent) -> Result<()> {
        let attributes = ActivityTaskCancelRequestedEventAttributes::of(event)?;
        let id = attributes.scheduled_event_id;
        // The activity can have ended before the request.
        if self.pending.activity(id).is_none() {
            return Ok(());
        }
        self.pending.change_activity(id, |ai| {
            ai.version = event.version;
            ai.cancel_requested = true;
            ai.cancel_request_id = event.event_id;
        })
    }

    // Retry

    /// Schedules the next attempt. If the result is not `InProgress` there is none, and the caller
    /// writes the event that ends the activity.
    pub fn retry_activity(
        &mut self,
        scheduled_event_id: i64,
        failure: Option<&Failure>,
    ) -> Result<RetryState> {
        self.check_mutability(RETRY)?;
        let mut ai = self.pending_activity(scheduled_event_id)?;
        if !ai.has_retry_policy {
            return Ok(RetryState::RetryPolicyNotSet);
        }
        if ai.cancel_requested {
            return Ok(RetryState::CancelRequested);
        }
        if let Some(TimeoutType::ScheduleToStart | TimeoutType::ScheduleToClose) =
            failure.and_then(timeout_type)
        {
            return Ok(RetryState::Timeout);
        }
        if !is_retryable(failure, &ai.retry_non_retryable_error_types) {
            return Ok(RetryState::NonRetryableFailure);
        }
        if !ai.paused {
            self.pause_activity_by_rules(scheduled_event_id)?;
            ai = self.pending_activity(scheduled_event_id)?;
        }
        let increment_stamp = self.settings.enable_activity_retry_stamp_increment;
        if ai.paused {
            // The next attempt starts after the pause.
            let failure = self.truncate_activity_failure(ai, failure);
            self.pending
                .change_and_sync_activity(scheduled_event_id, |ai| {
                    clear_started_state(ai);
                    ai.retry_last_failure = failure;
                    ai.attempt += 1;
                    ai.stamp += i32::from(increment_stamp);
                })?;
            return Ok(RetryState::InProgress);
        }
        let now = self.now();
        let policy = retry_policy(ai, requested_delay(failure));
        let expiration = ai.retry_expiration_time.as_ref();
        let expiration = expiration.map(|time| from_proto_timestamp(Some(time)));
        let attempt = ai.attempt;
        let backoff = next_backoff(now, attempt, &policy, expiration, requested_delay(failure));
        let backoff = match backoff {
            Ok(backoff) => backoff,
            Err(retry_state) => return Ok(retry_state),
        };
        let next = time::add(now, backoff);
        self.schedule_activity_retry(scheduled_event_id, next, attempt + 1, failure)?;
        Ok(RetryState::InProgress)
    }

    fn schedule_activity_retry(
        &mut self,
        scheduled_event_id: i64,
        time: Time,
        attempt: i32,
        failure: Option<&Failure>,
    ) -> Result<()> {
        let ai = self.pending_activity(scheduled_event_id)?;
        let failure = self.truncate_activity_failure(ai, failure);
        let version = self.current_version();
        let time = Some(to_proto_timestamp(time));
        let increment_stamp = self.settings.enable_activity_retry_stamp_increment;
        self.pending
            .change_and_sync_activity(scheduled_event_id, |ai| {
                update_for_retry(ai, version, attempt, failure, time, increment_stamp);
            })?;
        self.generate_activity_retry_task(scheduled_event_id)
    }

    pub(super) fn generate_activity_retry_task(&mut self, scheduled_event_id: i64) -> Result<()> {
        let ai = self.pending_activity(scheduled_event_id)?;
        let time = from_proto_timestamp(ai.scheduled_time.as_ref());
        let kind = TaskKind::ActivityRetry {
            event_id: ai.scheduled_event_id,
            version: ai.version,
            attempt: ai.attempt,
            stamp: ai.stamp,
        };
        self.add_task(self.new_task(time, kind));
        Ok(())
    }

    /// Schedules the current attempt again, at `time` or when the retry policy says.
    pub fn regenerate_activity_retry_task(
        &mut self,
        scheduled_event_id: i64,
        time: Option<Time>,
    ) -> Result<()> {
        let ai = self.pending_activity(scheduled_event_id)?;
        let time = time.unwrap_or_else(|| next_scheduled_time(ai));
        let attempt = ai.attempt;
        self.schedule_activity_retry(scheduled_event_id, time, attempt, None)
    }

    pub(crate) fn update_activity_progress(
        &mut self,
        id: i64,
        details: Option<Payloads>,
        identity: &str,
    ) -> Result<()> {
        let version = self.current_version();
        let now = to_proto_timestamp(self.now());
        self.update_activity(id, |ai| {
            ai.version = version;
            ai.last_heartbeat_details = details;
            ai.last_heartbeat_update_time = Some(now);
            if !identity.is_empty() {
                identity.clone_into(&mut ai.retry_last_worker_identity);
            }
        })
    }

    pub(crate) fn record_activity_failure_progress(
        &mut self,
        id: i64,
        details: Option<Payloads>,
        identity: &str,
    ) -> Result<()> {
        // A failure without a final checkpoint preserves the previous heartbeat.
        if details.is_some() {
            self.update_activity_progress(id, details, identity)?;
        }
        self.record_last_activity_complete_time(id)
    }

    pub fn record_last_activity_complete_time(&mut self, scheduled_event_id: i64) -> Result<()> {
        let now = Some(to_proto_timestamp(self.now()));
        self.pending
            .change_and_sync_activity(scheduled_event_id, |ai| ai.last_attempt_complete_time = now)
    }

    fn truncate_activity_failure(
        &self,
        ai: &ActivityInfo,
        failure: Option<&Failure>,
    ) -> Option<Failure> {
        use prost::Message;
        use temporal_common::failure::{server, truncate, truncate_with_depth};

        let failure = failure?;
        let size = failure.encoded_len();
        let current = ai
            .retry_last_failure
            .as_ref()
            .map_or(0, Message::encoded_len);
        let others = self.pending.activity_failure_size() - current as i64;
        let total = size as i64 + others;
        let total_limit = self.settings.activity_failure_total_size_limit_error;
        if total_limit > 0 && total > total_limit as i64 {
            tracing::warn!(total, "total activity failure size exceeds error limit.");
            return Some(truncate_with_depth(failure, MIN_RETAINED_FAILURE_SIZE, 0));
        }
        let total_warn = self.settings.activity_failure_total_size_limit_warn;
        if total_warn > 0 && total > total_warn as i64 {
            tracing::warn!(total, "total activity failure size exceeds warn limit.");
        }
        let limit = self.settings.activity_failure_size_limit_error;
        if size <= limit.max(self.settings.activity_failure_size_limit_warn) {
            return Some(failure.clone());
        }
        let mut replacement = server(FAILURE_TOO_LARGE, false);
        replacement.cause = Some(Box::new(truncate(failure, limit)));
        Some(replacement)
    }

    // Changes by the user

    /// Changes an activity without an event.
    pub fn update_activity(
        &mut self,
        scheduled_event_id: i64,
        change: impl FnOnce(&mut ActivityInfo),
    ) -> Result<()> {
        self.pending_activity(scheduled_event_id)?;
        let pause_changed = self
            .pending
            .change_and_sync_activity(scheduled_event_id, |ai| {
                let was_paused = ai.paused;
                change(ai);
                ai.paused != was_paused
            })?;
        if pause_changed {
            self.update_pause_info()?;
        }
        Ok(())
    }

    fn running_activity_by_id(&self, activity_id: &str) -> Result<&ActivityInfo> {
        if !self.is_running() {
            return Err(Error::not_found("workflow execution already completed"));
        }
        let ai = self.pending.activity_by_id(activity_id);
        ai.ok_or_else(activity_not_found)
    }

    /// A running attempt goes on, but no other one starts.
    pub fn pause_activity(&mut self, activity_id: &str, pause_info: PauseInfo) -> Result<()> {
        let ai = self.running_activity_by_id(activity_id)?;
        if ai.paused {
            let request_id = ai.pause_info.as_ref().map_or("", |info| &info.request_id);
            if request_id == pause_info.request_id {
                return Ok(());
            }
            let error = temporal_common::error::ServiceError::failed_precondition(
                "activity is already paused",
            );
            return Err(error.into());
        }
        let id = ai.scheduled_event_id;
        self.update_activity(id, |ai| {
            if state(ai) == PendingActivityState::Scheduled {
                ai.stamp += 1;
            }
            ai.paused = true;
            ai.pause_info = Some(pause_info);
        })
    }

    /// Pauses the activity if a workflow rule of the namespace says so. Returns whether it did.
    /// A rule that cannot be evaluated has no effect.
    pub fn pause_activity_by_rules(&mut self, scheduled_event_id: i64) -> Result<bool> {
        let now = self.now();
        let ai = self.pending_activity(scheduled_event_id)?;
        if ai.paused {
            return Ok(false);
        }
        let namespace = Arc::clone(&self.namespace);
        let mut specs = namespace
            .workflow_rules()
            .filter_map(|rule| rule.spec.as_ref());
        let rule = specs.find(|rule| {
            let expiration = rule.expiration_time.as_ref();
            if expiration.is_some_and(|time| from_proto_timestamp(Some(time)) < now) {
                return false;
            }
            let pauses = |action: &WorkflowRuleAction| {
                matches!(action.variant, Some(Variant::ActivityPause(_)))
            };
            match rules::matches(&self.execution_info, &self.execution_state, ai, rule) {
                Ok(selected) => selected && rule.actions.iter().any(pauses),
                Err(error) => {
                    tracing::error!(rule = rule.id, %error, "error matching workflow rule");
                    false
                }
            }
        });
        let Some(rule) = rule else {
            return Ok(false);
        };
        let pause_info = PauseInfo {
            pause_time: Some(to_proto_timestamp(now)),
            paused_by: Some(PausedBy::RuleId(rule.id.clone())),
            ..Default::default()
        };
        let activity_id = ai.activity_id.clone();
        self.pause_activity(&activity_id, pause_info)?;
        Ok(true)
    }

    /// Starts again with the first attempt. `original_options` are the attributes of the scheduled
    /// event if changed options are reset as well.
    pub fn reset_activity(
        &mut self,
        activity_id: &str,
        reset_heartbeats: bool,
        keep_paused: bool,
        original_options: Option<&ActivityTaskScheduledEventAttributes>,
        jitter: Duration,
    ) -> Result<()> {
        let id = self.running_activity_by_id(activity_id)?.scheduled_event_id;
        self.change_and_reschedule_activity(id, |ai| {
            let was_paused = ai.paused;
            ai.attempt = 1;
            ai.activity_reset = true;
            ai.reset_heartbeats |= reset_heartbeats;
            if let Some(options) = original_options {
                let queue = options.task_queue.as_ref();
                ai.task_queue = queue.map_or_else(String::new, |queue| queue.name.clone());
                ai.schedule_to_close_timeout = options.schedule_to_close_timeout;
                ai.schedule_to_start_timeout = options.schedule_to_start_timeout;
                ai.start_to_close_timeout = options.start_to_close_timeout;
                ai.heartbeat_timeout = options.heartbeat_timeout;
                set_retry_policy(ai, &options.retry_policy.clone().unwrap_or_default());
                ai.stamp += 1;
                ai.timer_task_status = timer_task_status::NONE;
            }
            if was_paused && !keep_paused {
                unpause(ai);
            }
            if state(ai) == PendingActivityState::Started || ai.paused {
                return Reschedule::No;
            }
            if !was_paused {
                ai.stamp += 1;
            }
            if state(ai) != PendingActivityState::Scheduled {
                return Reschedule::No;
            }
            if reset_heartbeats {
                clear_heartbeat(ai);
            }
            Reschedule::Now(jitter)
        })
    }

    /// Replaces all options of the activity. An attempt that waits is scheduled again with them.
    pub fn change_activity_options(
        &mut self,
        scheduled_event_id: i64,
        options: &ActivityOptions,
    ) -> Result<()> {
        self.update_activity(scheduled_event_id, |ai| {
            let queue = options.task_queue.as_ref();
            ai.task_queue = queue.map_or_else(String::new, |queue| queue.name.clone());
            ai.schedule_to_close_timeout = options.schedule_to_close_timeout;
            ai.schedule_to_start_timeout = options.schedule_to_start_timeout;
            ai.start_to_close_timeout = options.start_to_close_timeout;
            ai.heartbeat_timeout = options.heartbeat_timeout;
            ai.priority.clone_from(&options.priority);
            set_retry_policy(ai, &options.retry_policy.clone().unwrap_or_default());
            // Tasks with the old stamp have no effect.
            ai.stamp += 1;
            ai.timer_task_status = timer_task_status::NONE;
        })?;
        let ai = self.pending_activity(scheduled_event_id)?;
        if state(ai) == PendingActivityState::Scheduled {
            self.regenerate_activity_retry_task(scheduled_event_id, None)?;
        }
        Ok(())
    }

    pub fn unpause_activity(
        &mut self,
        scheduled_event_id: i64,
        reset_attempts: bool,
        reset_heartbeat: bool,
        jitter: Duration,
    ) -> Result<()> {
        self.change_and_reschedule_activity(scheduled_event_id, |ai| {
            unpause(ai);
            if reset_attempts {
                ai.attempt = 1;
            }
            if reset_heartbeat {
                clear_heartbeat(ai);
            }
            if state(ai) == PendingActivityState::Scheduled {
                Reschedule::Now(jitter)
            } else {
                Reschedule::No
            }
        })
    }

    /// `UnpauseActivityWithResume`. Without `schedule_new_run` the attempt keeps its time.
    pub fn resume_activity(
        &mut self,
        scheduled_event_id: i64,
        schedule_new_run: bool,
        jitter: Duration,
    ) -> Result<()> {
        self.change_and_reschedule_activity(scheduled_event_id, |ai| {
            unpause(ai);
            match state(ai) {
                PendingActivityState::Scheduled if schedule_new_run => Reschedule::Now(jitter),
                PendingActivityState::Scheduled => Reschedule::AsBefore,
                _ => Reschedule::No,
            }
        })
    }

    /// `UnpauseActivityWithReset`. `schedule_new_run` replaces even a running attempt.
    pub fn unpause_and_reset_activity(
        &mut self,
        scheduled_event_id: i64,
        schedule_new_run: bool,
        reset_heartbeats: bool,
        jitter: Duration,
    ) -> Result<()> {
        self.change_and_reschedule_activity(scheduled_event_id, |ai| {
            unpause(ai);
            ai.attempt = 1;
            if schedule_new_run {
                Reschedule::Now(jitter)
            } else if state(ai) == PendingActivityState::Scheduled {
                Reschedule::AsBefore
            } else {
                Reschedule::No
            }
        })?;
        // Go clears heartbeats after the nested retry update has accounted for its size.
        if reset_heartbeats {
            self.pending
                .change_and_sync_activity(scheduled_event_id, clear_heartbeat)?;
        }
        Ok(())
    }

    fn change_and_reschedule_activity(
        &mut self,
        scheduled_event_id: i64,
        change: impl FnOnce(&mut ActivityInfo) -> Reschedule,
    ) -> Result<()> {
        self.pending_activity(scheduled_event_id)?;
        let (pause_changed, scheduled, reschedule) =
            self.pending
                .change_and_sync_activity(scheduled_event_id, |ai| {
                    let was_paused = ai.paused;
                    let reschedule = change(ai);
                    (ai.paused != was_paused, ai.scheduled_time, reschedule)
                })?;
        let time = match reschedule {
            Reschedule::No => None,
            Reschedule::AsBefore => Some(from_proto_timestamp(scheduled.as_ref())),
            Reschedule::Now(jitter) => {
                let offset = (jitter.0 as f64 * self.shard.random()) as i64;
                Some(time::add(self.now(), Duration::from_nanos(offset)))
            }
        };
        if let Some(time) = time {
            let before = self.pending.size();
            self.regenerate_activity_retry_task(scheduled_event_id, Some(time))?;
            // Go changes the activity inside of another change, and both count this growth.
            let growth = self.pending.size() - before;
            self.pending.repeat_growth(growth);
        }
        if pause_changed {
            self.update_pause_info()?;
        }
        Ok(())
    }

    /// Updates the search attribute that lists what is paused.
    pub(super) fn update_pause_info(&mut self) -> Result<()> {
        let mut entries = Vec::new();
        if let Some(info) = &self.execution_info.pause_info {
            entries.push(format!("Workflow:{}", self.execution_info.workflow_id));
            if !info.reason.is_empty() {
                entries.push(format!("Reason:{}", info.reason));
            }
        }
        // Go iterates over a map, so the order of the types differs from call to call there.
        let paused_types: std::collections::BTreeSet<&str> = self
            .pending
            .activities()
            .items()
            .values()
            .filter(|ai| ai.paused)
            .map(|ai| ai.activity_type.as_ref().map_or("", |t| &t.name))
            .collect();
        entries.extend(
            paused_types
                .iter()
                .map(|name| format!("property:activityType={name}")),
        );
        let payload = encode_keyword_list(&entries);
        let search_attributes = &self.execution_info.search_attributes;
        if search_attributes.get(attributes::TEMPORAL_PAUSE_INFO) == Some(&payload) {
            return Ok(());
        }
        self.update_search_attributes([(attributes::TEMPORAL_PAUSE_INFO.to_owned(), payload)]);
        self.generate_upsert_visibility_task();
        Ok(())
    }
}

/// When an activity is scheduled again after a change by the user.
enum Reschedule {
    No,
    AsBefore,
    /// Within this duration.
    Now(Duration),
}

fn timeout_type(failure: &Failure) -> Option<TimeoutType> {
    match &failure.failure_info {
        Some(FailureInfo::TimeoutFailureInfo(info)) => Some(info.timeout_type()),
        _ => None,
    }
}

fn workflow_build_id_info(ai: &ActivityInfo) -> Option<&UseWorkflowBuildIdInfo> {
    match &ai.build_id_info {
        Some(BuildIdInfo::UseWorkflowBuildIdInfo(info)) => Some(info),
        _ => None,
    }
}

fn unpause(ai: &mut ActivityInfo) {
    ai.paused = false;
    ai.pause_info = None;
    ai.stamp += 1;
    // Timer tasks that fired during the pause did nothing, so they must be created again.
    ai.timer_task_status = timer_task_status::NONE;
}

fn clear_heartbeat(ai: &mut ActivityInfo) {
    ai.last_heartbeat_details = None;
    ai.last_heartbeat_update_time = None;
}

fn set_retry_policy(ai: &mut ActivityInfo, policy: &RetryPolicy) {
    ai.retry_initial_interval = policy.initial_interval;
    ai.retry_backoff_coefficient = policy.backoff_coefficient;
    ai.retry_maximum_interval = policy.maximum_interval;
    ai.retry_maximum_attempts = policy.maximum_attempts;
}

/// The maximum interval does not limit a delay that the worker asked for.
fn retry_policy(ai: &ActivityInfo, requested: Option<Duration>) -> RetryPolicy {
    RetryPolicy {
        initial_interval: ai.retry_initial_interval,
        backoff_coefficient: ai.retry_backoff_coefficient,
        maximum_interval: requested
            .map(time::to_proto_duration)
            .or(ai.retry_maximum_interval),
        maximum_attempts: ai.retry_maximum_attempts,
        non_retryable_error_types: Vec::new(),
    }
}

/// `GetNextScheduledTime`: when the current attempt starts according to the retry policy.
fn next_scheduled_time(ai: &ActivityInfo) -> Time {
    let scheduled = from_proto_timestamp(ai.scheduled_time.as_ref());
    if ai.attempt <= 1 {
        return scheduled;
    }
    let initial = from_proto_duration(ai.retry_initial_interval.as_ref());
    let maximum = from_proto_duration(ai.retry_maximum_interval.as_ref());
    let mut interval =
        temporal_common::backoff::exponential(initial, ai.retry_backoff_coefficient, ai.attempt);
    if !maximum.is_zero() && (interval <= Duration::ZERO || interval > maximum) {
        interval = maximum;
    }
    if interval <= Duration::ZERO {
        return scheduled;
    }
    let completed = from_proto_timestamp(ai.last_attempt_complete_time.as_ref());
    time::add(completed, interval)
}
