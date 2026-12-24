//! Checks of schedules. Operators can turn most of them off for a namespace, because older servers
//! accepted schedules that fail them.

use prost_types::Timestamp;
use temporal_common::{
    error::ServiceError,
    log::tags as log_tags,
    timestamp::{check_duration, check_timestamp},
    tqid,
};
use temporal_proto::temporal::api::{
    enums::v1::{ScheduleOverlapPolicy, WorkflowIdReusePolicy},
    schedule::v1::{Schedule, SchedulePatch, ScheduleSpec},
    workflow::v1::NewWorkflowExecutionInfo,
    workflowservice::v1::ListScheduleMatchingTimesRequest,
};
use temporal_schedule::validate_structured_calendar;
use temporal_validation::workflow::validate_timeouts;
use temporal_worker_versioning::overrides;

use super::{Settings, WorkflowHandler};
use crate::errors;

/// The scheduler adds such a time to the IDs of workflows.
const TIMESTAMP_SUFFIX: &str = "-2009-11-10T23:00:00Z";

/// The names of checks in the setting that turns them off.
mod checks {
    pub const DURATION: &str = "scheduler-duration";
    pub const EXCLUDE_CALENDAR: &str = "scheduler-exclude-calendar";
    pub const OVERLAP_POLICY: &str = "scheduler-overlap-policy";
    pub const REMAINING_ACTIONS: &str = "scheduler-remaining-actions";
    pub const TIMESTAMP: &str = "scheduler-timestamp";
    pub const VERSIONING_OVERRIDE: &str = "versioning-override";
}

type Check = Result<(), String>;

fn overlap_policy(policy: i32, field: &str) -> Check {
    if ScheduleOverlapPolicy::try_from(policy).is_err() {
        return Err(format!("{field} has unsupported overlap policy {policy}"));
    }
    Ok(())
}

fn overlap_policies(schedule: Option<&Schedule>, patch: Option<&SchedulePatch>) -> Check {
    if let Some(schedule) = schedule {
        let policies = schedule.policies.as_ref();
        overlap_policy(
            policies.map_or(0, |p| p.overlap_policy),
            "schedule policies",
        )?;
    }
    let Some(patch) = patch else {
        return Ok(());
    };
    if let Some(trigger) = &patch.trigger_immediately {
        overlap_policy(trigger.overlap_policy, "trigger immediately request")?;
    }
    for (i, backfill) in patch.backfill_request.iter().enumerate() {
        overlap_policy(backfill.overlap_policy, &format!("backfill request {i}"))?;
    }
    Ok(())
}

fn timestamp(value: Option<&Timestamp>, field: &str) -> Check {
    let valid = value.map_or(Ok(()), check_timestamp);
    valid.map_err(|e| format!("{field} is not a valid timestamp: {e}"))
}

fn patch_timestamps(patch: &SchedulePatch) -> Check {
    if let Some(trigger) = &patch.trigger_immediately {
        let field = "trigger immediately request scheduled time";
        timestamp(trigger.scheduled_time.as_ref(), field)?;
    }
    for (i, backfill) in patch.backfill_request.iter().enumerate() {
        let field = format!("backfill request {i} start time");
        timestamp(backfill.start_time.as_ref(), &field)?;
        let field = format!("backfill request {i} end time");
        timestamp(backfill.end_time.as_ref(), &field)?;
    }
    Ok(())
}

fn range(start: Option<&Timestamp>, end: Option<&Timestamp>) -> Check {
    timestamp(start, "start time")?;
    timestamp(end, "end time")
}

fn intervals(spec: &ScheduleSpec) -> Check {
    for spec in &spec.interval {
        for (value, field) in [(&spec.interval, "interval"), (&spec.phase, "phase")] {
            let valid = value.as_ref().map_or(Ok(()), check_duration);
            valid.map_err(|e| format!("{field} is not a valid duration: {e}"))?;
        }
    }
    Ok(())
}

fn exclude_calendars(spec: &ScheduleSpec) -> Check {
    for (i, calendar) in spec.exclude_structured_calendar.iter().enumerate() {
        validate_structured_calendar(calendar).map_err(|e| format!("exclude calendar {i}: {e}"))?;
    }
    Ok(())
}

fn remaining_actions(schedule: &Schedule) -> Check {
    let state = schedule.state.as_ref();
    if state.is_some_and(|state| state.remaining_actions < 0) {
        return Err("remaining actions cannot be negative".into());
    }
    Ok(())
}

impl Settings {
    fn is_disabled(&self, check: &str, namespace: &str) -> bool {
        let disabled = self.disabled_validations.value(namespace);
        disabled.iter().any(|name| name.eq_ignore_ascii_case(check))
    }

    /// Ignores the error of a check that is turned off. `what` begins the error message.
    fn handle(
        &self,
        what: &str,
        result: Check,
        check: &'static str,
        namespace: &str,
    ) -> Result<(), ServiceError> {
        let Err(error) = result else {
            return Ok(());
        };
        if !self.is_disabled(check, namespace) {
            return Err(ServiceError::invalid_argument(format!("{what}: {error}")));
        }
        ignore(check, namespace, &error);
        Ok(())
    }

    pub(super) fn check_overlap_policies(
        &self,
        schedule: Option<&Schedule>,
        patch: Option<&SchedulePatch>,
        namespace: &str,
    ) -> Result<(), ServiceError> {
        let result = overlap_policies(schedule, patch);
        self.handle(
            "Invalid schedule",
            result,
            checks::OVERLAP_POLICY,
            namespace,
        )
    }

    pub(super) fn check_patch_timestamps(
        &self,
        patch: Option<&SchedulePatch>,
        namespace: &str,
    ) -> Result<(), ServiceError> {
        let result = patch.map_or(Ok(()), patch_timestamps);
        self.handle("Invalid schedule", result, checks::TIMESTAMP, namespace)
    }

    pub(super) fn check_matching_times(
        &self,
        request: &ListScheduleMatchingTimesRequest,
    ) -> Result<(), ServiceError> {
        let result = range(request.start_time.as_ref(), request.end_time.as_ref());
        let namespace = &request.namespace;
        self.handle("Invalid schedule", result, checks::TIMESTAMP, namespace)
    }

    /// Checks the schedule and brings its spec into the canonical form.
    pub(super) fn canonicalize(
        &self,
        schedule: &mut Schedule,
        namespace: &str,
        schedule_id: &str,
    ) -> Result<(), ServiceError> {
        const SCHEDULE: &str = "Invalid schedule";
        const SPEC: &str = "Invalid schedule spec";
        let actions = remaining_actions(schedule);
        self.handle(SCHEDULE, actions, checks::REMAINING_ACTIONS, namespace)?;
        let spec = schedule.spec.get_or_insert_default();
        self.handle(SPEC, intervals(spec), checks::DURATION, namespace)?;
        let times = range(spec.start_time.as_ref(), spec.end_time.as_ref());
        self.handle(SCHEDULE, times, checks::TIMESTAMP, namespace)?;
        // Must come before compiling, which is expensive for ranges without bounds.
        let excluded = exclude_calendars(spec);
        self.handle(SCHEDULE, excluded, checks::EXCLUDE_CALENDAR, namespace)?;
        let compiled = self.specs.compile(spec);
        let compiled =
            compiled.map_err(|e| ServiceError::invalid_argument(format!("{SPEC}: {e}")))?;
        let removed = compiled.duplicates_removed();
        if removed > 0 {
            tracing::warn!(
                { log_tags::WORKFLOW_NAMESPACE } = namespace,
                { log_tags::SCHEDULE_ID } = schedule_id,
                "removed-entries" = removed,
                "Removed duplicate schedule spec entries"
            );
        }
        *spec = compiled.canonical_form().clone();
        Ok(())
    }
}

fn ignore(check: &'static str, namespace: &str, error: &str) {
    tracing::warn!(
        { log_tags::WORKFLOW_NAMESPACE } = namespace,
        validation = check,
        { log_tags::ERROR } = error,
        "Ignoring disabled schedule validation"
    );
}

impl WorkflowHandler {
    /// Checks the workflow that a schedule starts, and fills in defaults. Search attributes keep
    /// their aliases, because the frontend gets them again when the workflow starts.
    pub(super) async fn check_scheduled_workflow(
        &self,
        start: Option<&mut NewWorkflowExecutionInfo>,
        namespace: &str,
    ) -> Result<(), ServiceError> {
        let Some(start) = start else {
            return Ok(());
        };
        let workflow_id = format!("{}{TIMESTAMP_SUFFIX}", start.workflow_id);
        self.requests.validate_workflow_id(&workflow_id)?;
        let workflow_type = start.workflow_type.as_ref().map_or("", |t| &t.name);
        if workflow_type.is_empty() {
            return Err(errors::workflow_type_not_set());
        }
        if self.is_too_long(workflow_type) {
            return Err(errors::workflow_type_too_long());
        }
        let max_id_length = self.limits.max_id_length.get();
        tqid::normalize_and_validate_user_defined(
            start.task_queue.as_mut(),
            "",
            "",
            max_id_length,
        )?;
        validate_timeouts(
            start.workflow_execution_timeout.as_mut(),
            start.workflow_run_timeout.as_mut(),
            start.workflow_task_timeout.as_mut(),
        )?;
        if !start.cron_schedule.is_empty() {
            return Err(errors::cron_not_allowed());
        }
        let allowed = [
            WorkflowIdReusePolicy::Unspecified as i32,
            WorkflowIdReusePolicy::AllowDuplicate as i32,
        ];
        if !allowed.contains(&start.workflow_id_reuse_policy) {
            return Err(errors::id_reuse_policy_not_allowed());
        }
        if let Some(versioning) = &start.versioning_override
            && let Err(error) = overrides::validate(versioning, max_id_length)
        {
            let check = checks::VERSIONING_OVERRIDE;
            if !self.schedules.is_disabled(check, namespace) {
                return Err(error);
            }
            ignore(check, namespace, error.message());
        }
        let attributes = start.search_attributes.clone();
        self.requests
            .validate_aliased_search_attributes(attributes, namespace)
            .await
    }

    /// Checks whether a patch may change the time of a schedule, and fills in defaults.
    pub(super) fn check_schedule_time_skipping(
        &self,
        patch: Option<&mut SchedulePatch>,
        namespace: &str,
        chasm: bool,
    ) -> Result<(), ServiceError> {
        let Some(config) = patch.and_then(|patch| patch.time_skipping_config.as_mut()) else {
            return Ok(());
        };
        if !chasm {
            tracing::warn!(
                { log_tags::WORKFLOW_NAMESPACE } = namespace,
                "rejecting time skipping configuration for workflow-backed schedule"
            );
            return Err(errors::schedule_time_skipping_not_enabled());
        }
        if !self.schedules.time_skipping.value(namespace) {
            return Err(errors::schedule_time_skipping_not_enabled());
        }
        self.time_skipping.validate(Some(&mut *config), namespace)?;
        if config.enabled && config.fast_forward_config.is_none() {
            return Err(ServiceError::invalid_argument(
                "schedule time_skipping_config: fast_forward_config is required when enabled",
            ));
        }
        Ok(())
    }
}
