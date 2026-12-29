//! Read-only counterpart to executions/mutable_state_validator.go. No repair or polling.
use chrono::{DateTime, TimeDelta, Utc};
use temporal_common::timestamp::from_proto_timestamp;
use temporal_persistence::manager::execution::WorkflowMutableState;
use temporal_proto::temporal::server::api::enums::v1::WorkflowExecutionState;

/// Return Go metric tags, including repeated failures. Resolve retention only for closed runs.
pub fn validate(
    state: &WorkflowMutableState,
    now: DateTime<Utc>,
    retention_with_buffer: impl FnOnce(&str) -> Result<TimeDelta, &'static str>,
) -> Result<Vec<&'static str>, &'static str> {
    let info = &state.execution_info;
    let current = info
        .version_histories
        .as_ref()
        .and_then(|v| {
            v.histories
                .get(usize::try_from(v.current_version_history_index).ok()?)
        })
        .ok_or("invalid version history")?;
    let Some(last) = current.items.last() else {
        return Ok(vec![]); // CHASM has no workflow event IDs.
    };
    if state.execution_state.state() == WorkflowExecutionState::Completed {
        let updated = info
            .last_update_time
            .as_ref()
            .ok_or("missing last update")?;
        let age = now - from_proto_timestamp(Some(updated));
        let limit = retention_with_buffer(&info.namespace_id)?;
        if age > TimeDelta::zero() && age > limit {
            return Ok(vec!["mutable_state_validator_retention"]);
        }
    }
    let mut failures = Vec::new();
    let mut check = |id: i64, tag| {
        if !(1..=last.event_id).contains(&id) {
            failures.push(tag);
        }
    };
    for &id in state.activity_infos.keys() {
        check(id, "mutable_state_validator_activity");
    }
    for timer in state.timer_infos.values() {
        check(timer.started_event_id, "mutable_state_validator_timer");
    }
    for &id in state.child_execution_infos.keys() {
        check(id, "mutable_state_validator_child_workflow");
    }
    for &id in state.request_cancel_infos.keys() {
        check(id, "mutable_state_validator_request_cancel");
    }
    for &id in state.signal_infos.keys() {
        check(id, "mutable_state_validator_signal");
    }
    Ok(failures)
}

pub mod dry_run;

pub const WORKFLOW_ID: &str = "temporal-sys-executions-scanner";
pub const WORKFLOW_TYPE: &str = "temporal-sys-executions-scanner-workflow";
pub const TASK_QUEUE: &str = "temporal-sys-executions-scanner-taskqueue-0";
pub const ACTIVITY: &str = "temporal-sys-executions-scanner-scvg-activity";

/// Workflow-only registration for replay. No scavenger, polling or repair.
pub fn register_workflow(registry: &mut temporal_workflow::Registry) {
    super::register_scan(registry, WORKFLOW_TYPE, ACTIVITY);
}
