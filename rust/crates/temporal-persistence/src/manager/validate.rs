//! Checks of modes, states and statuses (`operation_mode_validator.go` and
//! `workflow_state_status_validator.go`), and of history task ranges.
//!
//! They make sure that the current record never points to a zombie run.

use temporal_proto::temporal::api::enums::v1::WorkflowExecutionStatus as Status;

use crate::error::{PersistenceError, Result};
use crate::tasks::{CategoryType, Key};
use crate::time::{self, Time};
use crate::types::{ConflictResolveWorkflowMode, CreateWorkflowMode, UpdateWorkflowMode};
use crate::wire::workflow_state::{self, COMPLETED, CORRUPTED, CREATED, RUNNING, ZOMBIE, name};

fn internal(msg: String) -> Result<()> {
    Err(PersistenceError::Internal(msg))
}

fn is_open(state: i32) -> bool {
    matches!(state, CREATED | RUNNING)
}

fn known_state(state: i32) -> bool {
    matches!(state, CREATED | RUNNING | COMPLETED | ZOMBIE | CORRUPTED)
}

fn check_state(state: i32) -> Result<()> {
    if known_state(state) {
        return Ok(());
    }
    internal(format!("unknown workflow state: {}", name(state)))
}

pub fn create_mode_state(mode: CreateWorkflowMode, state: i32) -> Result<()> {
    check_state(state)?;
    let invalid = match mode {
        CreateWorkflowMode::BrandNew | CreateWorkflowMode::UpdateCurrent => state == ZOMBIE,
        CreateWorkflowMode::BypassCurrent => is_open(state),
    };
    if !invalid {
        return Ok(());
    }
    internal(format!(
        "Invalid workflow create mode {}, state: {}",
        mode as i32,
        name(state)
    ))
}

pub fn update_mode_state(mode: UpdateWorkflowMode, current: i32, new: Option<i32>) -> Result<()> {
    check_state(current)?;
    new.map_or(Ok(()), check_state)?;
    let invalid = match (mode, new) {
        (UpdateWorkflowMode::UpdateCurrent, None) => current == ZOMBIE,
        (UpdateWorkflowMode::UpdateCurrent, Some(new)) => is_open(current) || new == ZOMBIE,
        (UpdateWorkflowMode::BypassCurrent, None) => is_open(current),
        (UpdateWorkflowMode::BypassCurrent, Some(new)) => is_open(current) || is_open(new),
        (UpdateWorkflowMode::IgnoreCurrent, new) => new.is_some(),
    };
    if !invalid {
        return Ok(());
    }
    let mode = mode as i32;
    internal(match new {
        None => format!(
            "Invalid workflow update mode {mode}, state: {}",
            name(current)
        ),
        Some(new) => format!(
            "Invalid workflow update mode {mode}, current state: {}, new state: {}",
            name(current),
            name(new)
        ),
    })
}

pub fn conflict_resolve_mode_state(
    mode: ConflictResolveWorkflowMode,
    reset: i32,
    new: Option<i32>,
    current: Option<i32>,
) -> Result<()> {
    check_state(reset)?;
    new.map_or(Ok(()), check_state)?;
    current.map_or(Ok(()), check_state)?;
    let invalid = match mode {
        ConflictResolveWorkflowMode::UpdateCurrent => {
            current.is_some_and(is_open)
                || reset == ZOMBIE
                || new.is_some_and(|new| is_open(reset) || new == ZOMBIE)
        }
        ConflictResolveWorkflowMode::BypassCurrent => {
            if current.is_some() {
                return internal(format!(
                    "Invalid workflow conflict resolve mode {}, encountered current workflow",
                    mode as i32
                ));
            }
            is_open(reset)
                || new.is_some_and(|new| reset == ZOMBIE || is_open(new) || new == COMPLETED)
        }
    };
    if !invalid {
        return Ok(());
    }
    let mut msg = format!(
        "Invalid workflow conflict resolve mode {}, reset state: {}",
        mode as i32,
        name(reset)
    );
    if let Some(new) = new {
        msg += &format!(", new state: {}", name(new));
    }
    if let Some(current) = current {
        msg += &format!(", current state: {}", name(current));
    }
    internal(msg)
}

/// Go's `String()` of the enum.
fn status_name(status: i32) -> String {
    match Status::try_from(status) {
        Ok(Status::Unspecified) => "Unspecified",
        Ok(Status::Running) => "Running",
        Ok(Status::Completed) => "Completed",
        Ok(Status::Failed) => "Failed",
        Ok(Status::Canceled) => "Canceled",
        Ok(Status::Terminated) => "Terminated",
        Ok(Status::ContinuedAsNew) => "ContinuedAsNew",
        Ok(Status::TimedOut) => "TimedOut",
        Ok(Status::Paused) => "Paused",
        Err(_) => return status.to_string(),
    }
    .into()
}

fn check_state_status(state: i32, status: i32) -> Result<()> {
    if !known_state(state) {
        return internal(format!(
            "Invalid workflow state: {}",
            workflow_state::name(state)
        ));
    }
    if status == Status::Unspecified as i32 || Status::try_from(status).is_err() {
        return internal(format!("Invalid workflow status: {}", status_name(status)));
    }
    Ok(())
}

pub fn create_state_status(state: i32, status: i32) -> Result<()> {
    check_state_status(state, status)?;
    let running = status == Status::Running as i32;
    let paused = status == Status::Paused as i32;
    let valid = if state == COMPLETED {
        !running && !paused
    } else {
        running
    };
    if valid {
        return Ok(());
    }
    internal(format!(
        "Create workflow with invalid state: {} or status: {}",
        name(state),
        status_name(status)
    ))
}

pub fn update_state_status(state: i32, status: i32) -> Result<()> {
    check_state_status(state, status)?;
    let running = status == Status::Running as i32;
    let paused = status == Status::Paused as i32;
    let valid = match state {
        RUNNING | ZOMBIE => running || paused,
        CREATED => running,
        _ => !running && !paused,
    };
    if valid {
        return Ok(());
    }
    internal(format!(
        "Update workflow with invalid state: {} or status: {}",
        name(state),
        status_name(status)
    ))
}

/// Immediate categories are read by task ID, scheduled ones by fire time.
pub fn task_range(category_type: CategoryType, min: &Key, max: &Key) -> Result<()> {
    fn has_time(t: Time) -> bool {
        t != time::zero() && t != time::epoch()
    }
    let problem = match category_type {
        CategoryType::Immediate if max.task_id == 0 => {
            "max taskID must be specified for immediate task category"
        }
        CategoryType::Immediate if has_time(min.fire_time) || has_time(max.fire_time) => {
            "fireTime must be empty for immediate task category"
        }
        CategoryType::Scheduled if !has_time(max.fire_time) => {
            "max fire time must be specified for scheduled task category"
        }
        CategoryType::Scheduled if min.task_id != 0 || max.task_id != 0 => {
            "taskID must be empty for scheduled task category"
        }
        _ => return Ok(()),
    };
    Err(PersistenceError::InvalidArgument(format!(
        "invalid task range, {problem}"
    )))
}
