//! The scheduler workflow (`service/worker/scheduler`), and the deterministic decisions that it shares
//! with the CHASM scheduler.

use std::collections::BTreeMap;

use temporal_proto::temporal::{
    api::{
        enums::v1::ScheduleOverlapPolicy as Policy,
        schedule::v1::{ScheduleActionResult, ScheduleInfo, ScheduleState},
    },
    server::api::schedule::v1::{BufferedStart, InternalState},
};

mod activities;
mod migration;
mod next_times;
mod time;
mod tweakables;
mod workflow;

#[cfg(feature = "sdk")]
pub(crate) use activities::migrate;
pub use activities::{Activities, HistoryMigrationTarget, MigrationTarget, register_activities};
pub use workflow::{Settings, WORKFLOW_TYPE, list_info, register_workflow};

/// The versions of the workflow's logic. A run records its version, so that a new worker keeps the
/// logic with which the run was started.
mod version {
    /// Skips a whole range of times if the schedule is paused, and records times in batches.
    pub const BATCH_AND_CACHE_TIME_QUERIES: i64 = 1;
    /// Has the second cache of times, and the IDs of the schedule in the jitter.
    pub const NEW_CACHE_AND_JITTER: i64 = 2;
    /// Does not put runs that may overlap into the running workflows.
    pub const DONT_TRACK_OVERLAPPING: i64 = 3;
    /// Has the start of a backfill in the backfill.
    pub const INCLUSIVE_BACKFILL_START_TIME: i64 = 4;
    pub const INCREMENTAL_BACKFILL: i64 = 5;
    /// Goes on from the previous action after an update, not from now.
    pub const UPDATE_FROM_PREVIOUS: i64 = 6;
    pub const CAN_AFTER_SIGNALS: i64 = 7;
    /// Has processed the times until the last action, not until now.
    pub const USE_LAST_ACTION: i64 = 8;
    /// Regards the update and the remaining actions in the future action times.
    pub const ACCURATE_FUTURE_ACTION_TIMES: i64 = 9;
    pub const ACTION_RESULT_INCLUDES_STATUS: i64 = 10;
    pub const LIMIT_MEMO_SPEC_SIZE: i64 = 11;
    /// Takes the time of an immediate action from the request.
    pub const TRIGGER_IMMEDIATELY_TIMESTAMP: i64 = 12;
    /// Refreshes the running workflows before a migration to CHASM, and keeps IDs that starts have
    /// from a migration back.
    pub const MIGRATION_HANDOFF_FIXES: i64 = 13;
    /// Updates the desired time of a start also when a refresh finds the workflow before closed.
    pub const REFRESH_COMPLETION_DESIRED_TIME: i64 = 14;
    pub const LATEST: i64 = REFRESH_COMPLETION_DESIRED_TIME;
}

/// `ResolveOverlapPolicy`: a policy of the action's own, that of the schedule, or the default.
fn resolve_policy(policy: i32, schedule: i32) -> i32 {
    let unspecified = Policy::Unspecified as i32;
    [policy, schedule]
        .into_iter()
        .find(|policy| *policy != unspecified)
        .unwrap_or(Policy::Skip as i32)
}

/// Capture the raw ceiling even if a previous iteration already exceeded it.
pub fn determine_version_transition(
    default: i64,
    recorded: i64,
    ceiling: i64,
    version_override: i64,
) -> (i64, i64) {
    let mut result = default;
    if (default..=version::LATEST).contains(&version_override) {
        result = version_override;
    }
    if ceiling >= 0 {
        result = result.min(ceiling);
    }
    (result.max(recorded), ceiling)
}

pub fn add_start(
    internal: &mut InternalState,
    info: &mut ScheduleInfo,
    start: BufferedStart,
    max_buffer_size: usize,
) {
    if max_buffer_size > 0 && internal.buffered_starts.len() >= max_buffer_size {
        info.buffer_dropped = info.buffer_dropped.wrapping_add(1);
        return;
    }
    internal.buffered_starts.push(start);
    internal.need_refresh = true;
}

pub fn record_action(
    info: &mut ScheduleInfo,
    result: ScheduleActionResult,
    non_overlapping: bool,
    version: i64,
    recent_limit: usize,
) {
    info.action_count = info.action_count.wrapping_add(1);
    if (non_overlapping || version < version::DONT_TRACK_OVERLAPPING)
        && let Some(execution) = &result.start_workflow_result
    {
        info.running_workflows.push(execution.clone());
    }
    info.recent_actions.push(result);
    let extra = info.recent_actions.len().saturating_sub(recent_limit);
    info.recent_actions.drain(..extra);
}

#[derive(Debug, Default)]
pub struct BufferAction {
    pub overlapping_starts: Vec<BufferedStart>,
    pub non_overlapping_start: Option<BufferedStart>,
    pub new_buffer: Vec<BufferedStart>,
    pub need_cancel: bool,
    pub need_terminate: bool,
    pub overlap_skipped_by_policy: BTreeMap<Policy, i64>,
}

impl BufferAction {
    pub fn overlap_skipped(&self) -> i64 {
        self.overlap_skipped_by_policy.values().sum()
    }
}

/// Resolve defaults at consumption time so policy updates affect waiting starts.
pub fn process_buffer(buffer: Vec<BufferedStart>, running: bool, current: Policy) -> BufferAction {
    let mut action = BufferAction::default();
    for start in buffer {
        let policy = match Policy::try_from(start.overlap_policy).ok() {
            Some(Policy::Unspecified) if current == Policy::Unspecified => Some(Policy::Skip),
            Some(Policy::Unspecified) => Some(current),
            policy => policy,
        };
        match policy {
            Some(Policy::AllowAll) => action.overlapping_starts.push(start),
            _ if !running && action.non_overlapping_start.is_none() => {
                action.non_overlapping_start = Some(start);
            }
            Some(Policy::BufferOne) if action.new_buffer.is_empty() => {
                action.new_buffer.push(start)
            }
            Some(policy @ (Policy::Skip | Policy::BufferOne)) => {
                *action.overlap_skipped_by_policy.entry(policy).or_default() += 1;
            }
            Some(Policy::BufferAll) => action.new_buffer.push(start),
            Some(Policy::CancelOther | Policy::TerminateOther) if running => {
                action.need_cancel |= policy == Some(Policy::CancelOther);
                action.need_terminate |= policy == Some(Policy::TerminateOther);
                action.new_buffer.push(start);
            }
            Some(Policy::CancelOther | Policy::TerminateOther) => {
                action.non_overlapping_start = Some(start);
            }
            // Go drops unknown policies only when a start would overlap.
            None | Some(Policy::Unspecified) => {}
        }
    }
    if action.need_cancel || action.need_terminate {
        action.overlapping_starts.clear();
    }
    action
}

/// Probing eligibility must leave the budget and conflict token unchanged.
pub fn can_take_scheduled_action(
    state: &mut ScheduleState,
    internal: &mut InternalState,
    manual: bool,
    consume: bool,
) -> bool {
    if manual {
        return true;
    }
    if state.paused || (state.limited_actions && state.remaining_actions <= 0) {
        return false;
    }
    if state.limited_actions && consume {
        state.remaining_actions -= 1;
        internal.conflict_token = internal.conflict_token.wrapping_add(1);
    }
    true
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dropped_start_does_not_request_another_refresh() {
        let mut state = InternalState::default();
        let mut info = ScheduleInfo::default();
        add_start(&mut state, &mut info, BufferedStart::default(), 1);
        assert!(state.need_refresh);
        state.need_refresh = false;
        add_start(&mut state, &mut info, BufferedStart::default(), 1);
        assert!(!state.need_refresh);
        assert_eq!(info.buffer_dropped, 1);
        add_start(&mut state, &mut info, BufferedStart::default(), 0);
        assert_eq!(state.buffered_starts.len(), 2);
    }

    #[test]
    fn manual_and_preview_leave_budget_unchanged() {
        let mut state = ScheduleState {
            paused: true,
            limited_actions: true,
            remaining_actions: 1,
            ..Default::default()
        };
        let mut internal = InternalState::default();
        let mut take =
            |manual, consume| can_take_scheduled_action(&mut state, &mut internal, manual, consume);
        assert!(!take(false, true));
        assert!(take(true, true));
        state.paused = false;
        let mut take =
            |consume| can_take_scheduled_action(&mut state, &mut internal, false, consume);
        assert!(take(false));
        assert!(take(true));
        assert!(!take(true));
        assert_eq!((state.remaining_actions, internal.conflict_token), (0, 1));
    }
}
