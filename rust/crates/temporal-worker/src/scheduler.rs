//! Deterministic schedule decisions shared by the workflow and CHASM schedulers.

use std::collections::BTreeMap;

use temporal_proto::temporal::{
    api::{enums::v1::ScheduleOverlapPolicy as Policy, schedule::v1::ScheduleState},
    server::api::schedule::v1::{BufferedStart, InternalState},
};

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
            Some(Policy::BufferOne) if action.new_buffer.is_empty() => action.new_buffer.push(start),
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
    fn manual_and_preview_leave_budget_unchanged() {
        let mut state = ScheduleState {
            paused: true,
            limited_actions: true,
            remaining_actions: 1,
            ..Default::default()
        };
        let mut internal = InternalState::default();
        let mut take = |manual, consume| {
            can_take_scheduled_action(&mut state, &mut internal, manual, consume)
        };
        assert!(!take(false, true));
        assert!(take(true, true));
        state.paused = false;
        let mut take = |consume| can_take_scheduled_action(&mut state, &mut internal, false, consume);
        assert!(take(false));
        assert!(take(true));
        assert!(!take(true));
        assert_eq!((state.remaining_actions, internal.conflict_token), (0, 1));
    }
}
