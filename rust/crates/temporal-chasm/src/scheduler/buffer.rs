//! Selected SKIP and BUFFER_ONE batches for the handover eval.
use super::{active::Execute, invoker::Invoker, *};
use temporal_proto::temporal::{
    api::enums::v1::ScheduleOverlapPolicy,
    server::{
        api::schedule::v1::BufferedStart,
        chasm::lib::scheduler::proto::v1::{
            InvokerExecuteTask, InvokerProcessBufferTask, InvokerState,
        },
    },
};

pub(super) fn manual(b: &BufferedStart) -> bool {
    b.manual
        && (b.overlap_policy == ScheduleOverlapPolicy::BufferOne as i32
            || b.overlap_policy == ScheduleOverlapPolicy::Skip as i32)
        && super::outbound::manual_request_id(&b.request_id)
        && b.nominal_time.is_some()
        && b.actual_time == b.nominal_time
        && b.backoff_time.is_none()
}
pub(super) const TIMER_SECONDS: i64 = 20;
const FIFO_CAPACITY: usize = 4;

pub(super) fn fifo_budget(s: &SchedulerState) -> i64 {
    if s.schedule_id.starts_with("chain-timers-all-limited-") {
        2
    } else {
        FIFO_CAPACITY as i64
    }
}

pub(super) fn fifo(s: &SchedulerState) -> bool {
    s.schedule_id.starts_with("chain-timers-all-")
}

pub(super) fn skip_overlap(s: &SchedulerState) -> bool {
    s.schedule_id.starts_with("chain-timers-skip-")
}

pub(super) fn cancel_other(s: &SchedulerState) -> bool {
    s.schedule_id.starts_with("chain-timers-cancel-")
}

pub(super) fn terminate_other(s: &SchedulerState) -> bool {
    s.schedule_id.starts_with("chain-timers-terminate-")
}

pub(super) fn replacement_pair(inv: &InvokerState) -> Option<&BufferedStart> {
    let [leader, waiting] = inv.buffered_starts.as_slice() else {
        return None;
    };
    (leader.attempt == 1
        && leader.has_callback
        && leader.completed.is_none()
        && !leader.run_id.is_empty()
        && leader.start_time.is_some()
        && waiting.attempt == -1
        && waiting.run_id.is_empty()
        && waiting.start_time.is_none()
        && !waiting.has_callback
        && waiting.completed.is_none()
        && from_proto_timestamp(leader.actual_time.as_ref())
            < from_proto_timestamp(waiting.actual_time.as_ref()))
    .then_some(leader)
}

pub(super) fn fifo_append(starts: &[BufferedStart], fire: chrono::DateTime<chrono::Utc>) -> bool {
    let Some((leader, waiting)) = starts.split_first() else {
        return true;
    };
    starts.len() < FIFO_CAPACITY
        && leader.attempt == 1
        && leader.has_callback
        && leader.completed.is_none()
        && !leader.run_id.is_empty()
        && leader.start_time.is_some()
        && waiting.iter().all(|entry| {
            entry.attempt == -1
                && entry.run_id.is_empty()
                && entry.start_time.is_none()
                && !entry.has_callback
                && entry.completed.is_none()
        })
        && from_proto_timestamp(leader.actual_time.as_ref())
            + chrono::Duration::seconds(TIMER_SECONDS * starts.len() as i64)
            == fire
}

pub(super) fn full_slot(starts: &[BufferedStart], fire: chrono::DateTime<chrono::Utc>) -> bool {
    matches!(starts, [leader, waiting]
        if leader.attempt == 1 && leader.has_callback && leader.completed.is_none()
            && !leader.run_id.is_empty() && leader.start_time.is_some()
            && waiting.attempt == -1 && waiting.run_id.is_empty() && waiting.start_time.is_none()
            && !waiting.has_callback && waiting.completed.is_none()
            && from_proto_timestamp(leader.actual_time.as_ref()) + chrono::Duration::seconds(TIMER_SECONDS)
                == from_proto_timestamp(waiting.actual_time.as_ref())
            && from_proto_timestamp(waiting.actual_time.as_ref()) < fire)
}

pub(super) fn automatic(s: &SchedulerState, inv: &InvokerState) -> bool {
    let timers = s.schedule_id.starts_with("chain-timers-");
    let period = if timers { TIMER_SECONDS } else { 3600 };
    if !(timers || s.schedule_id.starts_with("chain-hourly-")) || !outbound::supported(s, period) {
        return false;
    }
    let Some(schedule) = &s.schedule else {
        return false;
    };
    let Some(state) = &schedule.state else {
        return false;
    };
    let (policy, budget) = if fifo(s) {
        (ScheduleOverlapPolicy::BufferAll as i32, fifo_budget(s))
    } else if skip_overlap(s) {
        (ScheduleOverlapPolicy::Skip as i32, 2)
    } else if cancel_other(s) {
        (ScheduleOverlapPolicy::CancelOther as i32, 2)
    } else if terminate_other(s) {
        (ScheduleOverlapPolicy::TerminateOther as i32, 2)
    } else {
        (ScheduleOverlapPolicy::BufferOne as i32, 2)
    };
    for (allowed, targets) in [
        (cancel_other(s), &inv.cancel_workflows),
        (terminate_other(s), &inv.terminate_workflows),
    ] {
        if !targets.is_empty()
            && !(allowed
                && matches!(targets.as_slice(), [target]
            if replacement_pair(inv).is_some_and(|leader| leader.workflow_id == target.workflow_id
                && leader.run_id == target.run_id)))
        {
            return false;
        }
    }
    if state.paused
        || !state.limited_actions
        || !schedule
            .policies
            .as_ref()
            .is_some_and(|p| p.overlap_policy == policy)
    {
        return false;
    }
    let starts = &inv.buffered_starts;
    if starts.is_empty() {
        return state.remaining_actions == budget;
    }
    let time = |start: &BufferedStart| from_proto_timestamp(start.actual_time.as_ref());
    let first = match starts.as_slice() {
        entries if fifo(s) => {
            if entries.len() > FIFO_CAPACITY {
                return false;
            }
            let mut times: Vec<_> = entries.iter().map(time).collect();
            times.sort_unstable();
            if times
                .windows(2)
                .any(|pair| pair[1] - pair[0] != chrono::Duration::seconds(period))
                || !entries
                    .iter()
                    .filter(|entry| entry.completed.is_none())
                    .map(time)
                    .is_sorted()
            {
                return false;
            }
            times[0]
        }
        [only] if timers => time(only),
        [leader, _, incoming]
            if timers
                && !skip_overlap(s)
                && !cancel_other(s)
                && !terminate_other(s)
                && incoming.attempt == 0
                && incoming.run_id.is_empty()
                && incoming.start_time.is_none()
                && !incoming.has_callback
                && incoming.completed.is_none()
                && full_slot(&starts[..2], time(incoming)) =>
        {
            time(leader)
        }
        [left, right] if skip_overlap(s) => {
            let (leader, next) = if time(left) < time(right) {
                (left, right)
            } else {
                (right, left)
            };
            let skipped = s.info.as_ref().map(|info| info.overlap_skipped);
            let intervals = match skipped {
                Some(0) if leader.completed.is_none() && next.attempt == 0 => 1,
                Some(1) if leader.completed.is_some() && next.attempt >= 0 => 2,
                _ => return false,
            };
            if leader.attempt != 1
                || leader.run_id.is_empty()
                || leader.start_time.is_none()
                || time(next) - time(leader) != chrono::Duration::seconds(period * intervals)
            {
                return false;
            }
            time(leader)
        }
        [left, right] if (time(left) - time(right)).abs() == chrono::Duration::seconds(period) => {
            time(left).min(time(right))
        }
        _ => return false,
    };
    let selected = starts.iter().filter(|start| start.attempt == 1).count() as i64;
    let Some(token) = s.conflict_token.checked_sub(selected) else {
        return false;
    };
    selected <= budget
        && state.remaining_actions == budget - selected
        && starts.iter().all(|start| {
            let fire = time(start);
            let Some(generation) = token.checked_add(i64::from(timers && fire > first)) else {
                return false;
            };
            start.actual_time.is_some()
                && start.actual_time == start.nominal_time
                && fire.timestamp() % period == 0
                && fire.timestamp_subsec_nanos() == 0
                && !start.manual
                && (-1..=1).contains(&start.attempt)
                && start.backoff_time.is_none()
                && start.overlap_policy == policy
                && active::start(s, generation, fire).is_ok_and(|expected| {
                    expected.request_id == start.request_id
                        && expected.workflow_id == start.workflow_id
                })
        })
}

pub(super) fn tracked(ctx: &Context<'_>, inv: Handle<Invoker>) -> Result<bool, ServiceError> {
    let state = ctx.data(inv)?;
    if state.buffered_starts.iter().all(manual) {
        return Ok(true);
    }
    let root = ctx
        .parent::<Scheduler, _>(inv)?
        .ok_or_else(|| ServiceError::internal("missing scheduler"))?;
    Ok(automatic(ctx.data(root)?, state))
}

pub(super) fn supported(s: &SchedulerState, i: &InvokerState) -> bool {
    s.schedule_id.starts_with("chain-buffer-")
        && super::outbound::supported(s, 3600)
        && s.schedule
            .as_ref()
            .and_then(|schedule| schedule.state.as_ref())
            .is_some_and(|state| {
                state.paused || (state.limited_actions && state.remaining_actions >= 0)
            })
        && i.cancel_workflows.is_empty()
        && i.terminate_workflows.is_empty()
        && !i.buffered_starts.is_empty()
        && i.buffered_starts.iter().all(|b| {
            manual(b)
                && b.workflow_id
                    .starts_with(&format!("{}-target-", s.schedule_id))
        })
}
pub(super) fn importable(i: &InvokerState) -> bool {
    let lone = matches!(i.buffered_starts.as_slice(), [pending] if pending.attempt == 1);
    let selected = matches!(i.buffered_starts.as_slice(), [pending, next, rest @ ..]
        if pending.attempt == 1
            && (next.attempt == 0 || (next.attempt == -1
                && next.overlap_policy == ScheduleOverlapPolicy::BufferOne as i32))
            && rest.iter().all(|start| start.attempt == 0));
    let unblocked = matches!(i.buffered_starts.as_slice(), [first, rest @ ..]
        if first.attempt == -1 && first.overlap_policy == ScheduleOverlapPolicy::BufferOne as i32
            && rest.iter().all(|start| start.attempt == 0));
    let mut requests = std::collections::HashSet::new();
    let mut workflows = std::collections::HashSet::new();
    i.buffered_starts.iter().all(|b| {
        (lone || selected || unblocked || b.attempt == 0)
            && b.run_id.is_empty()
            && b.start_time.is_none()
            && !b.has_callback
            && b.completed.is_none()
            && requests.insert(&b.request_id)
            && workflows.insert(&b.workflow_id)
    })
}
pub(super) fn schedule(
    ctx: &mut MutableContext<'_>,
    inv: Handle<Invoker>,
) -> Result<(), ServiceError> {
    ctx.add_task::<retry::Process>(
        inv,
        TaskAttributes::immediate(),
        InvokerProcessBufferTask::default(),
    )
}
/// `retry::Process` is registered, and calls this for manual starts.
pub(super) struct Process;
impl TaskHandler for Process {
    type Component = Invoker;
    type Task = InvokerProcessBufferTask;
}
impl PureTaskHandler for Process {
    fn validate(
        &self,
        ctx: &Context<'_>,
        h: Handle<Invoker>,
        _: &TaskInvocation,
        _: &InvokerProcessBufferTask,
    ) -> Result<bool, ServiceError> {
        Ok(ctx.data(h)?.buffered_starts.iter().any(|b| b.attempt == 0))
    }
    fn execute(
        &self,
        ctx: &mut MutableContext<'_>,
        h: Handle<Invoker>,
        _: &TaskAttributes,
        _: &InvokerProcessBufferTask,
    ) -> Result<(), ServiceError> {
        let invalid = || ServiceError::failed_precondition("unsupported scheduler buffer");
        let root = ctx.parent::<Scheduler, _>(h)?.ok_or_else(invalid)?;
        let charge = automatic(ctx.data(root)?, ctx.data(h)?);
        if !charge && !supported(ctx.data(root)?, ctx.data(h)?) {
            return Err(invalid());
        }
        let scheduler = ctx.data(root)?;
        let terminate = charge && terminate_other(scheduler);
        let replace = terminate || (charge && cancel_other(scheduler));
        let exhausted = charge
            && fifo(scheduler)
            && scheduler
                .schedule
                .as_ref()
                .and_then(|schedule| schedule.state.as_ref())
                .is_some_and(|state| state.remaining_actions == 0);
        let now = to_proto_timestamp(ctx.now());
        let i = ctx.data_mut(h)?;
        // Selection blocks overlap before the start RPC records a run ID.
        let mut busy = i
            .buffered_starts
            .iter()
            .any(|b| b.completed.is_none() && (b.attempt > 0 || !b.run_id.is_empty()));
        let mut deferred = false;
        let mut dispatch = false;
        let mut skipped = 0;
        i.buffered_starts.retain_mut(|b| {
            if b.completed.is_some() || b.attempt > 0 || !b.run_id.is_empty() {
                return true;
            }
            if !busy {
                if exhausted {
                    return false;
                }
                b.attempt = 1;
                busy = true;
                dispatch = true;
            } else if replace || b.overlap_policy == ScheduleOverlapPolicy::BufferAll as i32 {
                b.attempt = -1;
            } else if !deferred && b.overlap_policy == ScheduleOverlapPolicy::BufferOne as i32 {
                // Go applies the incoming trigger's policy. SKIP never consumes the slot.
                b.attempt = -1;
                deferred = true;
            } else {
                skipped += 1;
                return false;
            }
            true
        });
        i.last_processed_time = Some(now);
        if replace && !dispatch {
            let leader = replacement_pair(i).ok_or_else(invalid)?;
            let target = temporal_proto::temporal::api::common::v1::WorkflowExecution {
                workflow_id: leader.workflow_id.clone(),
                run_id: leader.run_id.clone(),
            };
            if !i.cancel_workflows.is_empty() || !i.terminate_workflows.is_empty() {
                return Err(invalid());
            }
            if terminate {
                i.terminate_workflows.push(target);
            } else {
                i.cancel_workflows.push(target);
            }
            return ctx.add_task::<Execute>(
                h,
                TaskAttributes::immediate(),
                InvokerExecuteTask::default(),
            );
        }
        let info = ctx.data_mut(root)?.info.as_mut().ok_or_else(invalid)?;
        info.overlap_skipped = info
            .overlap_skipped
            .checked_add(skipped)
            .ok_or_else(invalid)?;
        if dispatch {
            if charge {
                let scheduler = ctx.data_mut(root)?;
                let state = scheduler
                    .schedule
                    .as_mut()
                    .and_then(|v| v.state.as_mut())
                    .ok_or_else(invalid)?;
                if state.remaining_actions <= 0 {
                    return Err(invalid());
                }
                state.remaining_actions -= 1;
                scheduler.conflict_token = scheduler
                    .conflict_token
                    .checked_add(1)
                    .ok_or_else(invalid)?;
            }
            ctx.add_task::<Execute>(
                h,
                TaskAttributes::immediate(),
                InvokerExecuteTask::default(),
            )?;
        }
        Ok(())
    }
}
