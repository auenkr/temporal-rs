//! Fixed interval schedules persist deterministic
//! starts before dispatching them through the History transfer queue.
use super::{
    generator::{Generate, Generator},
    invoker::{INVOKER, Invoker},
    *,
};
use crate::task::SideEffectTaskHandler;
use temporal_common::go::strconv;
use temporal_proto::temporal::{
    api::{
        enums::v1::ScheduleOverlapPolicy,
        schedule::v1::{
            Schedule, ScheduleInfo, SchedulePolicies, ScheduleSpec, schedule_action::Action,
        },
        workflowservice::v1::StartWorkflowExecutionRequest,
    },
    server::{
        api::schedule::v1::BufferedStart,
        chasm::lib::scheduler::proto::v1::{GeneratorTask, InvokerExecuteTask},
    },
};
use temporal_schedule::with_jitter;
use uuid::Uuid;

pub(super) struct Execute;
impl TaskHandler for Execute {
    type Component = Invoker;
    type Task = InvokerExecuteTask;
}
impl SideEffectTaskHandler for Execute {
    fn validate(
        &self,
        ctx: &Context<'_>,
        h: Handle<Invoker>,
        _: &TaskInvocation,
        _: &InvokerExecuteTask,
    ) -> Result<bool, ServiceError> {
        let i = ctx.data(h)?;
        #[cfg(feature = "eval-scheduler-chain")]
        if buffer::tracked(ctx, h)? {
            return Ok(
                ((!i.cancel_workflows.is_empty() || !i.terminate_workflows.is_empty())
                    && buffer::replacement_pair(i).is_some())
                    || i.buffered_starts
                        .iter()
                        .any(|b| b.attempt > 0 && b.run_id.is_empty()),
            );
        }
        let starts = &i.buffered_starts;
        Ok((starts.len() == 1
            || starts
                .iter()
                .all(|b| waiting(b) || manual::tracked(b.overlap_policy)))
            && starts
                .iter()
                .any(|b| retry::eligible(i, b) && b.completed.is_some() == b.has_callback))
    }
}

pub fn period(schedule: &Schedule) -> Option<i64> {
    let state = schedule.state.as_ref()?;
    let policy = overlap_policy(schedule)?;
    if state.paused
        || (policy != ScheduleOverlapPolicy::AllowAll as i32
            && (state.limited_actions
                || !manual::tracked(policy)
                || cfg!(feature = "eval-scheduler-chain")))
    {
        return None;
    }
    fixed_period(schedule)
}

/// The policy of a schedule, where an unspecified one means Skip. Starts are persisted with it.
pub(super) fn overlap_policy(schedule: &Schedule) -> Option<i32> {
    Some(match schedule.policies.as_ref()?.overlap_policy {
        0 => ScheduleOverlapPolicy::Skip as i32,
        policy => policy,
    })
}

pub(super) fn fixed_period(schedule: &Schedule) -> Option<i64> {
    let state = schedule.state.as_ref()?;
    let spec = schedule.spec.as_ref()?;
    let [interval] = spec.interval.as_slice() else {
        return None;
    };
    let duration = interval.interval?;
    let window = schedule.policies.as_ref()?.catchup_window;
    let Action::StartWorkflow(target) = schedule.action.as_ref()?.action.as_ref()?;
    if (!state.limited_actions && state.remaining_actions != 0)
        || state.remaining_actions < 0
        || duration.nanos != 0
        || !(5..=86400).contains(&duration.seconds)
        || interval.phase.unwrap_or_default() != Default::default()
        || *spec
            != (ScheduleSpec {
                interval: spec.interval.clone(),
                end_time: spec.end_time,
                // SDKs always send one, also if it is zero.
                jitter: spec.jitter,
                ..Default::default()
            })
        || window.is_some_and(|w| w.nanos != 0 || w.seconds < 0)
        || *schedule.policies.as_ref()?
            != (SchedulePolicies {
                catchup_window: window,
                overlap_policy: schedule.policies.as_ref()?.overlap_policy,
                ..Default::default()
            })
        || target.workflow_id.is_empty()
        || target.workflow_type.as_ref()?.name.is_empty()
        || target.task_queue.as_ref()?.name.is_empty()
        || target.versioning_override.is_some()
    {
        return None;
    }
    Some(duration.seconds)
}

pub fn fresh(schedule: &Schedule) -> bool {
    period(schedule).is_some()
        && schedule
            .state
            .as_ref()
            .is_some_and(|v| !v.limited_actions || v.remaining_actions > 0)
}

fn invalid() -> ServiceError {
    ServiceError::failed_precondition("unsupported fixed interval schedule state")
}

pub fn close(ctx: &mut MutableContext<'_>, root: Handle<Scheduler>) -> Result<(), ServiceError> {
    let s = ctx.data(root)?;
    if s.workflow_migration.is_some() {
        return Err(ServiceError::unavailable(
            "schedule has a pending migration to workflow; please retry later",
        ));
    }
    if s.closed || s.sentinel {
        return Err(invalid());
    }
    let schedule = s.schedule.as_ref().ok_or_else(invalid)?;
    // A paused migration can be closed without enabling its spec for dispatch.
    let paused = schedule.state.as_ref().is_some_and(|state| state.paused)
        && schedule.spec.is_some()
        && schedule.action.as_ref().is_some_and(|a| a.action.is_some())
        && s.info
            .as_ref()
            .is_some_and(|info| info.running_workflows.is_empty() && info.buffer_size == 0);
    if !paused {
        period(schedule).ok_or_else(invalid)?;
    }
    let invoker = ctx.component(root, INVOKER)?.ok_or_else(invalid)?;
    let i = ctx.data(invoker)?;
    // Go closes at any time. The starts stay as they are, no task runs them anymore, and only the
    // completion of a started one is still recorded. Grants need an owner that is not closed.
    if (cfg!(feature = "eval-scheduler-chain") && !i.buffered_starts.is_empty())
        || !i.cancel_workflows.is_empty()
        || !i.terminate_workflows.is_empty()
    {
        return Err(invalid());
    }
    ctx.data_mut(root)?.closed = true;
    Ok(())
}

fn boundary(after: i64, period: i64) -> Result<chrono::DateTime<chrono::Utc>, ServiceError> {
    let seconds = after
        .div_euclid(period)
        .checked_add(1)
        .and_then(|n| n.checked_mul(period))
        .ok_or_else(invalid)?;
    chrono::DateTime::from_timestamp(seconds, 0).ok_or_else(invalid)
}

fn updated(info: &ScheduleInfo) -> Option<prost_types::Timestamp> {
    info.update_time.filter(|t| t.seconds > 0)
}

/// When the action of a boundary runs. Go derives the jitter from the schedule and the boundary
/// alone, so that every owner finds the same time again.
pub(super) fn jittered(
    s: &SchedulerState,
    nominal: chrono::DateTime<chrono::Utc>,
) -> Result<chrono::DateTime<chrono::Utc>, ServiceError> {
    let spec = s.schedule.as_ref().and_then(|v| v.spec.as_ref());
    let spec = spec.ok_or_else(invalid)?;
    if from_proto_duration(spec.jitter.as_ref()) <= Duration::ZERO {
        return Ok(nominal);
    }
    let [interval] = spec.interval.as_slice() else {
        return Err(invalid());
    };
    let seconds = nominal.timestamp();
    let period = interval.interval.ok_or_else(invalid)?.seconds;
    let following = seconds.checked_add(period).ok_or_else(invalid)?;
    let seed = format!("{}-{}", s.namespace_id, s.schedule_id);
    with_jitter(&seed, seconds, spec.jitter.as_ref(), Some(following)).ok_or_else(invalid)
}

/// The boundary and time of an automatic start, if the schedule can have such a start.
fn automatic_times(
    s: &SchedulerState,
    b: &BufferedStart,
    period: i64,
) -> Option<(chrono::DateTime<chrono::Utc>, chrono::DateTime<chrono::Utc>)> {
    let nominal = b.nominal_time?;
    if nominal.nanos != 0 || nominal.seconds.rem_euclid(period) != 0 {
        return None;
    }
    let nominal = from_proto_timestamp(Some(&nominal));
    let fire = jittered(s, nominal).ok()?;
    (b.actual_time == Some(to_proto_timestamp(fire))).then_some((nominal, fire))
}

// The first boundary for a generator without a mark. The action count advances
// only after a durable start acknowledgement, and never for a dropped start.
fn next_fire(
    s: &SchedulerState,
    period: i64,
) -> Result<chrono::DateTime<chrono::Utc>, ServiceError> {
    let info = s.info.as_ref().ok_or_else(invalid)?;
    let created = info.create_time.ok_or_else(invalid)?;
    if info.missed_catchup_window < 0 {
        return Err(invalid());
    }
    let seconds = created
        .seconds
        .div_euclid(period)
        .checked_add(info.action_count)
        .and_then(|n| n.checked_add(info.missed_catchup_window))
        .and_then(|n| n.checked_add(1))
        .and_then(|n| n.checked_mul(period))
        .ok_or_else(invalid)?;
    chrono::DateTime::from_timestamp(seconds, 0).ok_or_else(invalid)
}

pub(super) fn upcoming(
    s: &SchedulerState,
    period: i64,
    now: chrono::DateTime<chrono::Utc>,
    mark: Option<prost_types::Timestamp>,
) -> Result<Vec<prost_types::Timestamp>, ServiceError> {
    let state = s
        .schedule
        .as_ref()
        .and_then(|v| v.state.as_ref())
        .ok_or_else(invalid)?;
    // As in Go, an action whose boundary is over but whose jitter is not is no longer shown.
    let info = s.info.as_ref().ok_or_else(invalid)?;
    let after = [updated(info), mark]
        .into_iter()
        .flatten()
        .map(|t| t.seconds)
        .fold(now.timestamp(), i64::max);
    let first = boundary(after, period)?;
    let count = if state.limited_actions {
        state.remaining_actions.min(10)
    } else {
        10
    };
    let end = s
        .schedule
        .as_ref()
        .and_then(|sch| sch.spec.as_ref())
        .and_then(|spec| spec.end_time);
    (0..count)
        .map(|n| first + chrono::Duration::seconds(n * period))
        .take_while(|time| end.is_none_or(|e| time.timestamp() <= e.seconds))
        .map(|time| jittered(s, time).map(to_proto_timestamp))
        .collect()
}

pub(super) fn start(
    s: &SchedulerState,
    start_token: i64,
    nominal: chrono::DateTime<chrono::Utc>,
) -> Result<BufferedStart, ServiceError> {
    buffered_start(s, start_token, nominal, jittered(s, nominal)?, None)
}

pub(super) fn buffered_start(
    s: &SchedulerState,
    start_token: i64,
    nominal: chrono::DateTime<chrono::Utc>,
    fire: chrono::DateTime<chrono::Utc>,
    backfill_id: Option<Uuid>,
) -> Result<BufferedStart, ServiceError> {
    let source = backfill_id.map_or_else(|| "auto".to_owned(), |id| id.to_string());
    let Action::StartWorkflow(target) = s
        .schedule
        .as_ref()
        .and_then(|v| v.action.as_ref())
        .and_then(|v| v.action.as_ref())
        .ok_or_else(invalid)?;
    let key = format!(
        "{}-{}-{}-{}-{}",
        strconv::quote(&s.namespace_id),
        strconv::quote(&s.schedule_id),
        start_token,
        nominal.timestamp_millis(),
        fire.timestamp_millis()
    );
    let at = Some(to_proto_timestamp(fire));
    Ok(BufferedStart {
        nominal_time: Some(to_proto_timestamp(nominal)),
        actual_time: at,
        desired_time: at,
        manual: backfill_id.is_some(),
        request_id: format!(
            "sched-{source}-{}",
            Uuid::new_v5(&Uuid::nil(), key.as_bytes())
        ),
        workflow_id: format!(
            "{}-{}",
            target.workflow_id,
            nominal.format("%Y-%m-%dT%H:%M:%SZ")
        ),
        overlap_policy: ScheduleOverlapPolicy::AllowAll as i32,
        attempt: 1,
        ..Default::default()
    })
}

// The token of the next start or, for `pending`, the latest one that the pending start can have.
// Before any update only a finite budget advances it, also for an action whose start was dropped.
fn token(s: &SchedulerState, pending: bool) -> Result<i64, ServiceError> {
    let state = s
        .schedule
        .as_ref()
        .and_then(|v| v.state.as_ref())
        .ok_or_else(invalid)?;
    let info = s.info.as_ref().ok_or_else(invalid)?;
    let token = s
        .conflict_token
        .checked_sub(i64::from(pending && state.limited_actions))
        .ok_or_else(invalid)?;
    let valid = if updated(info).is_some() {
        token > 0
    } else if state.limited_actions {
        token > info.action_count
    } else {
        token == 1
    };
    if info.action_count < 0 || !valid {
        return Err(invalid());
    }
    Ok(token)
}

/// `catchupWindow` of `spec_processor.go`. Unlike the V1 workflow, which raises zero and negative
/// windows to the minimum, only a positive window below the minimum is raised here.
/// The default is not raised.
pub(super) fn catchup_window(policy: &SchedulePolicies, tweakables: Tweakables) -> Duration {
    match from_proto_duration(policy.catchup_window.as_ref()) {
        window if window <= Duration::ZERO => tweakables.default_catchup_window,
        window => window.max(tweakables.min_catchup_window),
    }
}

const SECOND: i128 = 1_000_000_000;

fn nanos(t: chrono::DateTime<chrono::Utc>) -> i128 {
    i128::from(t.timestamp()) * SECOND + i128::from(t.timestamp_subsec_nanos())
}

/// The first whole second that is not missed, without a jitter. Go drops what is due and older
/// than the window. The configured default and minimum can have fractions or be negative.
fn cutoff(now: chrono::DateTime<chrono::Utc>, window: Duration) -> i64 {
    let oldest = nanos(now) - i128::from(window.as_nanos());
    let seconds = -(-oldest).div_euclid(SECOND);
    seconds.min(i128::from(now.timestamp()) + 1) as i64
}

pub(super) fn generate(
    ctx: &mut MutableContext<'_>,
    root: Handle<Scheduler>,
    g: Handle<Generator>,
    inv: Handle<Invoker>,
) -> Result<(), ServiceError> {
    // Ends the timer of this task, whether or not an action is due.
    let now = ctx.now();
    ctx.data_mut(g)?.last_processed_task_time = Some(to_proto_timestamp(now));
    let s = ctx.data(root)?;
    let schedule = s.schedule.as_ref().ok_or_else(invalid)?;
    let period = period(schedule).ok_or_else(invalid)?;
    if s.closed || s.sentinel || s.workflow_migration.is_some() {
        return Err(invalid());
    }
    if !fresh(schedule) {
        return Ok(());
    }
    let count = s.info.as_ref().ok_or_else(invalid)?.action_count;
    let limited = schedule.state.as_ref().ok_or_else(invalid)?.limited_actions;
    let waiting = pending(&ctx.as_context(), root)?.len() as i64;
    // All starts of one run have the same token, as in Go.
    let token = token(s, false)?;
    let updated = updated(s.info.as_ref().ok_or_else(invalid)?);
    let first = match (ctx.data(g)?.last_processed_time, updated) {
        (Some(mark), Some(updated)) => boundary(mark.seconds.max(updated.seconds), period)?,
        (Some(mark), None) => boundary(mark.seconds, period)?,
        (None, Some(_)) => return Err(invalid()),
        (None, None) => next_fire(s, period)?,
    }
    .timestamp();
    // This path only supports integral UTC boundaries. The number of them before a second:
    let before = |second: i64| {
        second
            .saturating_sub(first)
            .max(0)
            .saturating_add(period - 1)
            / period
    };
    let at = |n: i64| {
        n.checked_mul(period)
            .and_then(|seconds| seconds.checked_add(first))
            .and_then(|seconds| chrono::DateTime::from_timestamp(seconds, 0))
            .ok_or_else(invalid)
    };
    // The jitter never reaches the following boundary, so the actions keep their order.
    let fires = |n: i64| jittered(s, at(n)?);
    let policy = schedule.policies.as_ref().ok_or_else(invalid)?;
    let overlap = overlap_policy(schedule).ok_or_else(invalid)?;
    let tweakables = ctx.scheduler_tweakables();
    let end = schedule
        .spec
        .as_ref()
        .and_then(|spec| spec.end_time)
        .map_or(i64::MAX, |t| t.seconds);
    let mut due = before(now.timestamp().min(end).saturating_add(1));
    if due > 0 && fires(due - 1)? > now {
        due -= 1;
    }
    let window = catchup_window(policy, tweakables);
    let mut missed = before(cutoff(now, window)).min(due);
    // The jitter can have brought the last one back into the window.
    if missed > 0 && nanos(now) - nanos(fires(missed - 1)?) <= i128::from(window.as_nanos()) {
        missed -= 1;
    }
    // Go buffers what is due while earlier starts wait for their next attempt, so that their
    // delay does not use up the catch-up window. What does not fit is dropped.
    let room = match tweakables.max_buffer_size {
        size if size > 0 => (size - waiting).max(0),
        _ => i64::MAX,
    };
    let buffered = (due - missed).min(room);
    let dropped = due - missed - buffered;
    // Go drops the starts beyond the remaining actions when it readies them.
    let taken = if limited {
        let state = schedule.state.as_ref().ok_or_else(invalid)?;
        buffered.min(state.remaining_actions)
    } else {
        buffered
    };
    let starts = (missed..missed + taken)
        .map(|n| {
            let mut b = start(s, token, at(n)?)?;
            if manual::tracked(overlap) {
                b.overlap_policy = overlap;
                b.attempt = 0;
                b.desired_time = None;
            }
            Ok::<_, ServiceError>(b)
        })
        .collect::<Result<Vec<_>, _>>()?;
    let next = at(due)?;
    let wakeup = jittered(s, next)?;
    let mark = if due > 0 {
        Some(to_proto_timestamp(fires(due - 1)?))
    } else if !tweakables.generator_jitter_fix {
        // Go then loses an action if this runs between its boundary and its time.
        let mark = from_proto_timestamp(ctx.data(g)?.last_processed_time.as_ref());
        Some(to_proto_timestamp(now.max(mark)))
    } else if count == 0 && ctx.data(g)?.last_processed_time.is_none() {
        s.info.as_ref().ok_or_else(invalid)?.create_time
    } else {
        ctx.data(g)?.last_processed_time
    };

    let s = ctx.data_mut(root)?;
    let info = s.info.as_mut().ok_or_else(invalid)?;
    let add = |count: i64, more: i64| count.checked_add(more).ok_or_else(invalid);
    info.missed_catchup_window = add(info.missed_catchup_window, missed)?;
    info.buffer_dropped = add(info.buffer_dropped, dropped)?;
    if limited {
        s.conflict_token = add(s.conflict_token, taken)?;
        s.schedule
            .as_mut()
            .and_then(|v| v.state.as_mut())
            .ok_or_else(invalid)?
            .remaining_actions -= taken;
    }
    let more = next.timestamp() <= end && s.schedule.as_ref().is_some_and(fresh);
    let future = upcoming(ctx.data(root)?, period, now, mark)?;
    let generator = ctx.data_mut(g)?;
    generator.last_processed_time = mark;
    generator.future_action_times = future;
    if !starts.is_empty() {
        let i = ctx.data_mut(inv)?;
        i.last_processed_time = Some(to_proto_timestamp(now));
        i.buffered_starts.extend(starts);
        manual::select(ctx, root, inv)?;
        retry::add_tasks(ctx, inv)?;
    }
    if more {
        ctx.add_task::<Generate>(g, TaskAttributes::at(wakeup), GeneratorTask::default())?;
    }
    Ok(())
}

/// A start that has no result yet.
fn waiting(b: &BufferedStart) -> bool {
    b.attempt > 0
        && b.run_id.is_empty()
        && b.start_time.is_none()
        && b.completed.is_none()
        && !b.has_callback
        && b.overlap_policy == ScheduleOverlapPolicy::AllowAll as i32
}

/// The starts without a result. Go may have buffered them, and may have tried them before.
/// Automatic actions must follow the generator watermark. Manual actions can
/// precede creation and must match the configured target and backfill ID format.
pub(super) fn pending<'a>(
    ctx: &Context<'a>,
    root: Handle<Scheduler>,
) -> Result<&'a [BufferedStart], ServiceError> {
    let s = ctx.data(root)?;
    let schedule = s.schedule.as_ref().ok_or_else(invalid)?;
    let interval = fixed_period(schedule).ok_or_else(invalid)?;
    let automatic = period(schedule).is_some();
    let (generator, i) = super::listing::components(ctx, root)?;
    let info = s.info.as_ref().ok_or_else(invalid)?;
    let supported = |b: &BufferedStart| {
        if manual::tracked(b.overlap_policy) {
            return tracked_identity(s, b)
                && (b.manual
                    || b.actual_time.is_some_and(|t| {
                        from_proto_timestamp(Some(&t))
                            <= from_proto_timestamp(generator.last_processed_time.as_ref())
                    }))
                && if b.run_id.is_empty() {
                    b.attempt >= -1
                        && b.start_time.is_none()
                        && !b.has_callback
                        && b.completed.is_none()
                } else {
                    b.attempt > 0 && b.start_time.is_some() && b.has_callback
                };
        }
        if b.manual {
            return waiting(b) && manual::valid(s, b);
        }
        let (Some((nominal, fire)), Some(created)) =
            (automatic_times(s, b, interval), info.create_time)
        else {
            return false;
        };
        // Go leaves the desired time empty.
        automatic
            && waiting(b)
            && nominal > from_proto_timestamp(Some(&created))
            && updated(info).is_none_or(|t| nominal > from_proto_timestamp(Some(&t)))
            && fire <= from_proto_timestamp(generator.last_processed_time.as_ref())
            && b.desired_time.is_none_or(|t| b.actual_time == Some(t))
    };
    if s.closed
        || s.sentinel
        || s.workflow_migration.is_some()
        || s.namespace_id != ctx.execution_key().namespace_id
        || s.schedule_id != ctx.execution_key().business_id
        || !i.cancel_workflows.is_empty()
        || !i.terminate_workflows.is_empty()
        || i.buffered_starts
            .iter()
            .filter(|b| manual::tracked(b.overlap_policy) && b.attempt > 0 && b.completed.is_none())
            .count()
            > 1
        || !i.buffered_starts.iter().all(supported)
    {
        return Err(invalid());
    }
    Ok(&i.buffered_starts)
}

/// The requests of the starts that are ready, as many as Go sends in one task.
pub fn requests(
    ctx: &Context<'_>,
    root: Handle<Scheduler>,
) -> Result<Vec<StartWorkflowExecutionRequest>, ServiceError> {
    let starts = pending(ctx, root)?;
    let (_, i) = super::listing::components(ctx, root)?;
    let limit = match ctx.scheduler_tweakables().max_actions_per_execution {
        limit if limit > 0 => limit as usize,
        _ => Tweakables::default().max_actions_per_execution as usize,
    };
    let ready = starts.iter().filter(|b| retry::eligible(i, b)).take(limit);
    ready.map(|b| dispatch_request(ctx, root, b)).collect()
}

pub(super) fn dispatch_request(
    ctx: &Context<'_>,
    root: Handle<Scheduler>,
    b: &BufferedStart,
) -> Result<StartWorkflowExecutionRequest, ServiceError> {
    let s = ctx.data(root)?;
    if !manual::tracked(b.overlap_policy) {
        return request(s, b);
    }
    tracked_request(
        s,
        b,
        ctx.execution_key(),
        ctx.data_field(root, completion::LAST)?,
    )
}

fn tracked_identity(s: &SchedulerState, b: &BufferedStart) -> bool {
    let Some(schedule) = s.schedule.as_ref() else {
        return false;
    };
    if b.manual {
        return schedule.state.as_ref().is_some_and(|v| v.paused) && manual::valid(s, b);
    }
    let (Some((nominal, _)), Some(created)) = (
        fixed_period(schedule).and_then(|period| automatic_times(s, b, period)),
        s.info.as_ref().and_then(|v| v.create_time),
    ) else {
        return false;
    };
    if nominal.timestamp() <= created.seconds
        || schedule
            .spec
            .as_ref()
            .and_then(|spec| spec.end_time)
            .is_some_and(|end| nominal.timestamp() > end.seconds)
        || overlap_policy(schedule) != Some(b.overlap_policy)
        || schedule.state.as_ref().is_none_or(|v| v.limited_actions)
    {
        return false;
    }
    // A pause advances the conflict token without replacing deferred actions.
    b.request_id
        .strip_prefix("sched-auto-")
        .is_some_and(|v| Uuid::parse_str(v).is_ok())
        && start(s, s.conflict_token, nominal).is_ok_and(|v| v.workflow_id == b.workflow_id)
}

pub fn tracked_request(
    s: &SchedulerState,
    b: &BufferedStart,
    key: &crate::component_ref::ExecutionKey,
    last: Option<
        &temporal_proto::temporal::server::chasm::lib::scheduler::proto::v1::LastCompletionResult,
    >,
) -> Result<StartWorkflowExecutionRequest, ServiceError> {
    if !manual::tracked(b.overlap_policy)
        || !tracked_identity(s, b)
        || b.attempt <= 0
        || !b.run_id.is_empty()
        || b.completed.is_some()
        || b.has_callback
        || b.start_time.is_some()
        || s.closed
        || s.sentinel
        || s.workflow_migration.is_some()
        || s.namespace_id != key.namespace_id
        || s.schedule_id != key.business_id
        || key.run_id.is_empty()
    {
        return Err(invalid());
    }
    let reference = crate::component_ref::ComponentRef::root(key.clone(), archetype());
    let mut r = start_request(s, b, reference.serialize())
        .map_err(|e| ServiceError::internal(e.to_string()))?;
    if b.manual {
        r.workflow_id_reuse_policy =
            temporal_proto::temporal::api::enums::v1::WorkflowIdReusePolicy::AllowDuplicate as i32;
    }
    if let Some(last) = last {
        r.last_completion_result = last
            .success
            .clone()
            .filter(|p| p != &Default::default())
            .map(|p| temporal_proto::temporal::api::common::v1::Payloads { payloads: vec![p] });
        r.continued_failure = last.failure.clone();
    }
    Ok(r)
}

/// The request of a pending start, whose ID must be one that this schedule can have.
pub(super) fn request(
    s: &SchedulerState,
    b: &BufferedStart,
) -> Result<StartWorkflowExecutionRequest, ServiceError> {
    if b.manual {
        if !waiting(b) || !manual::valid(s, b) {
            return Err(invalid());
        }
        return start_request(s, b, Vec::new()).map_err(|e| ServiceError::internal(e.to_string()));
    }
    // Each limited action advances the token. A start keeps the one from when it was buffered,
    // while others of the same run and of later ones are taken.
    const OTHERS: i64 = 2000;
    let schedule = s.schedule.as_ref().ok_or_else(invalid)?;
    let limited = schedule.state.as_ref().ok_or_else(invalid)?.limited_actions;
    let latest = token(s, true)?;
    let others = if limited { OTHERS } else { 0 };
    let nominal = from_proto_timestamp(b.nominal_time.as_ref());
    for token in ((latest - others).max(1)..=latest).rev() {
        let expected = BufferedStart {
            desired_time: b.desired_time,
            attempt: b.attempt,
            backoff_time: b.backoff_time,
            ..start(s, token, nominal)?
        };
        if *b == expected {
            return start_request(s, b, Vec::new())
                .map_err(|e| ServiceError::internal(e.to_string()));
        }
    }
    Err(invalid())
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;
    use crate::{
        component_ref::ComponentRef,
        context::Intent,
        live::{Tree, tests::Backend},
        registry::Registry,
    };
    use prost::Message;
    use std::{fs, sync::Arc};
    use temporal_proto::temporal::{
        api::{
            common::v1::WorkflowType,
            schedule::v1::{IntervalSpec, ScheduleAction, ScheduleState},
            taskqueue::v1::TaskQueue,
            workflow::v1::NewWorkflowExecutionInfo,
        },
        server::chasm::lib::scheduler::proto::v1::{GeneratorState, InvokerState},
    };

    pub fn tweakables(data: &mut &[u8]) -> Tweakables {
        let mut next = || {
            let window = prost_types::Duration::decode_length_delimited(&mut *data).unwrap();
            from_proto_duration(Some(&window))
        };
        Tweakables {
            default_catchup_window: next(),
            min_catchup_window: next(),
            ..Default::default()
        }
    }

    fn every_seven_seconds(
        policies: SchedulePolicies,
        create_time: Option<prost_types::Timestamp>,
    ) -> SchedulerState {
        SchedulerState {
            namespace_id: "namespace".into(),
            schedule_id: "business".into(),
            schedule: Some(Schedule {
                spec: Some(ScheduleSpec {
                    interval: vec![IntervalSpec {
                        interval: Some(to_proto_duration(Duration::from_secs(7))),
                        ..Default::default()
                    }],
                    ..Default::default()
                }),
                action: Some(ScheduleAction {
                    action: Some(Action::StartWorkflow(NewWorkflowExecutionInfo {
                        workflow_id: "target".into(),
                        workflow_type: Some(WorkflowType {
                            name: "type".into(),
                        }),
                        task_queue: Some(TaskQueue {
                            name: "queue".into(),
                            ..Default::default()
                        }),
                        ..Default::default()
                    })),
                }),
                policies: Some(policies),
                state: Some(ScheduleState::default()),
            }),
            info: Some(ScheduleInfo {
                create_time,
                ..Default::default()
            }),
            conflict_token: 1,
            ..Default::default()
        }
    }

    /// The configured default and minimum, persisted policies, the time, and what Go's
    /// `ProcessTimeRange` makes of them: the creation time, the missed actions, the number of
    /// starts, and the time of the first one or of the next wakeup.
    #[test]
    #[ignore = "requires Go scheduler catch-up fixtures"]
    fn generator_misses_the_same_actions_as_go() {
        let data = fs::read(format!("{}.catchup", std::env::var("CHASM_IDS").unwrap())).unwrap();
        let mut data = data.as_slice();
        let mut registry = Registry::default();
        registry.register(library()).unwrap();
        let registry = Arc::new(registry);
        let mut backend = Backend::new(false);
        let mut rows = 0;
        while !data.is_empty() {
            backend.scheduler = tweakables(&mut data);
            let policies = SchedulePolicies::decode_length_delimited(&mut data).unwrap();
            let now = prost_types::Timestamp::decode_length_delimited(&mut data).unwrap();
            let expected = ScheduleInfo::decode_length_delimited(&mut data).unwrap();
            backend.now = from_proto_timestamp(Some(&now));
            let row = format!("{:?} {policies:?} at {now:?}", backend.scheduler);
            let state = every_seven_seconds(policies, expected.create_time);
            let mut tree = Tree::create::<Scheduler>(registry.clone(), &backend, state).unwrap();
            let actual = tree
                .update::<Scheduler, _>(
                    &mut backend,
                    &ComponentRef::default(),
                    Intent::Progress,
                    |ctx, root| {
                        let inv = ctx.set_component(root, INVOKER, InvokerState::default())?;
                        let g = ctx.set_component(
                            root,
                            ComponentField::<Generator>::new("Generator"),
                            GeneratorState::default(),
                        )?;
                        generate(ctx, root, g, inv)?;
                        let info = ctx.data(root)?.info.clone().unwrap();
                        let starts = &ctx.data(inv)?.buffered_starts;
                        let next = match starts.first() {
                            Some(start) => start.actual_time,
                            None => ctx.data(g)?.future_action_times.first().copied(),
                        };
                        Ok(ScheduleInfo {
                            action_count: starts.len() as i64,
                            future_action_times: next.into_iter().collect(),
                            ..info
                        })
                    },
                )
                .unwrap();
            assert_eq!(actual, expected, "{row}");
            rows += 1;
        }
        assert_eq!(rows, 4100);
    }

    /// Go's `startWorkflowDeadline` applies when `ProcessBuffer` readies a start, which is never
    /// persisted before that in a schedule that is dispatched here. A start with an attempt does not
    /// expire, however late it is, so the persisted one must still produce its request.
    #[test]
    #[ignore = "requires Go scheduler deadline fixtures"]
    fn a_ready_start_does_not_expire_as_in_go() {
        let data = fs::read(format!("{}.deadline", std::env::var("CHASM_IDS").unwrap())).unwrap();
        let mut data = data.as_slice();
        let mut registry = Registry::default();
        registry.register(library()).unwrap();
        let registry = Arc::new(registry);
        let mut backend = Backend::new(false);
        let (mut rows, mut expired) = (0, 0);
        while !data.is_empty() {
            let configured = tweakables(&mut data);
            let policies = SchedulePolicies::decode_length_delimited(&mut data).unwrap();
            let now = prost_types::Timestamp::decode_length_delimited(&mut data).unwrap();
            let now = from_proto_timestamp(Some(&now));
            let start = BufferedStart::decode_length_delimited(&mut data).unwrap();
            let after = InvokerState::decode_length_delimited(&mut data).unwrap();
            let info = ScheduleInfo::decode_length_delimited(&mut data).unwrap();
            let row = format!("{configured:?} {policies:?} at {now}: {start:?}");

            // Buffer the start in time and dispatch it later.
            let fire = from_proto_timestamp(start.actual_time.as_ref());
            backend.scheduler = Tweakables::default();
            backend.now = fire;
            let created = to_proto_timestamp(fire - chrono::Duration::seconds(7));
            let state = every_seven_seconds(policies, Some(created));
            let mut tree = Tree::create::<Scheduler>(registry.clone(), &backend, state).unwrap();
            tree.update::<Scheduler, _>(
                &mut backend,
                &ComponentRef::default(),
                Intent::Progress,
                |ctx, root| {
                    let inv = ctx.set_component(root, INVOKER, InvokerState::default())?;
                    let g = ctx.set_component(
                        root,
                        ComponentField::<Generator>::new("Generator"),
                        GeneratorState::default(),
                    )?;
                    generate(ctx, root, g, inv)?;
                    ctx.data_mut(inv)?.buffered_starts[0].attempt = start.attempt;
                    Ok(())
                },
            )
            .unwrap();
            let nodes = tree.close(&mut backend, None).unwrap().updated;
            backend.commit();
            backend.scheduler = configured;
            backend.now = now;
            let tree = Tree::load(registry.clone(), &backend, nodes).unwrap();
            let (starts, valid, request) = tree
                .read::<Scheduler, _>(&backend, &ComponentRef::default(), |ctx, root| {
                    let inv = ctx.component(root, INVOKER)?.unwrap();
                    let valid = Execute.validate(
                        ctx,
                        inv,
                        &TaskInvocation::default(),
                        &InvokerExecuteTask::default(),
                    )?;
                    let starts = ctx.data(inv)?.buffered_starts.clone();
                    Ok((starts, valid, requests(ctx, root)))
                })
                .unwrap();
            assert_eq!(starts.as_slice(), std::slice::from_ref(&start), "{row}");

            if start.attempt > 0 {
                assert_eq!(after.buffered_starts, starts, "{row}");
                assert_eq!(info.missed_catchup_window, 0, "{row}");
                assert!(valid, "{row}");
                assert_eq!(request.unwrap()[0].request_id, start.request_id, "{row}");
            } else {
                // The only starts that expire in Go. They are refused here, and never sent.
                let window = catchup_window(&policies, configured).max(Duration::from_secs(5));
                let late = now > temporal_common::clock::add(fire, window);
                assert_eq!(after.buffered_starts.is_empty(), late, "{row}");
                assert_eq!(info.missed_catchup_window, i64::from(late), "{row}");
                assert!(!valid && request.is_err(), "{row}");
                expired += usize::from(late);
            }
            rows += 1;
        }
        assert_eq!(rows, 2025);
        assert!(expired > 0);
    }

    /// A schedule that skips overlaps keeps its last starts, also completed ones.
    #[cfg(not(feature = "eval-scheduler-chain"))]
    #[test]
    fn closes_with_starts_and_records_a_late_completion() {
        use temporal_proto::temporal::server::api::{
            persistence::v1::{ChasmNexusCompletion, chasm_nexus_completion::Outcome},
            schedule::v1::CompletedResult,
        };
        let mut registry = Registry::default();
        registry.register(library()).unwrap();
        let registry = Arc::new(registry);
        for stage in ["waiting", "started", "completed"] {
            let mut backend = Backend::new(false);
            let fire = chrono::DateTime::from_timestamp(1_700_000_001, 0).unwrap();
            assert_eq!(fire.timestamp() % 7, 0);
            backend.now = fire;
            let created = to_proto_timestamp(fire - chrono::Duration::seconds(7));
            let state = every_seven_seconds(SchedulePolicies::default(), Some(created));
            let mut tree = Tree::create::<Scheduler>(registry.clone(), &backend, state).unwrap();
            let reference = ComponentRef::default();
            tree.update::<Scheduler, _>(&mut backend, &reference, Intent::Progress, |ctx, root| {
                let inv = ctx.set_component(root, INVOKER, InvokerState::default())?;
                let g = ctx.set_component(
                    root,
                    ComponentField::<Generator>::new("Generator"),
                    GeneratorState::default(),
                )?;
                ctx.set_data(root, completion::LAST, Default::default())?;
                generate(ctx, root, g, inv)?;
                let [start] = ctx.data_mut(inv)?.buffered_starts.as_mut_slice() else {
                    panic!("one start expected");
                };
                if stage != "waiting" {
                    start.attempt = 1;
                    start.run_id = "run".into();
                    start.start_time = Some(to_proto_timestamp(fire));
                    start.has_callback = true;
                }
                if stage == "completed" {
                    start.completed = Some(CompletedResult::default());
                }
                Ok(())
            })
            .unwrap();
            let mut nodes = tree.close(&mut backend, None).unwrap().updated;
            backend.commit();

            let mut tree = Tree::load(registry.clone(), &backend, nodes.clone()).unwrap();
            let id = tree
                .update::<Scheduler, _>(&mut backend, &reference, Intent::Progress, |ctx, root| {
                    close(ctx, root)?;
                    assert!(close(ctx, root).is_err());
                    let inv = ctx.component(root, INVOKER)?.unwrap();
                    Ok(ctx.data(inv)?.buffered_starts[0].request_id.clone())
                })
                .unwrap();
            nodes.extend(tree.close(&mut backend, None).unwrap().updated);
            backend.commit();

            let mut tree = Tree::load(registry.clone(), &backend, nodes).unwrap();
            let completion = ChasmNexusCompletion {
                request_id: id,
                outcome: Some(Outcome::Success(Default::default())),
                ..Default::default()
            };
            let (recorded, completed) = tree
                .update::<Scheduler, _>(&mut backend, &reference, Intent::Progress, |ctx, root| {
                    assert!(ctx.data(root)?.closed);
                    assert!(requests(&ctx.as_context(), root).is_err());
                    let recorded = handle_completion(ctx, root, completion);
                    let inv = ctx.component(root, INVOKER)?.unwrap();
                    Ok((
                        recorded,
                        ctx.data(inv)?.buffered_starts[0].completed.is_some(),
                    ))
                })
                .unwrap();
            match stage {
                "waiting" => assert!(recorded.is_err() && !completed),
                "started" => assert!(recorded.unwrap() && completed),
                _ => assert!(!recorded.unwrap() && completed),
            }
        }
    }
}
