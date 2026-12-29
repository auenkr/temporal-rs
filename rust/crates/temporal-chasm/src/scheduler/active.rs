//! Fixed ALLOW_ALL schedules have no completion callback. Persist a single
//! deterministic start before dispatching it through the History transfer queue.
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
        if i.buffered_starts.iter().all(buffer::manual) {
            return Ok(i
                .buffered_starts
                .iter()
                .any(|b| b.attempt > 0 && b.run_id.is_empty()));
        }
        Ok(
            matches!(i.buffered_starts.as_slice(), [b] if retry::eligible(i, b) && b.completed.is_some() == b.has_callback),
        )
    }
}

pub fn period(schedule: &Schedule) -> Option<i64> {
    let state = schedule.state.as_ref()?;
    let spec = schedule.spec.as_ref()?;
    let [interval] = spec.interval.as_slice() else {
        return None;
    };
    let duration = interval.interval?;
    let window = schedule.policies.as_ref()?.catchup_window;
    let Action::StartWorkflow(target) = schedule.action.as_ref()?.action.as_ref()?;
    if state.paused
        || (!state.limited_actions && state.remaining_actions != 0)
        || state.remaining_actions < 0
        || duration.nanos != 0
        || !(5..=86400).contains(&duration.seconds)
        || interval.phase.unwrap_or_default() != Default::default()
        || *spec
            != (ScheduleSpec {
                interval: spec.interval.clone(),
                ..Default::default()
            })
        || window.is_some_and(|w| w.nanos != 0 || w.seconds < 0)
        || *schedule.policies.as_ref()?
            != (SchedulePolicies {
                catchup_window: window,
                overlap_policy: ScheduleOverlapPolicy::AllowAll as i32,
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
    if !i.buffered_starts.is_empty()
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

// The first boundary for a generator without a mark. The action count advances
// only after a durable start acknowledgement, and never for a dropped start.
fn next_fire(
    s: &SchedulerState,
    period: i64,
) -> Result<chrono::DateTime<chrono::Utc>, ServiceError> {
    let info = s.info.as_ref().ok_or_else(invalid)?;
    let created = info.create_time.ok_or_else(invalid)?;
    if let Some(updated) = updated(info) {
        // Counts include earlier specs. Use the update and most recent scheduled
        // action as the lower bound for the current spec.
        let after = info
            .recent_actions
            .iter()
            .filter_map(|a| a.schedule_time)
            .map(|t| t.seconds)
            .fold(updated.seconds, i64::max);
        return boundary(after, period);
    }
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
) -> Result<Vec<prost_types::Timestamp>, ServiceError> {
    let state = s
        .schedule
        .as_ref()
        .and_then(|v| v.state.as_ref())
        .ok_or_else(invalid)?;
    // A pending transfer has consumed its slot but is not in action_count yet.
    let first = next_fire(s, period)?.max(
        chrono::DateTime::from_timestamp((now.timestamp().div_euclid(period) + 1) * period, 0)
            .ok_or_else(invalid)?,
    );
    let count = if state.limited_actions {
        state.remaining_actions.min(10)
    } else {
        10
    };
    Ok((0..count)
        .map(|n| to_proto_timestamp(first + chrono::Duration::seconds(n * period)))
        .collect())
}

fn start(
    s: &SchedulerState,
    start_token: i64,
    fire: chrono::DateTime<chrono::Utc>,
) -> Result<BufferedStart, ServiceError> {
    let Action::StartWorkflow(target) = s
        .schedule
        .as_ref()
        .and_then(|v| v.action.as_ref())
        .and_then(|v| v.action.as_ref())
        .ok_or_else(invalid)?;
    let ms = fire.timestamp_millis();
    let key = format!(
        "{}-{}-{}-{ms}-{ms}",
        strconv::quote(&s.namespace_id),
        strconv::quote(&s.schedule_id),
        start_token
    );
    let at = Some(to_proto_timestamp(fire));
    Ok(BufferedStart {
        nominal_time: at,
        actual_time: at,
        desired_time: at,
        request_id: format!("sched-auto-{}", Uuid::new_v5(&Uuid::nil(), key.as_bytes())),
        workflow_id: format!(
            "{}-{}",
            target.workflow_id,
            fire.format("%Y-%m-%dT%H:%M:%SZ")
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

/// The first whole second that is not missed. Go drops what is due and older than the window. The
/// configured default and minimum can have fractions or be negative.
fn cutoff(now: chrono::DateTime<chrono::Utc>, window: Duration) -> i64 {
    const SECOND: i128 = 1_000_000_000;
    let nanos = i128::from(now.timestamp()) * SECOND + i128::from(now.timestamp_subsec_nanos());
    let oldest = nanos - i128::from(window.as_nanos());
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
    let i = ctx.data(inv)?;
    let count = s.info.as_ref().ok_or_else(invalid)?.action_count;
    if !i.buffered_starts.is_empty() {
        // Go buffers more actions while a start is tried again. Here they wait for its outcome.
        request(&ctx.as_context(), root)?;
        let backoff = from_proto_timestamp(i.buffered_starts[0].backoff_time.as_ref());
        return generate_after(ctx, g, backoff);
    }
    if !i.cancel_workflows.is_empty() || !i.terminate_workflows.is_empty() {
        return Err(invalid());
    }
    token(s, false)?;
    let updated = updated(s.info.as_ref().ok_or_else(invalid)?).is_some();
    let first = match ctx.data(g)?.last_processed_time {
        Some(mark) if updated => boundary(mark.seconds, period)?.max(next_fire(s, period)?),
        Some(mark) => boundary(mark.seconds, period)?,
        None if updated => return Err(invalid()),
        None => next_fire(s, period)?,
    };
    // This path only supports integral UTC boundaries.
    let policy = schedule.policies.as_ref().ok_or_else(invalid)?;
    let window = catchup_window(policy, ctx.scheduler_tweakables());
    let expired = (cutoff(now, window) - first.timestamp()).max(0);
    if expired > 0 {
        let skipped = (expired - 1) / period + 1;
        let info = ctx.data_mut(root)?.info.as_mut().ok_or_else(invalid)?;
        info.missed_catchup_window = info
            .missed_catchup_window
            .checked_add(skipped)
            .ok_or_else(invalid)?;
        let last = first + chrono::Duration::seconds((skipped - 1) * period);
        ctx.data_mut(g)?.last_processed_time = Some(to_proto_timestamp(last));
    }
    let s = ctx.data(root)?;
    let schedule = s.schedule.as_ref().ok_or_else(invalid)?;
    let fire = if expired > 0 {
        first + chrono::Duration::seconds(((expired - 1) / period + 1) * period)
    } else {
        first
    };
    if fire > now {
        let mark = if count == 0 && ctx.data(g)?.last_processed_time.is_none() {
            s.info.as_ref().ok_or_else(invalid)?.create_time
        } else {
            ctx.data(g)?.last_processed_time
        };
        let future = upcoming(s, period, now)?;
        let generator = ctx.data_mut(g)?;
        generator.last_processed_time = mark;
        generator.future_action_times = future;
        return ctx.add_task::<Generate>(g, TaskAttributes::at(fire), GeneratorTask::default());
    }
    let b = start(s, token(s, false)?, fire)?;
    if schedule.state.as_ref().ok_or_else(invalid)?.limited_actions {
        let s = ctx.data_mut(root)?;
        s.conflict_token = s.conflict_token.checked_add(1).ok_or_else(invalid)?;
        s.schedule
            .as_mut()
            .and_then(|v| v.state.as_mut())
            .ok_or_else(invalid)?
            .remaining_actions -= 1;
    }
    let generator = ctx.data_mut(g)?;
    generator.last_processed_time = b.actual_time;
    generator.future_action_times.clear();
    let i = ctx.data_mut(inv)?;
    i.last_processed_time = Some(to_proto_timestamp(now));
    i.buffered_starts.push(b);
    ctx.add_task::<Execute>(
        inv,
        TaskAttributes::immediate(),
        InvokerExecuteTask::default(),
    )?;
    // Go does not wake the generator when it drops a start, but relies on this timer.
    let more = ctx.data(root)?.schedule.as_ref().is_some_and(fresh);
    if more {
        generate_after(ctx, g, fire + chrono::Duration::seconds(period))?;
    }
    Ok(())
}

// A timer that is not later than the generator's mark would be dropped.
fn generate_after(
    ctx: &mut MutableContext<'_>,
    g: Handle<Generator>,
    time: chrono::DateTime<chrono::Utc>,
) -> Result<(), ServiceError> {
    let at = time.max(ctx.now() + chrono::Duration::seconds(1));
    ctx.add_task::<Generate>(g, TaskAttributes::at(at), GeneratorTask::default())
}

/// The request of the only pending start. Go may have buffered it, and may have tried it before.
pub fn request(
    ctx: &Context<'_>,
    root: Handle<Scheduler>,
) -> Result<StartWorkflowExecutionRequest, ServiceError> {
    let s = ctx.data(root)?;
    let schedule = s.schedule.as_ref().ok_or_else(invalid)?;
    let period = period(schedule).ok_or_else(invalid)?;
    let (generator, i) = super::listing::components(ctx, root)?;
    let [b] = i.buffered_starts.as_slice() else {
        return Err(invalid());
    };
    let info = s.info.as_ref().ok_or_else(invalid)?;
    let time = b.actual_time.ok_or_else(invalid)?;
    let fire = from_proto_timestamp(Some(&time));
    // An action of the current spec that the generator has passed. Go leaves the desired time empty.
    if time.nanos != 0
        || time.seconds.rem_euclid(period) != 0
        || fire <= from_proto_timestamp(Some(&info.create_time.ok_or_else(invalid)?))
        || updated(info).is_some_and(|t| fire <= from_proto_timestamp(Some(&t)))
        || fire > from_proto_timestamp(generator.last_processed_time.as_ref())
        || s.closed
        || s.sentinel
        || s.workflow_migration.is_some()
        || s.namespace_id != ctx.execution_key().namespace_id
        || s.schedule_id != ctx.execution_key().business_id
        || !i.cancel_workflows.is_empty()
        || !i.terminate_workflows.is_empty()
        || b.attempt < 1
        || b.desired_time.is_some_and(|t| t != time)
    {
        return Err(invalid());
    }
    // Actions that Go buffered later, and that have started already, also advanced the token.
    let latest = token(s, true)?;
    let limited = schedule.state.as_ref().ok_or_else(invalid)?.limited_actions;
    let others = if limited { 100 } else { 0 };
    for token in ((latest - others).max(1)..=latest).rev() {
        let expected = BufferedStart {
            desired_time: b.desired_time,
            attempt: b.attempt,
            backoff_time: b.backoff_time,
            ..start(s, token, fire)?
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
    /// `ProcessTimeRange` makes of them: the creation time, the missed actions, whether an action
    /// starts, and the time of that start or of the next wakeup.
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
                    Ok((starts, valid, request(ctx, root)))
                })
                .unwrap();
            assert_eq!(starts.as_slice(), std::slice::from_ref(&start), "{row}");

            if start.attempt > 0 {
                assert_eq!(after.buffered_starts, starts, "{row}");
                assert_eq!(info.missed_catchup_window, 0, "{row}");
                assert!(valid, "{row}");
                assert_eq!(request.unwrap().request_id, start.request_id, "{row}");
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
}
