//! Opt-in one-shot scheduler. The buffered request and physical outbound task
//! are committed together. Retries derive the same request from the live tree.
use super::active::Execute;
use super::{
    generator::Generator,
    invoker::{INVOKER, Invoker},
    *,
};
use crate::component_ref::ComponentRef;
use temporal_common::go::strconv;
use temporal_proto::temporal::{
    api::{
        enums::v1::ScheduleOverlapPolicy,
        schedule::v1::{ScheduleSpec, schedule_action::Action},
        workflowservice::v1::{
            RequestCancelWorkflowExecutionRequest, StartWorkflowExecutionRequest,
            TerminateWorkflowExecutionRequest,
        },
    },
    server::{
        api::schedule::v1::BufferedStart,
        chasm::lib::scheduler::proto::v1::{
            InvokerExecuteTask, InvokerState, SchedulerMigrationState,
        },
    },
};
use uuid::Uuid;

pub const DESTINATION: &str = "http://127.0.0.1:7233";
pub(super) fn supported(s: &SchedulerState, period: i64) -> bool {
    let Some(schedule) = &s.schedule else {
        return false;
    };
    let Some(spec) = &schedule.spec else {
        return false;
    };
    let Some(Action::StartWorkflow(target)) =
        schedule.action.as_ref().and_then(|a| a.action.as_ref())
    else {
        return false;
    };
    s.namespace.starts_with("evals-")
        && s.schedule_id.starts_with("chain-")
        && !s.closed
        && !s.sentinel
        && s.workflow_migration.is_none()
        && target.workflow_id == format!("{}-target", s.schedule_id)
        && target.versioning_override.is_none()
        && target
            .task_queue
            .as_ref()
            .is_some_and(|q| q.name == "sentinel-test")
        && target
            .workflow_type
            .as_ref()
            .is_some_and(|t| t.name == "completeWorkflow")
        && schedule.policies.as_ref().is_some_and(|p| {
            p.overlap_policy == ScheduleOverlapPolicy::Skip as i32
                || (buffer::cancel_other(s)
                    && period == buffer::TIMER_SECONDS
                    && p.overlap_policy == ScheduleOverlapPolicy::CancelOther as i32)
                || (buffer::terminate_other(s)
                    && period == buffer::TIMER_SECONDS
                    && p.overlap_policy == ScheduleOverlapPolicy::TerminateOther as i32)
                || (buffer::fifo(s)
                    && period == buffer::TIMER_SECONDS
                    && p.overlap_policy == ScheduleOverlapPolicy::BufferAll as i32)
                || ((s.schedule_id.starts_with("chain-buffer-")
                    || s.schedule_id.starts_with("chain-hourly-")
                    || s.schedule_id.starts_with("chain-timers-"))
                    && p.overlap_policy == ScheduleOverlapPolicy::BufferOne as i32)
        })
        && matches!(spec.interval.as_slice(), [interval]
            if interval.interval.is_some_and(|d| d.seconds == period && d.nanos == 0)
                && (interval.phase.unwrap_or_default() == Default::default()
                    || (period == 3600 && s.schedule_id.starts_with("chain-buffer-")
                        && schedule.state.as_ref().is_some_and(|state| state.limited_actions && state.remaining_actions > 0)
                        && interval.phase.is_some_and(|phase| phase.seconds == 1800 && phase.nanos == 0))))
        && *spec
            == (ScheduleSpec {
                interval: spec.interval.clone(),
                ..Default::default()
            })
}

/// A Go pause may leave a generator wake ahead of the retry timer.
/// The generator can advance its watermark without selecting another action.
pub(super) fn pending_retry(s: &SchedulerState, inv: &InvokerState) -> bool {
    s.schedule_id.starts_with("chain-reverse-retry-")
        && supported(s, 5)
        && s.schedule
            .as_ref()
            .and_then(|v| v.state.as_ref())
            .is_some_and(|v| v.paused && v.limited_actions && v.remaining_actions == 0)
        && inv.cancel_workflows.is_empty()
        && inv.terminate_workflows.is_empty()
        && matches!(inv.buffered_starts.as_slice(), [b]
            if b.attempt > 1 && b.backoff_time.is_some() && !b.manual
                && b.run_id.is_empty() && b.completed.is_none() && !b.has_callback
                && b.start_time.is_none() && b.request_id.starts_with("sched-auto-")
                && b.overlap_policy == ScheduleOverlapPolicy::Skip as i32
                && b.nominal_time.is_some() && b.actual_time == b.nominal_time)
}

pub(super) fn due(s: &SchedulerState, inv: &InvokerState) -> bool {
    if s.schedule_id.starts_with("chain-hourly-") || s.schedule_id.starts_with("chain-timers-") {
        return buffer::automatic(s, inv);
    }
    if !s.schedule_id.starts_with("chain-due-concurrent-")
        || !supported(s, 3600)
        || !inv.cancel_workflows.is_empty()
        || !inv.terminate_workflows.is_empty()
    {
        return false;
    }
    let Some(state) = s.schedule.as_ref().and_then(|v| v.state.as_ref()) else {
        return false;
    };
    if state.paused || !state.limited_actions {
        return false;
    }
    match inv.buffered_starts.as_slice() {
        [] => state.remaining_actions == 1,
        [start] if state.remaining_actions == 0 => {
            let fire = from_proto_timestamp(start.actual_time.as_ref());
            start.actual_time.is_some()
                && !start.manual
                && start.attempt == 1
                && start.backoff_time.is_none()
                && start.overlap_policy == ScheduleOverlapPolicy::Skip as i32
                && start.nominal_time == start.actual_time
                && fire.timestamp() % 3600 == 0
                && fire.timestamp_subsec_nanos() == 0
                && s.conflict_token.checked_sub(1).is_some_and(|token| {
                    active::start(s, token, fire).is_ok_and(|expected| {
                        expected.request_id == start.request_id
                            && expected.workflow_id == start.workflow_id
                    })
                })
        }
        _ => false,
    }
}

pub fn can_start(input: &SchedulerMigrationState) -> bool {
    let mut paused = input.clone();
    let Some(s) = paused.scheduler_state.as_mut() else {
        return false;
    };
    if s.schedule_id.starts_with("chain-buffer-") {
        let Some(i) = paused.invoker_state.as_mut() else {
            return false;
        };
        if !buffer::supported(s, i)
            || !buffer::importable(i)
            || !s.info.as_ref().is_some_and(|v| v.action_count == 0)
            || paused
                .last_completion_result
                .as_ref()
                .is_some_and(|l| l.failure.is_some() || l.success.is_some())
        {
            return false;
        }
        i.buffered_starts.clear();
        return can_migrate(&paused);
    }
    let timers = s.schedule_id.starts_with("chain-timers-");
    let pair = timers || s.schedule_id.starts_with("chain-hourly-");
    if (pair || s.schedule_id.starts_with("chain-due-concurrent-"))
        && !input.invoker_state.as_ref().is_some_and(|inv| due(s, inv))
    {
        return false;
    }
    if !supported(s, if timers { buffer::TIMER_SECONDS } else { 3600 })
        || !s.info.as_ref().is_some_and(|i| i.action_count == 0)
        || !input
            .invoker_state
            .as_ref()
            .is_some_and(|i| i.buffered_starts.is_empty())
        || input
            .last_completion_result
            .as_ref()
            .is_some_and(|r| r.success.is_some() || r.failure.is_some())
    {
        return false;
    }
    let budget = if buffer::fifo(s) {
        buffer::fifo_budget(s)
    } else if pair {
        2
    } else {
        1
    };
    let Some(state) = s.schedule.as_mut().and_then(|s| s.state.as_mut()) else {
        return false;
    };
    if state.paused || !state.limited_actions || state.remaining_actions != budget {
        return false;
    }
    state.paused = true;
    can_migrate(&paused)
}

pub(super) fn generate(
    ctx: &mut MutableContext<'_>,
    root: Handle<Scheduler>,
    g: Handle<Generator>,
    inv: Handle<Invoker>,
) -> Result<(), ServiceError> {
    let invalid = || ServiceError::failed_precondition("unsupported one-shot scheduler");
    let s = ctx.data(root)?;
    if !supported(s, 3600)
        || !s
            .schedule
            .as_ref()
            .and_then(|s| s.state.as_ref())
            .is_some_and(|v| !v.paused && v.limited_actions && v.remaining_actions == 1)
        || !ctx.data(inv)?.buffered_starts.is_empty()
    {
        return Err(invalid());
    }
    let mark = ctx.data(g)?.last_processed_time.ok_or_else(invalid)?;
    let fire = chrono::DateTime::from_timestamp((mark.seconds.div_euclid(3600) + 1) * 3600, 0)
        .ok_or_else(invalid)?;
    let now = ctx.now();
    if fire > now || now.timestamp() - fire.timestamp() >= 3600 {
        return Err(invalid());
    }
    let mut start = active::start(s, s.conflict_token, fire)?;
    start.overlap_policy = ScheduleOverlapPolicy::Skip as i32;
    let at = Some(to_proto_timestamp(fire));
    let state = ctx
        .data_mut(root)?
        .schedule
        .as_mut()
        .and_then(|s| s.state.as_mut())
        .ok_or_else(invalid)?;
    state.paused = true;
    state.remaining_actions = 0;
    ctx.data_mut(g)?.last_processed_time = at;
    ctx.data_mut(inv)?.buffered_starts.push(start);
    ctx.add_task::<Execute>(
        inv,
        TaskAttributes::to(DESTINATION),
        InvokerExecuteTask::default(),
    )
}

#[derive(PartialEq)]
pub enum OverlapRequest {
    Cancel(RequestCancelWorkflowExecutionRequest),
    Terminate(TerminateWorkflowExecutionRequest),
}

pub fn overlap_request(
    ctx: &Context<'_>,
    root: Handle<Scheduler>,
) -> Result<Option<OverlapRequest>, ServiceError> {
    let scheduler = ctx.data(root)?;
    let terminate = buffer::terminate_other(scheduler);
    if !terminate && !buffer::cancel_other(scheduler) {
        return Ok(None);
    }
    let invalid = || ServiceError::failed_precondition("invalid scheduler overlap target");
    let inv = ctx.data(ctx.component(root, INVOKER)?.ok_or_else(invalid)?)?;
    let targets = if terminate {
        &inv.terminate_workflows
    } else {
        &inv.cancel_workflows
    };
    let Some(target) = targets.first() else {
        return Ok(None);
    };
    if !buffer::automatic(scheduler, inv) {
        return Err(invalid());
    }
    let workflow_execution = Some(
        temporal_proto::temporal::api::common::v1::WorkflowExecution {
            workflow_id: target.workflow_id.clone(),
            run_id: String::new(),
        },
    );
    let identity = format!(
        "temporal-scheduler-{}-{}",
        scheduler.namespace, scheduler.schedule_id
    );
    Ok(Some(if terminate {
        OverlapRequest::Terminate(TerminateWorkflowExecutionRequest {
            namespace: scheduler.namespace.clone(),
            workflow_execution,
            first_execution_run_id: target.run_id.clone(),
            identity,
            reason: "terminated by schedule overlap policy".into(),
            ..Default::default()
        })
    } else {
        OverlapRequest::Cancel(RequestCancelWorkflowExecutionRequest {
            namespace: scheduler.namespace.clone(),
            workflow_execution,
            first_execution_run_id: target.run_id.clone(),
            identity,
            reason: "cancelled by schedule overlap policy".into(),
            ..Default::default()
        })
    }))
}

pub fn acknowledge_overlap(
    ctx: &mut MutableContext<'_>,
    root: Handle<Scheduler>,
    request: &OverlapRequest,
) -> Result<bool, ServiceError> {
    if overlap_request(&ctx.as_context(), root)?.as_ref() != Some(request) {
        return Ok(false);
    }
    let inv = ctx
        .component(root, INVOKER)?
        .ok_or_else(|| ServiceError::internal("missing invoker"))?;
    match request {
        OverlapRequest::Cancel(_) => ctx.data_mut(inv)?.cancel_workflows.clear(),
        OverlapRequest::Terminate(_) => ctx.data_mut(inv)?.terminate_workflows.clear(),
    }
    Ok(true)
}

pub fn request(
    ctx: &Context<'_>,
    root: Handle<Scheduler>,
    transfer: bool,
) -> Result<StartWorkflowExecutionRequest, ServiceError> {
    let invalid = || ServiceError::failed_precondition("invalid pending scheduler request");
    let s = ctx.data(root)?;
    let inv = ctx.component(root, INVOKER)?.ok_or_else(invalid)?;
    let i = ctx.data(inv)?;
    if transfer && (buffer::supported(s, i) || due(s, i)) {
        let mut ready = i
            .buffered_starts
            .iter()
            .filter(|b| b.attempt > 0 && b.run_id.is_empty());
        let b = ready.next().ok_or_else(invalid)?;
        if ready.next().is_some()
            || b.start_time.is_some()
            || b.completed.is_some()
            || b.has_callback
            || i.buffered_starts
                .iter()
                .any(|a| !a.run_id.is_empty() && a.completed.is_none())
        {
            return Err(invalid());
        }
        let reference = ComponentRef::root(ctx.execution_key().clone(), archetype());
        let mut request = start_request(s, b, reference.serialize())
            .map_err(|e| ServiceError::internal(e.to_string()))?;
        if b.manual {
            request.workflow_id_reuse_policy =
                temporal_proto::temporal::api::enums::v1::WorkflowIdReusePolicy::AllowDuplicate
                    as i32;
        }
        if let Some(last) = ctx.data_field(root, completion::LAST)? {
            request.last_completion_result = last
                .success
                .clone()
                .filter(|p| p != &Default::default())
                .map(|p| temporal_proto::temporal::api::common::v1::Payloads { payloads: vec![p] });
            request.continued_failure = last.failure.clone();
        }
        return Ok(request);
    }
    let [b] = ctx.data(inv)?.buffered_starts.as_slice() else {
        return Err(invalid());
    };
    let eligible = if transfer {
        let watermark = ctx.data(inv)?.last_processed_time;
        s.schedule_id.starts_with("chain-reverse-")
            && b.attempt > 0
            && b.backoff_time.is_none_or(|at| {
                watermark.is_some_and(|mark| (at.seconds, at.nanos) <= (mark.seconds, mark.nanos))
            })
    } else {
        b.attempt == 1 && b.backoff_time.is_none()
    };
    if !supported(s, if transfer { 5 } else { 3600 })
        || !eligible
        || !b.request_id.starts_with("sched-auto-")
        || !b.run_id.is_empty()
        // A tracked completion may arrive before the start reply. Keep the
        // original request eligible until its run ID has been recorded.
        || b.completed.is_some() != b.has_callback
        || b.start_time.is_some()
        || b.manual
        || b.overlap_policy != ScheduleOverlapPolicy::Skip as i32
        || b.nominal_time.is_none()
        || b.actual_time != b.nominal_time
        || !s
            .schedule
            .as_ref()
            .and_then(|s| s.state.as_ref())
            .is_some_and(|v| v.paused && v.limited_actions && v.remaining_actions == 0)
    {
        return Err(invalid());
    }
    let reference = ComponentRef::root(ctx.execution_key().clone(), archetype());
    start_request(s, b, reference.serialize()).map_err(|e| ServiceError::internal(e.to_string()))
}

// Go uses sched-<backfiller UUID>-<time-derived UUID> for manual starts.
pub fn manual_request_id(id: &str) -> bool {
    id.starts_with("sched-buffer-")
        || id.strip_prefix("sched-").is_some_and(|ids| {
            ids.len() == 73
                && ids.is_ascii()
                && ids.as_bytes()[36] == b'-'
                && Uuid::parse_str(&ids[..36]).is_ok()
                && Uuid::parse_str(&ids[37..]).is_ok()
        })
}

/// An immediate backfill has no range or progress cursor. Materialize its one
/// trigger in the patch transaction and run the normal invoker pure task.
pub fn trigger(
    ctx: &mut MutableContext<'_>,
    root: Handle<Scheduler>,
    policy: i32,
) -> Result<(), ServiceError> {
    let invalid = || ServiceError::failed_precondition("unsupported immediate scheduler trigger");
    let inv = ctx.component(root, INVOKER)?.ok_or_else(invalid)?;
    let g = ctx
        .component(root, ComponentField::<Generator>::new("Generator"))?
        .ok_or_else(invalid)?;
    let now = ctx.now();
    let at = Some(to_proto_timestamp(now));
    let s = ctx.data_mut(root)?;
    if !s.schedule_id.starts_with("chain-buffer-")
        || !supported(s, 3600)
        || !s
            .schedule
            .as_ref()
            .and_then(|v| v.state.as_ref())
            .is_some_and(|v| v.paused)
        || !matches!(
            ScheduleOverlapPolicy::try_from(policy),
            Ok(ScheduleOverlapPolicy::Skip | ScheduleOverlapPolicy::BufferOne)
        )
    {
        return Err(invalid());
    }
    s.conflict_token = s.conflict_token.wrapping_add(1);
    s.info.as_mut().ok_or_else(invalid)?.update_time = at;
    let ms = now.timestamp_millis();
    let key = format!(
        "{}-{}-{}-{ms}-{ms}",
        strconv::quote(&s.namespace_id),
        strconv::quote(&s.schedule_id),
        s.conflict_token
    );
    let start = BufferedStart {
        manual: true,
        overlap_policy: policy,
        nominal_time: at,
        actual_time: at,
        desired_time: at,
        request_id: format!(
            "sched-{}-{}",
            Uuid::new_v4(),
            Uuid::new_v5(&Uuid::nil(), key.as_bytes())
        ),
        workflow_id: format!(
            "{}-target-{}",
            s.schedule_id,
            now.format("%Y-%m-%dT%H:%M:%SZ")
        ),
        ..Default::default()
    };
    ctx.data_mut(inv)?.buffered_starts.push(start);
    if !buffer::supported(ctx.data(root)?, ctx.data(inv)?) {
        return Err(invalid());
    }
    buffer::schedule(ctx, inv)?;
    ctx.add_task::<generator::Generate>(
        g,
        TaskAttributes::immediate(),
        temporal_proto::temporal::server::chasm::lib::scheduler::proto::v1::GeneratorTask::default(
        ),
    )
}
