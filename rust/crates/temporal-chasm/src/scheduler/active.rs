//! Limited ALLOW_ALL schedules have no completion callback. Persist a single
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
        schedule::v1::{Schedule, SchedulePolicies, ScheduleSpec, schedule_action::Action},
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
            matches!(i.buffered_starts.as_slice(), [b] if b.attempt > 0 && b.run_id.is_empty() && b.completed.is_some() == b.has_callback),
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
    let Action::StartWorkflow(target) = schedule.action.as_ref()?.action.as_ref()?;
    if state.paused
        || !state.limited_actions
        || state.remaining_actions < 0
        || duration.nanos != 0
        || !(5..=86400).contains(&duration.seconds)
        || interval.phase.unwrap_or_default() != Default::default()
        || *spec
            != (ScheduleSpec {
                interval: spec.interval.clone(),
                ..Default::default()
            })
        || *schedule.policies.as_ref()?
            != (SchedulePolicies {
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
            .is_some_and(|v| v.remaining_actions > 0)
}

fn invalid() -> ServiceError {
    ServiceError::failed_precondition("unsupported limited schedule state")
}

// The action count advances only after a durable start acknowledgement.
// Derive the same boundary both before dispatch and when replaying a transfer.
fn next_fire(
    s: &SchedulerState,
    period: i64,
) -> Result<chrono::DateTime<chrono::Utc>, ServiceError> {
    let info = s.info.as_ref().ok_or_else(invalid)?;
    let created = info.create_time.ok_or_else(invalid)?;
    let seconds = created
        .seconds
        .div_euclid(period)
        .checked_add(info.action_count)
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
    Ok((0..state.remaining_actions.min(10))
        .map(|n| to_proto_timestamp(first + chrono::Duration::seconds(n * period)))
        .collect())
}

fn start(
    s: &SchedulerState,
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
        s.info.as_ref().ok_or_else(invalid)?.action_count + 1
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

pub(super) fn generate(
    ctx: &mut MutableContext<'_>,
    root: Handle<Scheduler>,
    g: Handle<Generator>,
    inv: Handle<Invoker>,
) -> Result<(), ServiceError> {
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
    if count < 0
        || s.conflict_token != count.checked_add(1).ok_or_else(invalid)?
        || !i.buffered_starts.is_empty()
        || !i.cancel_workflows.is_empty()
        || !i.terminate_workflows.is_empty()
    {
        return Err(invalid());
    }
    let fire = next_fire(s, period)?;
    let now = ctx.now();
    if fire > now {
        let mark = if count == 0 {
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
    if now.timestamp() - fire.timestamp() > 365 * 86400 {
        return Err(invalid());
    }
    let b = start(s, fire)?;
    let s = ctx.data_mut(root)?;
    s.conflict_token = s.conflict_token.checked_add(1).ok_or_else(invalid)?;
    s.schedule
        .as_mut()
        .and_then(|v| v.state.as_mut())
        .ok_or_else(invalid)?
        .remaining_actions -= 1;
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
    )
}

pub fn request(
    ctx: &Context<'_>,
    root: Handle<Scheduler>,
) -> Result<StartWorkflowExecutionRequest, ServiceError> {
    let s = ctx.data(root)?;
    let schedule = s.schedule.as_ref().ok_or_else(invalid)?;
    let period = period(schedule).ok_or_else(invalid)?;
    let i = ctx.data(ctx.component(root, INVOKER)?.ok_or_else(invalid)?)?;
    let [b] = i.buffered_starts.as_slice() else {
        return Err(invalid());
    };
    let fire = next_fire(s, period)?;
    if s.closed
        || s.sentinel
        || s.workflow_migration.is_some()
        || s.conflict_token < 2
        || s.info.as_ref().ok_or_else(invalid)?.action_count != s.conflict_token - 2
        || s.namespace_id != ctx.execution_key().namespace_id
        || s.schedule_id != ctx.execution_key().business_id
        || !i.cancel_workflows.is_empty()
        || !i.terminate_workflows.is_empty()
        || *b != start(s, fire)?
    {
        return Err(invalid());
    }
    start_request(s, b, Vec::new()).map_err(|e| ServiceError::internal(e.to_string()))
}
