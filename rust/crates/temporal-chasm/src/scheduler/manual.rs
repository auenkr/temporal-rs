//! Bounded manual actions use the normal durable Invoker queue.
//! Build the entire batch before appending anything. Larger ranges need a
//! resumable Backfiller component and must never silently truncate.
use super::*;
use temporal_proto::temporal::{
    api::{
        enums::v1::ScheduleOverlapPolicy, schedule::v1::SchedulePatch,
        workflowservice::v1::ListScheduleMatchingTimesRequest,
    },
    server::api::schedule::v1::BufferedStart,
};
use uuid::Uuid;

const MAX_ACTIONS: usize = 1000;
const ALLOW_ALL: i32 = ScheduleOverlapPolicy::AllowAll as i32;

fn invalid() -> ServiceError {
    ServiceError::failed_precondition("unsupported manual schedule action")
}

pub(super) fn tracked(policy:i32)->bool {
    matches!(ScheduleOverlapPolicy::try_from(policy), Ok(ScheduleOverlapPolicy::Skip | ScheduleOverlapPolicy::BufferOne | ScheduleOverlapPolicy::BufferAll))
}

fn check_policy(policy: i32, default: i32, paused:bool) -> Result<i32, ServiceError> {
    let policy=if policy==0 {default} else {policy};
    if policy == ALLOW_ALL || (paused && tracked(policy)) {
        Ok(policy)
    } else {
        Err(invalid())
    }
}

pub(super) fn enqueue(
    ctx: &mut MutableContext<'_>,
    root: Handle<Scheduler>,
    patch: &SchedulePatch,
) -> Result<(), ServiceError> {
    let requests = patch.backfill_request.len() + usize::from(patch.trigger_immediately.is_some());
    if requests == 0 {
        return Ok(());
    }
    if requests > 100 {
        return Err(ServiceError::failed_precondition(
            "too many concurrent backfillers",
        ));
    }
    let inv = ctx.component(root, invoker::INVOKER)?.ok_or_else(invalid)?;
    let now = ctx.now();
    let s = ctx.data(root)?;
    let schedule = s.schedule.as_ref().ok_or_else(invalid)?;
    active::fixed_period(schedule).ok_or_else(invalid)?;
    let default = schedule
        .policies
        .as_ref()
        .ok_or_else(invalid)?
        .overlap_policy;
    let existing = active::pending(&ctx.as_context(), root)?.len();
    let limit = match ctx.scheduler_tweakables().max_buffer_size {
        n if n > 0 => MAX_ACTIONS.min((n as usize).saturating_sub(existing)),
        _ => MAX_ACTIONS,
    };
    let overflow =
        || ServiceError::failed_precondition("manual schedule batch exceeds available capacity");
    let mut starts = Vec::new();
    let paused=schedule.state.as_ref().is_some_and(|v|v.paused);
    let mut append = |at, id: Uuid, policy| -> Result<(), ServiceError> {
        let mut b=active::buffered_start(s,s.conflict_token,at,Some(id))?;
        b.overlap_policy=policy;
        if tracked(policy) { b.attempt=0; }
        starts.push(b);
        Ok(())
    };
    let mut left = limit;
    if let Some(trigger) = &patch.trigger_immediately {
        let policy=check_policy(trigger.overlap_policy, default,paused)?;
        left = left.checked_sub(1).ok_or_else(overflow)?;
        // Pinned CHASM uses History time, even with a frontend scheduled_time.
        append(now, Uuid::new_v4(),policy)?;
    }
    for range in &patch.backfill_request {
        let policy=check_policy(range.overlap_policy, default,paused)?;
        let (Some(start), Some(end)) = (range.start_time, range.end_time) else {
            return Err(ServiceError::invalid_argument("missing backfill range"));
        };
        // Go's first Backfiller pass subtracts one millisecond from the start.
        let after = from_proto_timestamp(Some(&start)) - chrono::Duration::milliseconds(1);
        let query = ListScheduleMatchingTimesRequest {
            start_time: Some(to_proto_timestamp(after)),
            end_time: Some(end),
            ..Default::default()
        };
        let times = operator::matches(s, &query, left + 1)?;
        left = left.checked_sub(times.len()).ok_or_else(overflow)?;
        let id = Uuid::new_v4();
        for time in times {
            append(from_proto_timestamp(Some(&time)), id,policy)?;
        }
    }
    if starts.is_empty() {
        return Ok(());
    }
    let i = ctx.data_mut(inv)?;
    i.last_processed_time = Some(to_proto_timestamp(now));
    i.buffered_starts.extend(starts);
    select(ctx,root,inv)?;
    retry::add_tasks(ctx, inv)
}

// Manual requests have their own backfill identity and can predate creation.
// Reconstruct the target from the schedule, never dispatch an arbitrary ID.
pub(super) fn valid(s: &SchedulerState, b: &BufferedStart) -> bool {
    let Some(ids) = b.request_id.strip_prefix("sched-") else {
        return false;
    };
    let Some((id, suffix)) = ids.split_at_checked(36) else {
        return false;
    };
    let Some(time) = b.actual_time else {
        return false;
    };
    b.manual
        && (b.overlap_policy == ALLOW_ALL || tracked(b.overlap_policy))
        && b.nominal_time == Some(time)
        && (tracked(b.overlap_policy) || b.desired_time.is_none_or(|v| v == time))
        && Uuid::parse_str(id).is_ok()
        && suffix
            .strip_prefix('-')
            .is_some_and(|v| Uuid::parse_str(v).is_ok())
        && active::start(s, s.conflict_token, from_proto_timestamp(Some(&time)))
            .is_ok_and(|expected| expected.workflow_id == b.workflow_id)
}

// A selected start blocks further tracked starts even before its RPC returns.
pub(super) fn select(ctx:&mut MutableContext<'_>,root:Handle<Scheduler>,inv:Handle<invoker::Invoker>)->Result<(),ServiceError>{
    let starts=&mut ctx.data_mut(inv)?.buffered_starts;
    let mut busy=starts.iter().any(|b|tracked(b.overlap_policy)&&b.completed.is_none()&&b.attempt>0);
    let mut deferred=false;
    let mut skipped=0;
    starts.retain_mut(|b|{
        if !b.manual || !tracked(b.overlap_policy) || b.attempt>0 || b.completed.is_some(){return true}
        if !busy {busy=true; b.attempt=1;}
        else if b.overlap_policy==ScheduleOverlapPolicy::BufferAll as i32 || (!deferred && b.overlap_policy==ScheduleOverlapPolicy::BufferOne as i32) {
            b.attempt=-1; deferred=true;
        } else {skipped+=1;return false}
        true
    });
    if skipped>0 {
        let info=ctx.data_mut(root)?.info.as_mut().ok_or_else(invalid)?;
        info.overlap_skipped=info.overlap_skipped.checked_add(skipped).ok_or_else(invalid)?;
    }
    Ok(())
}
