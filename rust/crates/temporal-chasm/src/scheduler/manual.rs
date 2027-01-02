//! Bounded manual actions use the normal durable Invoker queue.
//! Validate the entire patch before creating any range components.
use super::*;
use temporal_proto::temporal::{
    api::{enums::v1::ScheduleOverlapPolicy, schedule::v1::SchedulePatch},
    server::api::schedule::v1::BufferedStart,
};
use uuid::Uuid;

const ALLOW_ALL: i32 = ScheduleOverlapPolicy::AllowAll as i32;

fn invalid() -> ServiceError {
    ServiceError::failed_precondition("unsupported manual schedule action")
}

pub(super) fn tracked(policy: i32) -> bool {
    matches!(
        ScheduleOverlapPolicy::try_from(policy),
        Ok(ScheduleOverlapPolicy::Skip
            | ScheduleOverlapPolicy::BufferOne
            | ScheduleOverlapPolicy::BufferAll)
    )
}

pub(super) fn check_policy(policy: i32, default: i32, paused: bool) -> Result<i32, ServiceError> {
    let policy = if policy == 0 { default } else { policy };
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
    let default = active::overlap_policy(schedule).ok_or_else(invalid)?;
    active::pending(&ctx.as_context(), root)?;
    let paused = schedule.state.as_ref().is_some_and(|v| v.paused);
    for range in &patch.backfill_request {
        check_policy(range.overlap_policy, default, paused)?;
        if range.start_time.is_none() || range.end_time.is_none() {
            return Err(ServiceError::invalid_argument("missing backfill range"));
        }
    }
    if let Some(trigger) = &patch.trigger_immediately {
        let policy = check_policy(trigger.overlap_policy, default, paused)?;
        let mut b = active::buffered_start(s, s.conflict_token, now, now, Some(Uuid::new_v4()))?;
        b.overlap_policy = policy;
        if tracked(policy) {
            b.attempt = 0;
        }
        let i = ctx.data_mut(inv)?;
        i.last_processed_time = Some(to_proto_timestamp(now));
        i.buffered_starts.push(b);
        select(ctx, root, inv)?;
        retry::add_tasks(ctx, inv)?;
    }
    for range in &patch.backfill_request {
        backfill::enqueue(ctx, root, range)?;
    }
    Ok(())
}

// Manual requests have their own backfill identity and can predate creation.
// Reconstruct the target from the schedule, never dispatch an arbitrary ID.
pub(super) fn valid(s: &SchedulerState, b: &BufferedStart) -> bool {
    if !manual_request_id(&b.request_id) {
        return false;
    }
    let (Some(nominal), Some(time)) = (b.nominal_time, b.actual_time) else {
        return false;
    };
    let at = from_proto_timestamp(Some(&nominal));
    b.manual
        && (b.overlap_policy == ALLOW_ALL || tracked(b.overlap_policy))
        // Only a backfill has the jitter of the schedule.
        && (time == nominal || active::jittered(s, at).is_ok_and(|v| to_proto_timestamp(v) == time))
        && (tracked(b.overlap_policy) || b.desired_time.is_none_or(|v| v == time))
        && active::start(s, s.conflict_token, at)
            .is_ok_and(|expected| expected.workflow_id == b.workflow_id)
}

// A selected start blocks further tracked starts even before its RPC returns.
pub(super) fn select(
    ctx: &mut MutableContext<'_>,
    root: Handle<Scheduler>,
    inv: Handle<invoker::Invoker>,
) -> Result<(), ServiceError> {
    let paused = ctx
        .data(root)?
        .schedule
        .as_ref()
        .and_then(|s| s.state.as_ref())
        .is_some_and(|v| v.paused);
    let starts = &mut ctx.data_mut(inv)?.buffered_starts;
    let mut busy = starts
        .iter()
        .any(|b| tracked(b.overlap_policy) && b.completed.is_none() && b.attempt > 0);
    let mut deferred = false;
    let mut skipped = 0;
    starts.retain_mut(|b| {
        if !tracked(b.overlap_policy) || b.attempt > 0 || b.completed.is_some() {
            return true;
        }
        if !busy {
            // Go selects the candidate before checking the pause flag.
            busy = true;
            if !b.manual && paused {
                return false;
            }
            b.attempt = 1;
        } else if b.overlap_policy == ScheduleOverlapPolicy::BufferAll as i32
            || (!deferred && b.overlap_policy == ScheduleOverlapPolicy::BufferOne as i32)
        {
            b.attempt = -1;
            deferred = true;
        } else {
            skipped += 1;
            return false;
        }
        true
    });
    if skipped > 0 {
        let info = ctx.data_mut(root)?.info.as_mut().ok_or_else(invalid)?;
        info.overlap_skipped = info
            .overlap_skipped
            .checked_add(skipped)
            .ok_or_else(invalid)?;
    }
    Ok(())
}

pub fn manual_request_id(id: &str) -> bool {
    id.strip_prefix("sched-").is_some_and(|ids| {
        ids.len() == 73
            && ids.is_ascii()
            && ids.as_bytes()[36] == b'-'
            && Uuid::parse_str(&ids[..36]).is_ok()
            && Uuid::parse_str(&ids[37..]).is_ok()
    })
}
