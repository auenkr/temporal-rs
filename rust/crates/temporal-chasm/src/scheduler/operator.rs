//! CHASM scheduler operator requests. Matching times are independent of pause and budget.
use super::generator::{Generate, Generator};
use super::*;
use crate::visibility;
use temporal_proto::temporal::{
    api::workflowservice::v1::{ListScheduleMatchingTimesRequest, UpdateScheduleRequest},
    server::chasm::lib::scheduler::proto::v1::GeneratorTask,
};
use temporal_schedule::{DEFAULT_WARN_ITERATIONS, SPEC_LIMIT_HIT, SpecBuilder};

pub fn matching_times(
    s: &SchedulerState,
    request: &ListScheduleMatchingTimesRequest,
) -> Result<Vec<prost_types::Timestamp>, ServiceError> {
    matches(s, request, 1000)
}
pub(super) fn matches(
    s: &SchedulerState,
    request: &ListScheduleMatchingTimesRequest,
    count: usize,
) -> Result<Vec<prost_types::Timestamp>, ServiceError> {
    let pairs = pairs(s, request, count)?.into_iter();
    Ok(pairs.map(|(_, fire)| to_proto_timestamp(fire)).collect())
}

/// The matching times, without and with the jitter.
type Times = (chrono::DateTime<chrono::Utc>, chrono::DateTime<chrono::Utc>);

pub(super) fn pairs(
    s: &SchedulerState,
    request: &ListScheduleMatchingTimesRequest,
    count: usize,
) -> Result<Vec<Times>, ServiceError> {
    let (Some(start), Some(end)) = (request.start_time, request.end_time) else {
        return Err(ServiceError::invalid_argument("missing or invalid query"));
    };
    let spec = s
        .schedule
        .as_ref()
        .and_then(|v| v.spec.as_ref())
        .ok_or_else(|| ServiceError::invalid_argument("missing schedule spec"))?;
    let compiled = SpecBuilder::new(|| DEFAULT_WARN_ITERATIONS, || 14 * 86400)
        .compile(spec)
        .map_err(|e| ServiceError::invalid_argument(format!("invalid schedule: {e}")))?;
    let seed = format!("{}-{}", s.namespace_id, s.schedule_id);
    let mut after = from_proto_timestamp(Some(&start));
    let end = from_proto_timestamp(Some(&end));
    let mut times = Vec::new();
    for _ in 0..count {
        let Some((nominal, next)) = compiled
            .next_time(&seed, after)
            .map_err(|_| ServiceError::invalid_argument(SPEC_LIMIT_HIT))?
            .times
        else {
            break;
        };
        if next > end {
            break;
        }
        times.push((nominal, next));
        after = next;
    }
    Ok(times)
}

#[derive(Clone, Copy)]
pub enum Change<'a> {
    Replace(&'a UpdateScheduleRequest),
    Patch {
        request_id: &'a str,
        patch: &'a temporal_proto::temporal::api::schedule::v1::SchedulePatch,
    },
}

impl<'a> Change<'a> {
    pub fn request_id(self) -> &'a str {
        match self {
            Self::Replace(request) => &request.request_id,
            Self::Patch { request_id, .. } => request_id,
        }
    }

    pub fn apply(
        self,
        ctx: &mut MutableContext<'_>,
        root: Handle<Scheduler>,
    ) -> Result<(), ServiceError> {
        match self {
            Self::Replace(request) => update(ctx, root, request),
            Self::Patch { patch, .. } => {
                let s = ctx.data_mut(root)?;
                if s.workflow_migration.is_some() {
                    return Err(ServiceError::unavailable(
                        "schedule has a pending migration to workflow; please retry later",
                    ));
                }
                // Go applies both fields in order when a patch supplies both.
                for (paused, notes, verb) in [
                    (true, &patch.pause, "paused"),
                    (false, &patch.unpause, "unpaused"),
                ] {
                    if notes.is_empty() {
                        continue;
                    }
                    let schedule = ctx
                        .data_mut(root)?
                        .schedule
                        .as_mut()
                        .ok_or_else(|| ServiceError::internal("missing schedule"))?;
                    let state = schedule.state.get_or_insert_default();
                    state.paused = paused;
                    state.notes.clone_from(notes);
                    if !paused && active::period(schedule).is_none() {
                        return Err(ServiceError::failed_precondition(
                            "unsupported active schedule",
                        ));
                    }
                    completion::log(ctx, root, format!("{verb} via API: {notes}"))?;
                }
                finish_change(ctx, root)?;
                manual::enqueue(ctx, root, patch)
            }
        }
    }
}

pub fn update(
    ctx: &mut MutableContext<'_>,
    root: Handle<Scheduler>,
    request: &UpdateScheduleRequest,
) -> Result<(), ServiceError> {
    let s = ctx.data(root)?;
    if s.workflow_migration.is_some() {
        return Err(ServiceError::unavailable(
            "schedule has a pending migration to workflow; please retry later",
        ));
    }
    if !request.conflict_token.is_empty()
        && request.conflict_token[..] != s.conflict_token.to_le_bytes()
    {
        return Err(ServiceError::failed_precondition(
            "mismatched conflict token",
        ));
    }

    let mut schedule = request
        .schedule
        .clone()
        .ok_or_else(|| ServiceError::invalid_argument("missing schedule"))?;
    schedule.policies.get_or_insert_default();
    let paused = schedule.state.get_or_insert_default().paused;
    let inv = ctx
        .component(root, invoker::INVOKER)?
        .ok_or_else(|| ServiceError::internal("missing invoker"))?;
    let i = ctx.data(inv)?;
    let s = ctx.data(root)?;
    let can_update =
        i.buffered_starts.is_empty() && (paused || active::period(&schedule).is_some());
    #[cfg(feature = "eval-scheduler-chain")]
    let can_update = can_update
        || (buffer::supported(s, i)
            && buffer::importable(i)
            && matches!(i.buffered_starts.as_slice(), [leader, waiter]
                if leader.attempt == 1 && waiter.attempt == -1)
            && request.memo.is_none()
            && request.search_attributes.is_none()
            && s.schedule
                .as_ref()
                .zip(schedule.state.as_ref())
                .is_some_and(|(current, state)| {
                    let mut expected = current.clone();
                    let allowed =
                        state.paused || (state.limited_actions && state.remaining_actions >= 0);
                    let change = expected.state.get_or_insert_default();
                    change.notes = state.notes.clone();
                    change.paused = state.paused;
                    allowed && expected == schedule
                }));
    if schedule.spec.is_none()
        || schedule
            .action
            .as_ref()
            .and_then(|a| a.action.as_ref())
            .is_none()
        || s.info
            .as_ref()
            .is_none_or(|info| !info.running_workflows.is_empty() || info.buffer_size != 0)
        || !can_update
        || !i.cancel_workflows.is_empty()
        || !i.terminate_workflows.is_empty()
    {
        return Err(ServiceError::failed_precondition(
            "unsupported scheduler update state",
        ));
    }
    if request.search_attributes.is_some() || request.memo.is_some() {
        let vis = ctx
            .component(
                root,
                ComponentField::<visibility::Visibility>::new("Visibility"),
            )?
            .ok_or_else(|| ServiceError::internal("missing visibility"))?;
        if let Some(attrs) = &request.search_attributes {
            let mut fields = attrs.indexed_fields.clone();
            fields.retain(|name, _| !temporal_searchattribute::sadefs::is_reserved(name));
            visibility::replace_search_attributes(ctx, vis, fields)?;
        }
        if let Some(memo) = &request.memo {
            visibility::replace_memo(ctx, vis, memo.fields.clone())?;
        }
    }
    ctx.data_mut(root)?.schedule = Some(schedule);
    completion::log(ctx, root, "updated via API".into())?;
    finish_change(ctx, root)
}

fn finish_change(
    ctx: &mut MutableContext<'_>,
    root: Handle<Scheduler>,
) -> Result<(), ServiceError> {
    let now = to_proto_timestamp(ctx.now());
    let s = ctx.data_mut(root)?;
    s.info.get_or_insert_default().update_time = Some(now);
    s.conflict_token = s.conflict_token.wrapping_add(1);
    let generator = ctx
        .component(root, ComponentField::<Generator>::new("Generator"))?
        .ok_or_else(|| ServiceError::internal("missing generator"))?;
    if ctx
        .data(generator)?
        .last_processed_time
        .is_none_or(|t| from_proto_timestamp(Some(&t)) < ctx.now())
    {
        ctx.data_mut(generator)?.last_processed_time = Some(now);
    }
    ctx.data_mut(generator)?.future_action_times.clear();
    completion::log(
        ctx,
        generator,
        "scheduled generatorTask for 0001-01-01T00:00:00Z".into(),
    )?;
    ctx.add_task::<Generate>(
        generator,
        TaskAttributes::immediate(),
        GeneratorTask::default(),
    )
}
