//! Range continuations share the pinned Go Backfillers map and stamped timers.
use super::*;
use crate::component::ComponentMap;
use temporal_common::backoff::{Exponential, RetryPolicy};
use temporal_proto::temporal::{
    api::{schedule::v1::BackfillRequest, workflowservice::v1::ListScheduleMatchingTimesRequest},
    server::chasm::lib::scheduler::proto::v1::{
        BackfillerState, BackfillerTask, GeneratorTask, backfiller_state::Request,
    },
};
use uuid::Uuid;

pub(super) struct Backfiller;
pub(super) struct Resume;
const MAP: ComponentMap<String, Backfiller> = ComponentMap::new("Backfillers");
impl Component for Backfiller {
    type Data = BackfillerState;
    const FIELDS: &'static [&'static str] = &[LOG.name()];
    fn lifecycle_state(_: &Context<'_>, _: Handle<Self>) -> Result<LifecycleState, ServiceError> {
        Ok(LifecycleState::Running)
    }
}
fn invalid() -> ServiceError {
    ServiceError::failed_precondition("invalid scheduler backfill")
}
pub(super) fn enqueue(
    ctx: &mut MutableContext<'_>,
    root: Handle<Scheduler>,
    range: &BackfillRequest,
) -> Result<(), ServiceError> {
    let id = Uuid::new_v4().to_string();
    let h = ctx.insert_component(
        root,
        MAP,
        &id,
        BackfillerState {
            backfill_id: id.clone(),
            request: Some(Request::BackfillRequest(range.clone())),
            task_stamp: 1,
            ..Default::default()
        },
    )?;
    ctx.set_component(h, LOG, EventLog::default())?;
    ctx.add_task::<Resume>(h, TaskAttributes::immediate(), BackfillerTask { stamp: 1 })
}

impl TaskHandler for Resume {
    type Component = Backfiller;
    type Task = BackfillerTask;
}
impl PureTaskHandler for Resume {
    fn validate(
        &self,
        ctx: &Context<'_>,
        h: Handle<Backfiller>,
        _: &TaskInvocation,
        t: &BackfillerTask,
    ) -> Result<bool, ServiceError> {
        let root = ctx.parent::<Scheduler, _>(h)?.ok_or_else(invalid)?;
        let s = ctx.data(root)?;
        let b = ctx.data(h)?;
        Ok(!s.closed
            && s.workflow_migration.is_none()
            && t.stamp == b.task_stamp
            && b.task_stamp > b.attempt)
    }
    fn execute(
        &self,
        ctx: &mut MutableContext<'_>,
        h: Handle<Backfiller>,
        _: &TaskAttributes,
        _: &BackfillerTask,
    ) -> Result<(), ServiceError> {
        let root = ctx.parent::<Scheduler, _>(h)?.ok_or_else(invalid)?;
        let inv = ctx.component(root, invoker::INVOKER)?.ok_or_else(invalid)?;
        let pending = active::pending(&ctx.as_context(), root)?
            .len()
            .saturating_sub(10);
        let max = ctx.scheduler_tweakables().max_buffer_size;
        let max = if max > 0 { max as usize } else { 1000 };
        let keys = ctx.keys(root, MAP)?;
        let limit = (max / 2).saturating_sub(50).saturating_sub(pending) / keys.len().max(1);
        let b = ctx.data(h)?;
        let id = b.backfill_id.clone();
        let uuid = Uuid::parse_str(&id).map_err(|_| invalid())?;
        if ctx.as_context().item(root, MAP, &id)? != Some(h) {
            return Err(invalid());
        }
        let Some(Request::BackfillRequest(range)) = &b.request else {
            return Err(invalid());
        };
        let s = ctx.data(root)?;
        let schedule = s.schedule.as_ref().ok_or_else(invalid)?;
        let policy = manual::check_policy(
            range.overlap_policy,
            schedule
                .policies
                .as_ref()
                .ok_or_else(invalid)?
                .overlap_policy,
            schedule.state.as_ref().is_some_and(|v| v.paused),
        )?;
        let now = ctx.now();
        if limit > 0 {
            let start = range.start_time.ok_or_else(invalid)?;
            let after = b
                .last_processed_time
                .filter(|t| *t != Default::default())
                .unwrap_or_else(|| {
                    to_proto_timestamp(
                        from_proto_timestamp(Some(&start)) - chrono::Duration::milliseconds(1),
                    )
                });
            let query = ListScheduleMatchingTimesRequest {
                start_time: Some(after),
                end_time: range.end_time,
                ..Default::default()
            };
            let mut times = operator::matches(s, &query, limit + 1)?;
            let complete = times.len() <= limit;
            times.truncate(limit);
            let mut starts = Vec::with_capacity(times.len());
            for time in &times {
                let mut action = active::buffered_start(
                    s,
                    s.conflict_token,
                    from_proto_timestamp(Some(time)),
                    Some(uuid),
                )?;
                action.overlap_policy = policy;
                if manual::tracked(policy) {
                    action.attempt = 0;
                }
                starts.push(action);
            }
            if !starts.is_empty() {
                let i = ctx.data_mut(inv)?;
                i.last_processed_time = Some(to_proto_timestamp(now));
                i.buffered_starts.extend(starts);
                manual::select(ctx, root, inv)?;
                retry::add_tasks(ctx, inv)?;
            }
            if complete {
                ctx.remove_item(root, MAP, &id)?;
                let generator = ctx
                    .component(
                        root,
                        ComponentField::<generator::Generator>::new("Generator"),
                    )?
                    .ok_or_else(invalid)?;
                return ctx.add_task::<generator::Generate>(
                    generator,
                    TaskAttributes::immediate(),
                    GeneratorTask::default(),
                );
            }
            ctx.data_mut(h)?.last_processed_time = times.last().copied();
        }
        // Capacity stalls only advance the retry stamp, never the cursor.
        let b = ctx.data_mut(h)?;
        b.attempt = b.attempt.checked_add(1).ok_or_else(invalid)?;
        b.task_stamp = b.task_stamp.checked_add(1).ok_or_else(invalid)?;
        let stamp = b.task_stamp;
        let delay = Exponential::new(Duration::from_secs(1))
            .maximum(Duration::from_secs(60))
            .expiration(Duration::ZERO)
            .next_delay(
                Duration::ZERO,
                u32::try_from(b.attempt).map_err(|_| invalid())?,
                &(),
            )
            .ok_or_else(invalid)?;
        ctx.add_task::<Resume>(
            h,
            TaskAttributes::at(add(now, delay)),
            BackfillerTask { stamp },
        )
    }
}
