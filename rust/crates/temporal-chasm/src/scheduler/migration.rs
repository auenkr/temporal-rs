//! Construct a paused scheduler without arming any workflow execution tasks.
use super::*;
use super::{
    generator::{Generate, Generator},
    invoker::INVOKER,
};
use crate::{component::DataField, visibility};
use temporal_proto::temporal::server::chasm::lib::scheduler::proto::v1::{
    GeneratorTask, SchedulerMigrationState,
};

/// Completed retained starts are history. Even a single incomplete run
/// requires callback reconciliation or dispatch before V1 can relinquish it.
pub fn can_migrate(input: &SchedulerMigrationState) -> bool {
    let Some(s) = &input.scheduler_state else {
        return false;
    };
    let Some(schedule) = &s.schedule else {
        return false;
    };
    let Some(i) = &input.invoker_state else {
        return false;
    };
    !s.closed
        && !s.sentinel
        && s.workflow_migration.is_none()
        && schedule.state.as_ref().is_some_and(|state| state.paused)
        && schedule
            .action
            .as_ref()
            .and_then(|a| a.action.as_ref())
            .is_some()
        && schedule.spec.is_some()
        && s.info
            .as_ref()
            .is_some_and(|info| info.running_workflows.is_empty() && info.buffer_size == 0)
        && input.generator_state.is_some()
        && input.backfillers.is_empty()
        && i.cancel_workflows.is_empty()
        && i.terminate_workflows.is_empty()
        && i.buffered_starts
            .iter()
            .all(|b| b.completed.is_some() && !b.run_id.is_empty() && b.attempt > 0)
}

pub fn initialize_migration(
    ctx: &mut MutableContext<'_>,
    root: Handle<Scheduler>,
    input: &SchedulerMigrationState,
    migrated: bool,
) -> Result<(), ServiceError> {
    let generator = input
        .generator_state
        .as_ref()
        .ok_or_else(|| ServiceError::invalid_argument("missing generator state"))?;
    let invoker = input
        .invoker_state
        .as_ref()
        .ok_or_else(|| ServiceError::invalid_argument("missing invoker state"))?;
    let now = ctx.now();
    let state = ctx.data_mut(root)?;
    state
        .schedule
        .as_mut()
        .ok_or_else(|| ServiceError::invalid_argument("missing schedule"))?
        .policies
        .get_or_insert_default();
    if generator.last_processed_time.is_none() {
        state.info.get_or_insert_default().create_time = Some(to_proto_timestamp(now));
    }
    ctx.set_data(
        root,
        DataField::new("LastCompletionResult"),
        input.last_completion_result.clone().unwrap_or_default(),
    )?;
    let log = if migrated {
        EventLog {
            events: vec![Event {
                time: Some(to_proto_timestamp(now)),
                message: "created via migration from V1".into(),
            }],
        }
    } else {
        EventLog::default()
    };
    ctx.set_component(root, LOG, log)?;
    let inv = ctx.set_component(root, INVOKER, invoker.clone())?;
    #[cfg(feature = "eval-scheduler-chain")]
    if buffer::supported(ctx.data(root)?, invoker) && buffer::importable(invoker) {
        if invoker.buffered_starts[0].attempt == 1 {
            if invoker
                .buffered_starts
                .iter()
                .any(|start| start.attempt == 0)
            {
                buffer::schedule(ctx, inv)?;
            }
            retry::add_tasks(ctx, inv)?;
        } else {
            if invoker.buffered_starts[0].attempt == -1 {
                ctx.data_mut(inv)?.buffered_starts[0].attempt = 0;
            }
            buffer::schedule(ctx, inv)?;
        }
    }
    ctx.set_component(inv, LOG, EventLog::default())?;
    let g = ctx.set_component(
        root,
        ComponentField::<Generator>::new("Generator"),
        generator.clone(),
    )?;
    ctx.set_component(g, LOG, EventLog::default())?;
    visibility::create(
        ctx,
        root,
        ComponentField::new("Visibility"),
        input.search_attributes.clone(),
        input.memo.clone(),
    )?;
    ctx.add_task::<Generate>(g, TaskAttributes::immediate(), GeneratorTask::default())
}
