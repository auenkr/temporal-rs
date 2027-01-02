//! Scheduler components, reservations and guarded timer processing.
use crate::component::{Component, ComponentField, Handle, LifecycleState};
use crate::context::{Context, MutableContext};
use crate::registry::{ComponentType, Library};
use crate::task::{PureTaskHandler, TaskAttributes, TaskHandler, TaskInvocation};
use crate::type_id::generate_type_id;
use temporal_common::{
    clock::add,
    error::{ErrorKind, ServiceError},
    go::Duration,
    timestamp::{from_proto_duration, from_proto_timestamp, to_proto_duration, to_proto_timestamp},
};
use temporal_proto::temporal::server::chasm::lib::scheduler::proto::v1::{
    Event, EventLog, SchedulerIdleTask, SchedulerState,
};

pub mod active;
pub mod reverse;
mod start;
pub use start::start_request;
#[cfg(feature = "eval-scheduler-dispatch")]
pub use start::{dispatch, isolated_target};
#[cfg(feature = "eval-scheduler-chain")]
mod buffer;
mod completion;
#[cfg(feature = "eval-scheduler-chain")]
pub mod outbound;
pub use completion::handle_completion;
mod generator;
mod manual;
mod operator;
pub use manual::manual_request_id;
mod backfill;
pub use operator::{Change, matching_times, update};
mod listing;
mod migration;
pub use listing::list_info;
pub use listing::{describe_hourly, isolated_hourly};
pub use migration::{can_migrate, initialize_migration};
pub mod invoker;
pub mod retry;

/// The part of Go's `Tweakables` that is ported.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Tweakables {
    pub default_catchup_window: Duration,
    pub min_catchup_window: Duration,
    /// Unlimited unless positive.
    pub max_buffer_size: i64,
    /// The default unless positive.
    pub max_actions_per_execution: i64,
    /// `EnableGeneratorJitterFix`
    pub generator_jitter_fix: bool,
}

impl Default for Tweakables {
    fn default() -> Self {
        Self {
            default_catchup_window: Duration::from_hours(365 * 24),
            min_catchup_window: Duration::from_secs(10),
            max_buffer_size: 1000,
            max_actions_per_execution: 5,
            generator_jitter_fix: true,
        }
    }
}

pub fn archetype() -> u32 {
    generate_type_id("scheduler.scheduler")
}
pub fn library() -> Library {
    Library::new("scheduler")
        .component(ComponentType::new::<backfill::Backfiller>("backfiller"))
        .task(crate::task::TaskType::pure("backfill", backfill::Resume))
        .task(crate::task::TaskType::pure("processBuffer", retry::Process))
        .task(crate::task::TaskType::side_effect(
            "migrateToWorkflow",
            reverse::Export,
        ))
        .task(crate::task::TaskType::side_effect(
            "execute",
            active::Execute,
        ))
        .component(ComponentType::new::<Scheduler>("scheduler"))
        .component(ComponentType::new::<Log>("eventlog"))
        .component(ComponentType::new::<generator::Generator>("generator"))
        .component(ComponentType::new::<invoker::Invoker>("invoker"))
        .task(crate::task::TaskType::pure("generate", generator::Generate))
        .task(crate::task::TaskType::pure("idle", Idle))
}
pub struct Scheduler;
struct Log;
struct Idle;
const LOG: ComponentField<Log> = ComponentField::new("EventLog");

impl Component for Scheduler {
    fn terminate(
        ctx: &mut MutableContext<'_>,
        this: Handle<Self>,
        _: &crate::component::TerminateRequest,
    ) -> Result<(), ServiceError> {
        let state = ctx.data_mut(this)?;
        if state.closed {
            return Err(ServiceError::failed_precondition("schedule closed"));
        }
        state.closed = true;
        Ok(())
    }

    fn search_attributes(
        ctx: &Context<'_>,
        this: Handle<Self>,
    ) -> Result<Option<Vec<crate::search_attribute::SearchAttribute>>, ServiceError> {
        listing::attributes(ctx, this).map(Some)
    }
    fn memo(
        ctx: &Context<'_>,
        this: Handle<Self>,
    ) -> Result<Option<prost_types::Any>, ServiceError> {
        list_info(ctx, this)?
            .as_ref()
            .map(prost_types::Any::from_msg)
            .transpose()
            .map_err(|e| ServiceError::internal(e.to_string()))
    }
    type Data = SchedulerState;
    const FIELDS: &'static [&'static str] = &[
        LOG.name(),
        "Generator",
        "Invoker",
        "Backfillers",
        "LastCompletionResult",
        "Visibility",
    ];
    fn lifecycle_state(
        ctx: &Context<'_>,
        this: Handle<Self>,
    ) -> Result<LifecycleState, ServiceError> {
        Ok(if ctx.data(this)?.closed {
            LifecycleState::Completed
        } else {
            LifecycleState::Running
        })
    }
}
impl Component for Log {
    type Data = EventLog;
    fn lifecycle_state(_: &Context<'_>, _: Handle<Self>) -> Result<LifecycleState, ServiceError> {
        Ok(LifecycleState::Running)
    }
}

pub fn reserve(ctx: &mut MutableContext<'_>, root: Handle<Scheduler>) -> Result<(), ServiceError> {
    let now = ctx.now();
    ctx.data_mut(root)?.info.get_or_insert_default().create_time = Some(to_proto_timestamp(now));
    ctx.set_component(root, LOG, EventLog::default())?;
    let ttl = Duration::from_secs(15 * 60);
    ctx.add_task::<Idle>(
        root,
        TaskAttributes::at(add(now, ttl)),
        SchedulerIdleTask {
            idle_time_total: Some(to_proto_duration(ttl)),
        },
    )
}

impl TaskHandler for Idle {
    type Component = Scheduler;
    type Task = SchedulerIdleTask;
}

impl PureTaskHandler for Idle {
    fn validate(
        &self,
        ctx: &Context<'_>,
        root: Handle<Scheduler>,
        invocation: &TaskInvocation,
        task: &SchedulerIdleTask,
    ) -> Result<bool, ServiceError> {
        let s = ctx.data(root)?;
        if !s.sentinel || s.closed {
            return Ok(false);
        }
        let Some(created) = s.info.as_ref().and_then(|info| info.create_time.as_ref()) else {
            return Ok(false);
        };
        let deadline = add(
            from_proto_timestamp(Some(created)),
            from_proto_duration(task.idle_time_total.as_ref()),
        );
        Ok(invocation
            .attributes
            .scheduled_time
            .is_some_and(|at| at >= deadline))
    }
    fn execute(
        &self,
        ctx: &mut MutableContext<'_>,
        root: Handle<Scheduler>,
        _: &TaskAttributes,
        _: &SchedulerIdleTask,
    ) -> Result<(), ServiceError> {
        let log = match ctx.component(root, LOG)? {
            Some(log) => log,
            None => ctx.set_component(root, LOG, EventLog::default())?,
        };
        let now = ctx.now();
        ctx.data_mut(log)?.events.push(Event {
            time: Some(to_proto_timestamp(now)),
            message: "schedule closed from idle timer".into(),
        });
        ctx.data_mut(root)?.closed = true;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        component_ref::ComponentRef,
        context::Intent,
        live::{
            Tree,
            tests::{Backend, seconds},
        },
        registry::Registry,
    };
    use std::sync::Arc;

    #[test]
    fn idle_task_survives_reload_and_closes_only_at_the_deadline() {
        let mut registry = Registry::default();
        registry.register(library()).unwrap();
        let registry = Arc::new(registry);
        let mut backend = Backend::new(false);
        let mut tree = Tree::create::<Scheduler>(
            registry.clone(),
            &backend,
            SchedulerState {
                sentinel: true,
                ..Default::default()
            },
        )
        .unwrap();
        tree.update(
            &mut backend,
            &ComponentRef::default(),
            Intent::Progress,
            reserve,
        )
        .unwrap();
        let nodes = tree.close(&mut backend, None).unwrap().updated;
        backend.commit();
        let mut tree = Tree::load(registry, &backend, nodes).unwrap();
        backend.now = seconds(899);
        assert_eq!(
            tree.run_due_pure_tasks(&mut backend, seconds(899)).unwrap(),
            0
        );
        backend.now = seconds(900);
        assert_eq!(
            tree.run_due_pure_tasks(&mut backend, seconds(900)).unwrap(),
            1
        );
        tree.close(&mut backend, None).unwrap();
        assert!(
            tree.read::<Scheduler, _>(&backend, &ComponentRef::default(), |ctx, h| Ok(ctx
                .data(h)?
                .closed))
                .unwrap()
        );
        assert_eq!(
            tree.run_due_pure_tasks(&mut backend, seconds(901)).unwrap(),
            0
        );
    }
}
