//! A paused generator advances time without buffering workflow starts.
use super::invoker::{INVOKER, settled};
use super::*;
use temporal_proto::temporal::server::chasm::lib::scheduler::proto::v1::{
    GeneratorState, GeneratorTask,
};
use temporal_schedule::{DEFAULT_WARN_ITERATIONS, SpecBuilder};

pub(super) struct Generator;
pub(super) struct Generate;
impl Component for Generator {
    type Data = GeneratorState;
    const FIELDS: &'static [&'static str] = &[LOG.name()];
    fn lifecycle_state(_: &Context<'_>, _: Handle<Self>) -> Result<LifecycleState, ServiceError> {
        Ok(LifecycleState::Running)
    }
}
impl TaskHandler for Generate {
    type Component = Generator;
    type Task = GeneratorTask;
}

fn watermark(g: &GeneratorState) -> chrono::DateTime<chrono::Utc> {
    from_proto_timestamp(g.last_processed_time.as_ref())
        .max(from_proto_timestamp(g.last_processed_task_time.as_ref()))
}

impl PureTaskHandler for Generate {
    fn validate(
        &self,
        ctx: &Context<'_>,
        h: Handle<Generator>,
        invocation: &TaskInvocation,
        _: &GeneratorTask,
    ) -> Result<bool, ServiceError> {
        let mark = watermark(ctx.data(h)?);
        Ok(invocation
            .attributes
            .scheduled_time
            .is_none_or(|time| time > mark))
    }

    fn execute(
        &self,
        ctx: &mut MutableContext<'_>,
        h: Handle<Generator>,
        _: &TaskAttributes,
        _: &GeneratorTask,
    ) -> Result<(), ServiceError> {
        let root = ctx
            .parent::<Scheduler, _>(h)?
            .ok_or_else(|| ServiceError::internal("generator without scheduler"))?;
        let invoker = ctx
            .component(root, INVOKER)?
            .ok_or_else(|| ServiceError::internal("missing invoker"))?;
        let s = ctx.data(root)?;
        let schedule = s
            .schedule
            .as_ref()
            .ok_or_else(|| ServiceError::internal("missing schedule"))?;
        let state = schedule
            .state
            .as_ref()
            .ok_or_else(|| ServiceError::internal("missing schedule state"))?;
        if active::period(schedule).is_some() {
            return active::generate(ctx, root, h, invoker);
        }
        let manual_only = state.paused;
        #[cfg(feature = "eval-scheduler-chain")]
        let manual_only = manual_only || buffer::supported(s, ctx.data(invoker)?);
        #[cfg(feature = "eval-scheduler-chain")]
        if !manual_only {
            return super::outbound::generate(ctx, root, h, invoker);
        }
        if !manual_only
            || s.sentinel
            || s.closed
            || s.workflow_migration.is_some()
            || !settled(ctx.data(invoker)?)
        {
            return Err(ServiceError::failed_precondition(
                "unsupported scheduler execution",
            ));
        }
        let info = s
            .info
            .as_ref()
            .ok_or_else(|| ServiceError::internal("missing schedule info"))?;
        let now = ctx.now();
        let g = ctx.data(h)?;
        let start = from_proto_timestamp(info.update_time.as_ref())
            .max(from_proto_timestamp(g.last_processed_time.as_ref()));
        let end = now.max(start);
        let mark = end.max(watermark(g));
        let seed = format!("{}-{}", s.namespace_id, s.schedule_id);
        let spec = SpecBuilder::new(|| DEFAULT_WARN_ITERATIONS, || 14 * 86400)
            .compile(
                schedule
                    .spec
                    .as_ref()
                    .ok_or_else(|| ServiceError::internal("missing schedule spec"))?,
            )
            .map_err(|e| ServiceError::internal(e.to_string()))?;
        let count = if state.limited_actions {
            state.remaining_actions.clamp(0, 10) as usize
        } else {
            10
        };
        let mut future = Vec::with_capacity(count);
        let cursor = if !state.paused && state.remaining_actions > 0 {
            start
        } else {
            end
        };
        let mut after = cursor;
        let mut next = None;
        for i in 0..count.max(1) {
            let Some((_, fire)) = spec
                .next_time(&seed, after)
                .map_err(|_| ServiceError::internal("schedule compute limit"))?
                .times
            else {
                break;
            };
            if fire <= end {
                return Err(ServiceError::failed_precondition(
                    "automatic action due during manual scheduler handover",
                ));
            }
            next.get_or_insert(fire);
            if i < count {
                future.push(to_proto_timestamp(fire));
            }
            after = fire;
        }
        let retained = ctx
            .data(invoker)?
            .buffered_starts
            .iter()
            .filter_map(|b| b.start_time)
            .max_by_key(|t| (t.seconds, t.nanos));
        let latest = [
            s.last_event_time,
            info.create_time,
            info.update_time,
            retained,
        ]
        .into_iter()
        .flatten()
        .max_by_key(|t| (t.seconds, t.nanos));
        let s = ctx.data_mut(root)?;
        s.last_event_time = latest;
        s.idle_close_time = None;
        let g = ctx.data_mut(h)?;
        g.last_processed_time = Some(to_proto_timestamp(cursor));
        g.last_processed_task_time = Some(to_proto_timestamp(mark));
        g.future_action_times = future;
        let log = match ctx.component(h, LOG)? {
            Some(l) => l,
            None => ctx.set_component(h, LOG, EventLog::default())?,
        };
        let mut messages = vec!["generatorTask executed".to_owned()];
        if let Some(fire) = next {
            let earliest = chrono::DateTime::from_timestamp_millis(mark.timestamp_millis() + 1)
                .ok_or_else(|| ServiceError::internal("generator time overflow"))?;
            let wake = fire.max(earliest);
            messages.push(format!(
                "scheduled generatorTask for {}",
                wake.format("%Y-%m-%dT%H:%M:%SZ")
            ));
            ctx.add_task::<Generate>(h, TaskAttributes::at(wake), GeneratorTask::default())?;
        }
        let events = &mut ctx.data_mut(log)?.events;
        events.extend(messages.into_iter().map(|message| Event {
            time: Some(to_proto_timestamp(now)),
            message,
        }));
        events.drain(..events.len().saturating_sub(30));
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
    use temporal_proto::temporal::api::schedule::v1::{
        IntervalSpec, Schedule, ScheduleSpec, ScheduleState,
    };
    use temporal_proto::temporal::server::chasm::lib::scheduler::proto::v1::InvokerState;

    #[test]
    fn duplicate_generator_delivery_after_restart_does_not_advance_twice() {
        let mut registry = Registry::default();
        registry.register(library()).unwrap();
        let registry = Arc::new(registry);
        let mut backend = Backend::new(false);
        let mut tree = Tree::create::<Scheduler>(
            registry.clone(),
            &backend,
            SchedulerState {
                schedule: Some(Schedule {
                    state: Some(ScheduleState {
                        paused: true,
                        ..Default::default()
                    }),
                    spec: Some(ScheduleSpec {
                        interval: vec![IntervalSpec {
                            interval: Some(to_proto_duration(Duration::from_secs(10))),
                            ..Default::default()
                        }],
                        ..Default::default()
                    }),
                    ..Default::default()
                }),
                info: Some(Default::default()),
                ..Default::default()
            },
        )
        .unwrap();
        const GEN: ComponentField<Generator> = ComponentField::new("Generator");
        tree.update::<Scheduler, _>(
            &mut backend,
            &ComponentRef::default(),
            Intent::Progress,
            |ctx, root| {
                ctx.set_component(root, INVOKER, InvokerState::default())?;
                let h = ctx.set_component(
                    root,
                    GEN,
                    GeneratorState {
                        last_processed_time: Some(to_proto_timestamp(seconds(0))),
                        ..Default::default()
                    },
                )?;
                ctx.add_task::<Generate>(
                    h,
                    TaskAttributes::at(seconds(10)),
                    GeneratorTask::default(),
                )
            },
        )
        .unwrap();
        let mut nodes = tree.close(&mut backend, None).unwrap().updated;
        backend.commit();
        for tick in [10, 20] {
            let mut tree = Tree::load(registry.clone(), &backend, nodes.clone()).unwrap();
            backend.now = seconds(tick);
            assert_eq!(
                tree.run_due_pure_tasks(&mut backend, seconds(tick))
                    .unwrap(),
                1
            );
            nodes.extend(tree.close(&mut backend, None).unwrap().updated);
            backend.commit();
            let mut tree = Tree::load(registry.clone(), &backend, nodes.clone()).unwrap();
            assert_eq!(
                tree.run_due_pure_tasks(&mut backend, seconds(tick))
                    .unwrap(),
                0
            );
            tree.read::<Scheduler, _>(&backend, &ComponentRef::default(), |ctx, root| {
                let g = ctx.data(ctx.component(root, GEN)?.unwrap())?;
                assert_eq!(g.future_action_times.len(), 10);
                assert_eq!(
                    g.future_action_times[0],
                    to_proto_timestamp(seconds(tick + 10))
                );
                Ok(())
            })
            .unwrap();
        }
    }
}
