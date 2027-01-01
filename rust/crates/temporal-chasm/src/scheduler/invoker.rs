//! Successful invoker results. The RPC itself remains disabled until callback reconciliation.
use super::generator::{Generate, Generator};
use super::*;
use std::collections::{HashMap, HashSet};
use temporal_proto::temporal::{
    api::{
        common::v1::WorkflowExecution,
        enums::v1::{ScheduleOverlapPolicy, WorkflowExecutionStatus},
        schedule::v1::ScheduleActionResult,
    },
    server::{
        api::schedule::v1::BufferedStart,
        chasm::lib::scheduler::proto::v1::{GeneratorTask, InvokerState},
    },
};

pub(super) struct Invoker;
pub(super) const INVOKER: ComponentField<Invoker> = ComponentField::new("Invoker");
impl Component for Invoker {
    type Data = InvokerState;
    const FIELDS: &'static [&'static str] = &[LOG.name()];
    fn lifecycle_state(_: &Context<'_>, _: Handle<Self>) -> Result<LifecycleState, ServiceError> {
        Ok(LifecycleState::Running)
    }
}

// A recorded run is history or callback-tracked work, never a new start.
pub(super) fn settled(i: &InvokerState) -> bool {
    i.cancel_workflows.is_empty()
        && i.terminate_workflows.is_empty()
        && i.buffered_starts.iter().all(|b| {
            #[cfg(feature = "eval-scheduler-chain")]
            if buffer::manual(b) && b.run_id.is_empty() && (-1..=1).contains(&b.attempt) {
                return true;
            }
            (!b.run_id.is_empty() && (b.completed.is_some() || b.has_callback))
                || (b.completed.is_some() && b.has_callback && b.attempt > 0)
        })
}

#[derive(Default, Debug, PartialEq, Eq)]
pub struct Recorded {
    pub started: i64,
    pub duplicates: usize,
}

/// Apply a complete batch of successful RPC responses under the scheduler lease.
/// Reject partial batches requiring the unported deferred-start path.
/// Never increment action_count merely because a result was delivered again.
pub fn record_successes(
    ctx: &mut MutableContext<'_>,
    root: Handle<Scheduler>,
    results: &[BufferedStart],
) -> Result<Recorded, ServiceError> {
    let handle = ctx
        .component(root, INVOKER)?
        .ok_or_else(|| ServiceError::internal("missing invoker"))?;
    let scheduler = ctx.data(root)?;
    let active = scheduler
        .schedule
        .as_ref()
        .and_then(active::period)
        .is_some();
    let supported = active;
    #[cfg(feature = "eval-scheduler-chain")]
    let supported = supported
        || buffer::supported(scheduler, ctx.data(handle)?)
        || outbound::due(scheduler, ctx.data(handle)?);
    if scheduler.closed
        || scheduler.sentinel
        || scheduler.workflow_migration.is_some()
        || !scheduler
            .schedule
            .as_ref()
            .and_then(|s| s.state.as_ref())
            .is_some_and(|s| s.paused || supported)
    {
        return Err(ServiceError::failed_precondition(
            "unsupported scheduler execution",
        ));
    }
    if active {
        active::pending(&ctx.as_context(), root)?;
    }
    let mut state = ctx.data(handle)?.clone();
    // Go indexes results by request ID, with the last result winning within a batch.
    let by_id: HashMap<_, _> = results.iter().map(|r| (r.request_id.as_str(), r)).collect();
    let mut seen = HashSet::new();
    let mut outcome = Recorded::default();
    let mut recent = Vec::new();
    let mut latest = ctx.data(root)?.last_event_time;
    for b in &mut state.buffered_starts {
        let Some(result) = by_id.get(b.request_id.as_str()) else {
            continue;
        };
        if b.request_id.is_empty() || !seen.insert(b.request_id.clone()) {
            return Err(ServiceError::failed_precondition(
                "ambiguous invoker request ID",
            ));
        }
        if !b.run_id.is_empty() {
            outcome.duplicates += 1;
            continue;
        }
        let Some(time) = result.start_time else {
            return Err(ServiceError::invalid_argument("missing start time"));
        };
        if result.run_id.is_empty() || b.attempt <= 0 || result.workflow_id != b.workflow_id {
            return Err(ServiceError::failed_precondition("invalid invoker result"));
        }
        outcome.started += 1;
        if latest.is_none_or(|old| (old.seconds, old.nanos) < (time.seconds, time.nanos)) {
            latest = Some(time);
        }
        if b.overlap_policy == ScheduleOverlapPolicy::AllowAll as i32 {
            recent.push(ScheduleActionResult {
                schedule_time: b.actual_time,
                actual_time: Some(time),
                start_workflow_result: Some(WorkflowExecution {
                    workflow_id: b.workflow_id.clone(),
                    run_id: result.run_id.clone(),
                }),
                start_workflow_status: WorkflowExecutionStatus::Running as i32,
            });
        } else {
            b.run_id.clone_from(&result.run_id);
            b.start_time = Some(time);
            b.has_callback = true;
        }
    }
    if outcome.started == 0 {
        return Ok(outcome);
    }
    state
        .buffered_starts
        .retain(|b| !b.run_id.is_empty() || !seen.contains(&b.request_id));
    // The others of an active schedule are waiting for an attempt.
    #[cfg(feature = "eval-scheduler-chain")]
    let active = active || buffer::automatic(scheduler, &state);
    if !active && !settled(&state) && active::pending(&ctx.as_context(), root).is_err() {
        return Err(ServiceError::failed_precondition("pending invoker work"));
    }
    let generator = ctx
        .component(root, ComponentField::<Generator>::new("Generator"))?
        .ok_or_else(|| ServiceError::internal("missing generator"))?;
    let scheduler = ctx.data_mut(root)?;
    let info = scheduler
        .info
        .as_mut()
        .ok_or_else(|| ServiceError::internal("missing schedule info"))?;
    info.action_count = info
        .action_count
        .checked_add(outcome.started)
        .ok_or_else(|| ServiceError::internal("action count overflow"))?;
    if !recent.is_empty() {
        info.recent_actions.extend(recent);
        info.recent_actions
            .sort_by_key(|a| from_proto_timestamp(a.actual_time.as_ref()));
        info.recent_actions
            .drain(..info.recent_actions.len().saturating_sub(10));
    }
    scheduler.last_event_time = latest;
    *ctx.data_mut(handle)? = state;
    ctx.add_task::<Generate>(
        generator,
        TaskAttributes::immediate(),
        GeneratorTask::default(),
    )?;
    Ok(outcome)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        component_ref::ComponentRef,
        context::Intent,
        live::{Tree, tests::Backend},
        registry::Registry,
    };
    use prost::Message;
    use std::{fs, sync::Arc};
    use temporal_proto::temporal::server::chasm::lib::scheduler::proto::v1::{
        GeneratorState, SchedulerMigrationState,
    };

    #[test]
    #[ignore = "requires Go scheduler invoker fixtures"]
    fn record_then_restart_and_replay_go_results() {
        let base = std::env::var("CHASM_IDS").unwrap();
        let read = |name: &str| fs::read(format!("{base}.invoker.{name}")).unwrap();
        let input = SchedulerMigrationState::decode(read("input").as_slice()).unwrap();
        let expected = SchedulerMigrationState::decode(read("expected").as_slice()).unwrap();
        let results = InvokerState::decode(read("results").as_slice()).unwrap();
        let mut backend = Backend::new(false);
        let mut registry = Registry::default();
        registry.register(library()).unwrap();
        let registry = Arc::new(registry);
        let mut tree =
            Tree::create::<Scheduler>(registry.clone(), &backend, input.scheduler_state.unwrap())
                .unwrap();
        let reference = ComponentRef::default();
        tree.update::<Scheduler, _>(&mut backend, &reference, Intent::Progress, |ctx, root| {
            ctx.set_component(root, INVOKER, input.invoker_state.unwrap())?;
            ctx.set_component(
                root,
                ComponentField::<Generator>::new("Generator"),
                GeneratorState::default(),
            )?;
            Ok(())
        })
        .unwrap();
        let mut nodes = tree.close(&mut backend, None).unwrap().updated;
        backend.commit();
        for expected_counts in [
            Recorded {
                started: 13,
                duplicates: 0,
            },
            Recorded {
                started: 0,
                duplicates: 1,
            },
        ] {
            let mut tree = Tree::load(registry.clone(), &backend, nodes.clone()).unwrap();
            let counts = tree
                .update::<Scheduler, _>(&mut backend, &reference, Intent::Progress, |ctx, root| {
                    record_successes(ctx, root, &results.buffered_starts)
                })
                .unwrap();
            assert_eq!(counts, expected_counts);
            nodes.extend(tree.close(&mut backend, None).unwrap().updated);
            backend.commit();
            let tree = Tree::load(registry.clone(), &backend, nodes.clone()).unwrap();
            let actual = tree
                .read::<Scheduler, _>(&backend, &reference, |ctx, root| {
                    let inv = ctx.component(root, INVOKER)?.unwrap();
                    Ok(SchedulerMigrationState {
                        scheduler_state: Some(ctx.data(root)?.clone()),
                        invoker_state: Some(ctx.data(inv)?.clone()),
                        ..Default::default()
                    })
                })
                .unwrap();
            assert_eq!(actual, expected);
            fs::write(format!("{base}.invoker.rust"), actual.encode_to_vec()).unwrap();
        }
    }
}
