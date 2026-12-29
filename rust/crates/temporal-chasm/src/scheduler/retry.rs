//! Starts that failed and are tried again, as in the invoker of Go. The attempt and the end of the
//! backoff are persisted, so that a Go or Rust owner continues where the previous one stopped.
use super::active::{self, Execute};
use super::generator::{Generate, Generator};
use super::invoker::{INVOKER, Invoker};
use super::*;
use chrono::{DateTime, Utc};
use temporal_common::backoff::{Exponential, RetryPolicy};
use temporal_proto::temporal::server::{
    api::schedule::v1::BufferedStart,
    chasm::lib::scheduler::proto::v1::{
        GeneratorTask, InvokerExecuteTask, InvokerProcessBufferTask, InvokerState,
    },
};

/// `InvokerMaxStartAttempts`: the last attempt that sends a request. The next one drops the start.
const MAX_ATTEMPTS: i64 = 10;

/// An attempt to start a workflow, and the configured retry policy.
#[derive(Clone, Copy, Debug)]
pub struct Attempt {
    pub number: i64,
    pub time: DateTime<Utc>,
    pub initial_interval: Duration,
    pub maximum_interval: Duration,
}

impl Attempt {
    pub fn exhausted(&self) -> bool {
        self.number > MAX_ATTEMPTS
    }

    /// The end of the backoff after a failure, or `None` if the start is not tried again.
    pub fn retry_at(&self, error: &ServiceError) -> Option<prost_types::Timestamp> {
        let late = matches!(error.kind(), ErrorKind::DeadlineExceeded);
        if self.exhausted() || !(late || error.is_service_transient()) {
            return None;
        }
        let policy = Exponential::new(self.initial_interval)
            .maximum(self.maximum_interval)
            .expiration(Duration::ZERO);
        let attempt = u32::try_from(self.number).ok()?;
        // Go adds its "done" value of -1ns without looking at it.
        let delay = policy
            .next_delay(Duration::ZERO, attempt, error)
            .unwrap_or(Duration::from_nanos(-1));
        Some(to_proto_timestamp(add(self.time, delay)))
    }
}

pub(super) fn eligible(i: &InvokerState, b: &BufferedStart) -> bool {
    b.attempt > 0
        && b.run_id.is_empty()
        && from_proto_timestamp(b.backoff_time.as_ref())
            <= from_proto_timestamp(i.last_processed_time.as_ref())
}

/// Records that the attempt failed. A start without a next attempt is dropped. As in Go it is not
/// counted as an action or as missed, and a limited schedule does not get the action back.
pub fn record_failure(
    ctx: &mut MutableContext<'_>,
    root: Handle<Scheduler>,
    request_id: &str,
    attempt: i64,
    retry_at: Option<prost_types::Timestamp>,
) -> Result<(), ServiceError> {
    if active::request(&ctx.as_context(), root)?.request_id != request_id {
        return Err(ServiceError::unavailable("scheduler start changed"));
    }
    let inv = ctx
        .component(root, INVOKER)?
        .ok_or_else(|| ServiceError::internal("missing invoker"))?;
    let starts = &mut ctx.data_mut(inv)?.buffered_starts;
    if starts[0].attempt != attempt {
        return Err(ServiceError::unavailable("scheduler attempt changed"));
    }
    if retry_at.is_some() {
        starts[0].attempt += 1;
        starts[0].backoff_time = retry_at;
        return add_tasks(ctx, inv);
    }
    starts.clear();
    // The next action may be due already.
    let generator = ctx
        .component(root, ComponentField::<Generator>::new("Generator"))?
        .ok_or_else(|| ServiceError::internal("missing generator"))?;
    ctx.add_task::<Generate>(
        generator,
        TaskAttributes::immediate(),
        GeneratorTask::default(),
    )
}

/// `addTasks` for at most one start, which has been processed.
fn add_tasks(ctx: &mut MutableContext<'_>, inv: Handle<Invoker>) -> Result<(), ServiceError> {
    let i = ctx.data(inv)?;
    let Some(b) = i.buffered_starts.first() else {
        return Ok(());
    };
    if eligible(i, b) {
        return ctx.add_task::<Execute>(
            inv,
            TaskAttributes::immediate(),
            InvokerExecuteTask::default(),
        );
    }
    let at = from_proto_timestamp(b.backoff_time.as_ref());
    ctx.add_task::<Process>(
        inv,
        TaskAttributes::at(at),
        InvokerProcessBufferTask::default(),
    )
}

/// Ends the backoff of a start. Selecting starts by their overlap policy is not ported.
pub(super) struct Process;
impl TaskHandler for Process {
    type Component = Invoker;
    type Task = InvokerProcessBufferTask;
}
impl PureTaskHandler for Process {
    fn validate(
        &self,
        ctx: &Context<'_>,
        h: Handle<Invoker>,
        invocation: &TaskInvocation,
        #[allow(unused)] task: &InvokerProcessBufferTask,
    ) -> Result<bool, ServiceError> {
        let i = ctx.data(h)?;
        #[cfg(feature = "eval-scheduler-chain")]
        if !i.buffered_starts.is_empty() && i.buffered_starts.iter().all(buffer::manual) {
            return buffer::Process.validate(ctx, h, invocation, task);
        }
        let root = ctx
            .parent::<Scheduler, _>(h)?
            .ok_or_else(|| ServiceError::internal("invoker without scheduler"))?;
        if ctx.data(root)?.workflow_migration.is_some() {
            return Ok(false);
        }
        let mark = i.last_processed_time.as_ref();
        Ok(match (invocation.attributes.scheduled_time, mark) {
            (Some(time), Some(_)) => time > from_proto_timestamp(mark),
            _ => true,
        })
    }

    fn execute(
        &self,
        ctx: &mut MutableContext<'_>,
        h: Handle<Invoker>,
        #[allow(unused)] attributes: &TaskAttributes,
        #[allow(unused)] task: &InvokerProcessBufferTask,
    ) -> Result<(), ServiceError> {
        #[cfg(feature = "eval-scheduler-chain")]
        if !ctx.data(h)?.buffered_starts.is_empty()
            && ctx.data(h)?.buffered_starts.iter().all(buffer::manual)
        {
            return buffer::Process.execute(ctx, h, attributes, task);
        }
        let i = ctx.data(h)?;
        if !i.buffered_starts.is_empty() {
            let root = ctx
                .parent::<Scheduler, _>(h)?
                .ok_or_else(|| ServiceError::internal("invoker without scheduler"))?;
            active::request(&ctx.as_context(), root)?;
        } else if !i.cancel_workflows.is_empty() || !i.terminate_workflows.is_empty() {
            return Err(ServiceError::failed_precondition("pending invoker work"));
        }
        let now = to_proto_timestamp(ctx.now());
        ctx.data_mut(h)?.last_processed_time = Some(now);
        add_tasks(ctx, h)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        component_ref::ComponentRef,
        context::Intent,
        live::{Tree, tests::Backend},
        registry::Registry,
        task::SideEffectTaskHandler,
    };
    use prost::Message;
    use std::{collections::BTreeSet, fs, sync::Arc};
    use temporal_common::error::RpcStatus;
    use temporal_persistence::manager::execution::ChasmNode;
    use temporal_proto::temporal::{
        api::{common::v1::WorkflowType, workflowservice::v1::StartWorkflowExecutionRequest},
        server::{
            api::persistence::v1::{ChasmComponentAttributes, chasm_node_metadata},
            chasm::lib::scheduler::proto::v1::SchedulerMigrationState,
        },
    };

    const GENERATOR: ComponentField<Generator> = ComponentField::new("Generator");

    fn take<M: Message + Default>(data: &mut &[u8]) -> M {
        M::decode_length_delimited(data).unwrap()
    }

    /// The types of the persisted side effects, and the types and times of the timers.
    fn tasks(attributes: &ChasmComponentAttributes) -> (BTreeSet<u32>, Vec<(u32, DateTime<Utc>)>) {
        let timers = attributes.pure_tasks.iter();
        (
            attributes
                .side_effect_tasks
                .iter()
                .map(|t| t.type_id)
                .collect(),
            timers
                .map(|t| (t.type_id, from_proto_timestamp(t.scheduled_time.as_ref())))
                .collect(),
        )
    }

    fn attributes(node: &ChasmNode) -> &ChasmComponentAttributes {
        match node.metadata.attributes.as_ref() {
            Some(chasm_node_metadata::Attributes::ComponentAttributes(a)) => a,
            other => panic!("unexpected attributes {other:?}"),
        }
    }

    fn state(tree: &Tree, backend: &Backend) -> (SchedulerMigrationState, bool) {
        tree.read::<Scheduler, _>(backend, &ComponentRef::default(), |ctx, root| {
            let inv = ctx.component(root, INVOKER)?.unwrap();
            let generator = ctx.component(root, GENERATOR)?.unwrap();
            let state = SchedulerMigrationState {
                scheduler_state: Some(ctx.data(root)?.clone()),
                generator_state: Some(ctx.data(generator)?.clone()),
                invoker_state: Some(ctx.data(inv)?.clone()),
                ..Default::default()
            };
            let task = InvokerExecuteTask::default();
            Ok((
                state,
                Execute.validate(ctx, inv, &TaskInvocation::default(), &task)?,
            ))
        })
        .unwrap()
    }

    fn starts(state: &SchedulerMigrationState) -> &[BufferedStart] {
        &state.invoker_state.as_ref().unwrap().buffered_starts
    }

    fn new_start(state: &SchedulerMigrationState, old: &str) -> Option<BufferedStart> {
        assert!(starts(state).iter().all(|b| b.request_id != old));
        starts(state).first().map(|b| BufferedStart {
            desired_time: None,
            ..b.clone()
        })
    }

    /// Starts that Go buffered, sent, and failed or finished: the state before and after each task,
    /// the request, the persisted tasks, and the state after Go's generator ran. Rust continues from
    /// each state of Go with the same outcome.
    #[test]
    #[ignore = "requires Go scheduler retry fixtures"]
    fn go_starts_are_tried_again_and_dropped_as_in_go() {
        let data = fs::read(format!("{}.retries", std::env::var("CHASM_IDS").unwrap())).unwrap();
        let mut data = data.as_slice();
        let mut registry = Registry::default();
        registry.register(library()).unwrap();
        let registry = Arc::new(registry);
        let mut backend = Backend::new(false);
        let reference = ComponentRef::default();
        let (mut rows, mut retried, mut dropped, mut refused, mut next_actions) = (0, 0, 0, 0, 0);
        while !data.is_empty() {
            let mut interval =
                || from_proto_duration(Some(&take::<prost_types::Duration>(&mut data)));
            let (initial_interval, maximum_interval) = (interval(), interval());
            let kind = take::<WorkflowType>(&mut data).name;
            let now = from_proto_timestamp(Some(&take(&mut data)));
            let error = ServiceError::from_status(take::<RpcStatus>(&mut data));
            let expected_request = take::<StartWorkflowExecutionRequest>(&mut data);
            let before = take::<SchedulerMigrationState>(&mut data);
            let after = take::<SchedulerMigrationState>(&mut data);
            let go_tasks = tasks(&take(&mut data));
            let next = take::<SchedulerMigrationState>(&mut data);
            let start = starts(&before)[0].clone();
            let row = format!("row {rows}: {kind} at {now} with {error:?}: {start:?}");
            rows += 1;

            backend.now = now;
            let root = before.scheduler_state.clone().unwrap();
            let mut tree = Tree::create::<Scheduler>(registry.clone(), &backend, root).unwrap();
            tree.update::<Scheduler, _>(&mut backend, &reference, Intent::Progress, |ctx, root| {
                ctx.set_component(root, GENERATOR, before.generator_state.clone().unwrap())?;
                let state = before.invoker_state.clone().unwrap();
                let inv = ctx.set_component(root, INVOKER, state)?;
                if kind == "process" {
                    add_tasks(ctx, inv)?;
                }
                Ok(())
            })
            .unwrap();
            let mut nodes = tree.close(&mut backend, None).unwrap().updated;
            backend.commit();
            let mut tree = Tree::load(registry.clone(), &backend, nodes.clone()).unwrap();
            let request = tree.read::<Scheduler, _>(&backend, &reference, active::request);
            let (loaded, valid) = state(&tree, &backend);
            assert_eq!(loaded, before, "{row}");

            if kind == "refuse" {
                assert!(starts(&before).len() > 1);
                assert!(!valid && request.is_err(), "{row}");
                for step in 0..3 {
                    let mut tree = Tree::load(registry.clone(), &backend, nodes.clone()).unwrap();
                    let result = tree.update::<Scheduler, _>(
                        &mut backend,
                        &reference,
                        Intent::Progress,
                        |ctx, root| {
                            let inv = ctx.component(root, INVOKER)?.unwrap();
                            let generator = ctx.component(root, GENERATOR)?.unwrap();
                            let now = TaskAttributes::immediate();
                            match step {
                                0 => active::generate(ctx, root, generator, inv),
                                1 => Process.execute(ctx, inv, &now, &Default::default()),
                                _ => record_failure(ctx, root, &start.request_id, 1, None),
                            }
                        },
                    );
                    assert!(result.is_err(), "{row}");
                }
                refused += 1;
                continue;
            }

            // The request does not depend on the backoff.
            let request = request.expect(&row);
            assert_eq!(request.request_id, start.request_id, "{row}");
            if kind == "process" {
                assert!(!valid, "{row}");
                assert_eq!(tree.run_due_pure_tasks(&mut backend, now).unwrap(), 1);
                nodes.extend(tree.close(&mut backend, None).unwrap().updated);
                backend.commit();
                let tree = Tree::load(registry.clone(), &backend, nodes.clone()).unwrap();
                assert_eq!(state(&tree, &backend), (after, true), "{row}");
                assert_eq!(tasks(attributes(&nodes["Invoker"])), go_tasks, "{row}");
                continue;
            }

            assert!(valid, "{row}");
            let attempt = Attempt {
                number: start.attempt,
                time: now,
                initial_interval,
                maximum_interval,
            };
            let sent = expected_request != Default::default();
            assert_eq!(attempt.exhausted(), !sent, "{row}");
            if sent {
                assert_eq!(request, expected_request, "{row}");
            }
            tree.update::<Scheduler, _>(&mut backend, &reference, Intent::Progress, |ctx, root| {
                match &error {
                    Some(error) => {
                        let at = attempt.retry_at(error);
                        record_failure(ctx, root, &start.request_id, attempt.number, at)
                    }
                    None => {
                        let result = BufferedStart {
                            request_id: request.request_id.clone(),
                            workflow_id: request.workflow_id.clone(),
                            run_id: "run".into(),
                            start_time: Some(to_proto_timestamp(now)),
                            ..Default::default()
                        };
                        invoker::record_successes(ctx, root, &[result]).map(|_| ())
                    }
                }
            })
            .unwrap();
            nodes.extend(tree.close(&mut backend, None).unwrap().updated);
            backend.commit();
            let mut tree = Tree::load(registry.clone(), &backend, nodes.clone()).unwrap();
            let (mut actual, valid) = state(&tree, &backend);
            let rust_tasks = tasks(attributes(&nodes["Invoker"]));

            // After a success Go buffers the next actions at once, so the first start can be another.
            let go = starts(&after).first();
            if let Some(go) = go.filter(|go| go.request_id == start.request_id) {
                assert_eq!(go.attempt, start.attempt + 1, "{row}");
                assert!(!valid, "{row}");
                let doubled = initial_interval.as_nanos() << (start.attempt - 1);
                let longest = doubled.min(maximum_interval.as_nanos());
                let rust = starts(&actual)[0].clone();
                for (b, tasks) in [(go, &go_tasks), (&rust, &rust_tasks)] {
                    let end = from_proto_timestamp(b.backoff_time.as_ref());
                    let delay = (end - now).num_nanoseconds().unwrap();
                    assert!(delay >= longest / 10 * 8 - 1 && delay <= longest, "{row}");
                    assert!(tasks.0.is_empty(), "{row}");
                    assert_eq!(tasks.1[0].1, end, "{row}");
                }
                let types = |tasks: &[(u32, _)]| tasks.iter().map(|t| t.0).collect::<Vec<_>>();
                assert_eq!(types(&rust_tasks.1), types(&go_tasks.1), "{row}");
                // Only the jitter differs.
                let invoker = actual.invoker_state.as_mut().unwrap();
                invoker.buffered_starts[0].backoff_time = go.backoff_time;
                assert_eq!(actual, after, "{row}");
                retried += 1;

                // The generator leaves the start alone and comes back after the backoff.
                tree.update::<Scheduler, _>(
                    &mut backend,
                    &reference,
                    Intent::Progress,
                    |ctx, root| {
                        let inv = ctx.component(root, INVOKER)?.unwrap();
                        let generator = ctx.component(root, GENERATOR)?.unwrap();
                        active::generate(ctx, root, generator, inv)
                    },
                )
                .unwrap();
                let updated = tree.close(&mut backend, None).unwrap().updated;
                backend.commit();
                let (deferred, _) = state(&tree, &backend);
                assert_eq!(starts(&deferred), std::slice::from_ref(&rust), "{row}");
                let root = deferred.scheduler_state.as_ref().unwrap();
                assert_eq!(root, after.scheduler_state.as_ref().unwrap(), "{row}");
                if active::fresh(root.schedule.as_ref().unwrap()) {
                    let backoff = from_proto_timestamp(rust.backoff_time.as_ref());
                    let wake = backoff.max(now + chrono::Duration::seconds(1));
                    let timers = tasks(attributes(&updated["Generator"])).1;
                    assert_eq!(timers.last().unwrap().1, wake, "{row}");
                }
                continue;
            }

            // Go has the next actions when its generator runs. Rust buffers the first of them.
            let new = new_start(&actual, &start.request_id);
            assert_eq!(new, new_start(&next, &start.request_id), "{row}");
            let remaining = |state: &SchedulerMigrationState| {
                let root = state.scheduler_state.as_ref().unwrap();
                let schedule = root.schedule.as_ref().unwrap();
                schedule.state.as_ref().unwrap().remaining_actions
            };
            let limited = remaining(&before) > 0;
            let taken = i64::from(limited && new.is_some());
            assert_eq!(remaining(&actual), remaining(&before) - taken, "{row}");
            let info = |state: &SchedulerMigrationState| {
                let root = state.scheduler_state.as_ref().unwrap();
                let mut info = root.info.clone().unwrap();
                info.future_action_times.clear();
                info
            };
            assert_eq!(info(&actual), info(&next), "{row}");
            dropped += usize::from(error.is_some());
            next_actions += usize::from(new.is_some());
        }
        assert_eq!(rows, 652);
        assert!(retried > 0 && dropped > 0 && refused > 0 && next_actions > 0);
    }
}
