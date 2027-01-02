//! Starts that failed and are tried again, as in the invoker of Go. The attempt and the end of the
//! backoff are persisted, so that a Go or Rust owner continues where the previous one stopped.
use super::active::{self, Execute};
use super::invoker::{INVOKER, Invoker};
use super::*;
use chrono::{DateTime, Utc};
use std::collections::HashMap;
use temporal_common::backoff::{Exponential, RetryPolicy};
use temporal_proto::temporal::{
    api::workflowservice::v1::StartWorkflowExecutionRequest,
    server::{
        api::schedule::v1::BufferedStart,
        chasm::lib::scheduler::proto::v1::{
            InvokerExecuteTask, InvokerProcessBufferTask, InvokerState,
        },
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

pub fn eligible(i: &InvokerState, b: &BufferedStart) -> bool {
    b.attempt > 0
        && b.run_id.is_empty()
        && from_proto_timestamp(b.backoff_time.as_ref())
            <= from_proto_timestamp(i.last_processed_time.as_ref())
}

/// What became of one attempt.
#[derive(Clone, Debug)]
pub struct Outcome {
    pub request: StartWorkflowExecutionRequest,
    pub attempt: i64,
    /// The run and its start time, or the end of the backoff if the start is tried again.
    pub result: Result<BufferedStart, Option<prost_types::Timestamp>>,
}

/// Records the outcomes of one task, and returns whether any of them was new. A start without a
/// next attempt is dropped. As in Go it is not counted as an action or as missed, and a limited
/// schedule does not get the action back.
pub fn record(
    ctx: &mut MutableContext<'_>,
    root: Handle<Scheduler>,
    outcomes: Vec<Outcome>,
) -> Result<bool, ServiceError> {
    #[cfg(feature = "eval-scheduler-chain")]
    if ctx
        .data(root)?
        .schedule_id
        .starts_with("chain-reverse-retry-")
    {
        let [outcome] = outcomes.as_slice() else {
            return Err(ServiceError::failed_precondition(
                "expected one tracked retry",
            ));
        };
        if outbound::request(&ctx.as_context(), root, true)? != outcome.request {
            return Err(ServiceError::unavailable(
                "tracked scheduler request changed",
            ));
        }
        let inv = ctx
            .component(root, INVOKER)?
            .ok_or_else(|| ServiceError::internal("missing invoker"))?;
        let [start] = ctx.data_mut(inv)?.buffered_starts.as_mut_slice() else {
            return Err(ServiceError::failed_precondition("expected a single start"));
        };
        if start.attempt != outcome.attempt || start.completed.is_some() {
            return Ok(false);
        }
        match outcome.result {
            Err(Some(at)) => {
                start.attempt += 1;
                start.backoff_time = Some(at);
                add_tasks(ctx, inv)?;
            }
            Err(None) => ctx.data_mut(inv)?.buffered_starts.clear(),
            Ok(_) => return Err(ServiceError::internal("unexpected tracked success")),
        }
        return Ok(true);
    }
    let starts = active::pending(&ctx.as_context(), root)?;
    let mut failed = HashMap::new();
    let mut succeeded = Vec::new();
    for outcome in outcomes {
        let id = &outcome.request.request_id;
        // Another delivery of the task can have recorded the start or its failure already.
        let Some(start) = starts.iter().find(|b| b.request_id == *id) else {
            continue;
        };
        if !start.run_id.is_empty() {
            continue;
        }
        if active::dispatch_request(&ctx.as_context(), root, start)? != outcome.request {
            return Err(ServiceError::unavailable("scheduler request changed"));
        }
        match outcome.result {
            Ok(result) => succeeded.push(result),
            Err(retry_at) if start.attempt == outcome.attempt => {
                failed.insert(id.clone(), retry_at);
            }
            Err(_) => {}
        }
    }
    if failed.is_empty() && succeeded.is_empty() {
        return Ok(false);
    }
    let inv = ctx
        .component(root, INVOKER)?
        .ok_or_else(|| ServiceError::internal("missing invoker"))?;
    ctx.data_mut(inv)?
        .buffered_starts
        .retain_mut(|b| match failed.get(&b.request_id) {
            Some(None) => false,
            Some(retry_at) => {
                b.attempt += 1;
                b.backoff_time = *retry_at;
                true
            }
            None => true,
        });
    // This also runs the generator. Go does not run it for a dropped start, but relies on its timer.
    invoker::record_successes(ctx, root, &succeeded)?;
    manual::select(ctx, root, inv)?;
    add_tasks(ctx, inv)?;
    Ok(true)
}

/// `addTasks` for starts that `ProcessBuffer` has readied.
pub(super) fn add_tasks(
    ctx: &mut MutableContext<'_>,
    inv: Handle<Invoker>,
) -> Result<(), ServiceError> {
    let i = ctx.data(inv)?;
    let processed = from_proto_timestamp(i.last_processed_time.as_ref());
    let backoff = i
        .buffered_starts
        .iter()
        .filter(|b| b.attempt > 0 && b.run_id.is_empty() && b.completed.is_none())
        .map(|b| from_proto_timestamp(b.backoff_time.as_ref()))
        .filter(|at| *at > processed)
        .min();
    let ready = i.buffered_starts.iter().any(|b| eligible(i, b));
    if let Some(at) = backoff {
        ctx.add_task::<Process>(
            inv,
            TaskAttributes::at(at),
            InvokerProcessBufferTask::default(),
        )?;
    }
    if ready {
        ctx.add_task::<Execute>(
            inv,
            TaskAttributes::immediate(),
            InvokerExecuteTask::default(),
        )?;
    }
    Ok(())
}

/// Ends the backoff of starts. Selecting starts by their overlap policy is not ported.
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
        if !i.buffered_starts.is_empty() && buffer::tracked(ctx, h)? {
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
        if !ctx.data(h)?.buffered_starts.is_empty() && buffer::tracked(&ctx.as_context(), h)? {
            return buffer::Process.execute(ctx, h, attributes, task);
        }
        let i = ctx.data(h)?;
        if !i.buffered_starts.is_empty() {
            let root = ctx
                .parent::<Scheduler, _>(h)?
                .ok_or_else(|| ServiceError::internal("invoker without scheduler"))?;
            #[cfg(feature = "eval-scheduler-chain")]
            if ctx
                .data(root)?
                .schedule_id
                .starts_with("chain-reverse-retry-")
            {
                let now = to_proto_timestamp(ctx.now());
                ctx.data_mut(h)?.last_processed_time = Some(now);
                // Require the same paused one-shot request and a due backoff.
                outbound::request(&ctx.as_context(), root, true)?;
                return add_tasks(ctx, h);
            }
            active::pending(&ctx.as_context(), root)?;
            manual::select(ctx, root, h)?;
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
    use super::super::generator::Generator;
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
        api::{
            common::v1::WorkflowType, enums::v1::ScheduleOverlapPolicy, schedule::v1::ScheduleInfo,
        },
        server::{
            api::persistence::v1::{ChasmComponentAttributes, chasm_node_metadata},
            chasm::lib::scheduler::proto::v1::{GeneratorState, SchedulerMigrationState},
        },
    };

    const GENERATOR: ComponentField<Generator> = ComponentField::new("Generator");

    fn take<M: Message + Default>(data: &mut &[u8]) -> M {
        M::decode_length_delimited(data).unwrap()
    }

    /// The types of the side effects, and the first timer after a time.
    fn tasks(
        attributes: &ChasmComponentAttributes,
        after: DateTime<Utc>,
    ) -> (BTreeSet<u32>, Option<DateTime<Utc>>) {
        let effects = attributes.side_effect_tasks.iter().map(|t| t.type_id);
        let timers = attributes.pure_tasks.iter();
        let timers = timers.map(|t| from_proto_timestamp(t.scheduled_time.as_ref()));
        (effects.collect(), timers.filter(|at| *at > after).min())
    }

    fn attributes(node: &ChasmNode) -> &ChasmComponentAttributes {
        match node.metadata.attributes.as_ref() {
            Some(chasm_node_metadata::Attributes::ComponentAttributes(a)) => a,
            other => panic!("unexpected attributes {other:?}"),
        }
    }

    fn load(
        registry: &Arc<Registry>,
        backend: &mut Backend,
        state: &SchedulerMigrationState,
    ) -> Tree {
        let root = state.scheduler_state.clone().unwrap();
        let mut tree = Tree::create::<Scheduler>(registry.clone(), backend, root).unwrap();
        tree.update::<Scheduler, _>(
            backend,
            &ComponentRef::default(),
            Intent::Progress,
            |ctx, root| {
                ctx.set_component(root, GENERATOR, state.generator_state.clone().unwrap())?;
                let state = state.invoker_state.clone().unwrap();
                let inv = ctx.set_component(root, INVOKER, state)?;
                add_tasks(ctx, inv)
            },
        )
        .unwrap();
        tree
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

    fn fresh(state: &SchedulerMigrationState) -> bool {
        let root = state.scheduler_state.as_ref().unwrap();
        active::fresh(root.schedule.as_ref().unwrap())
    }

    /// Without what Rust does not keep like Go: the idle deadline, the display of future actions
    /// before the budget is updated, the mark of a schedule without actions, and the desired time.
    fn comparable(mut state: SchedulerMigrationState) -> SchedulerMigrationState {
        let fresh = fresh(&state);
        let root = state.scheduler_state.as_mut().unwrap();
        root.last_event_time = None;
        root.idle_close_time = None;
        root.info.as_mut().unwrap().future_action_times.clear();
        let generator = state.generator_state.as_mut().unwrap();
        generator.future_action_times.clear();
        if !fresh {
            generator.last_processed_time = None;
        }
        for b in &mut state.invoker_state.as_mut().unwrap().buffered_starts {
            b.desired_time = None;
        }
        state
    }

    /// States that are not dispatched here. Nothing may be generated, sent or recorded in them.
    fn refuse_others(registry: &Arc<Registry>, before: &SchedulerMigrationState, row: &str) {
        let first = |change: fn(&mut BufferedStart)| {
            let mut state = before.clone();
            change(&mut state.invoker_state.as_mut().unwrap().buffered_starts[0]);
            state
        };
        let mut states = vec![
            first(|b| b.attempt = 0),
            first(|b| b.attempt = -1),
            first(|b| b.run_id = "run".into()),
            first(|b| b.manual = true),
            first(|b| b.has_callback = true),
            first(|b| b.overlap_policy = ScheduleOverlapPolicy::BufferAll as i32),
            first(|b| b.actual_time.as_mut().unwrap().seconds += 1),
            first(|b| b.actual_time.as_mut().unwrap().seconds += 1_000_000),
        ];
        let mut cancel = before.clone();
        let invoker = cancel.invoker_state.as_mut().unwrap();
        invoker.cancel_workflows.push(Default::default());
        states.push(cancel);
        for state in states {
            for step in 0..4 {
                let mut backend = Backend::new(false);
                let mut tree = load(registry, &mut backend, &state);
                let result = tree.update::<Scheduler, _>(
                    &mut backend,
                    &ComponentRef::default(),
                    Intent::Progress,
                    |ctx, root| {
                        let inv = ctx.component(root, INVOKER)?.unwrap();
                        let generator = ctx.component(root, GENERATOR)?.unwrap();
                        let now = TaskAttributes::immediate();
                        match step {
                            0 => active::generate(ctx, root, generator, inv),
                            1 => Process.execute(ctx, inv, &now, &Default::default()),
                            2 => active::requests(&ctx.as_context(), root).map(|_| ()),
                            _ => record(ctx, root, Vec::new()).map(|_| ()),
                        }
                    },
                );
                assert!(result.is_err(), "step {step} of {state:?} in {row}");
            }
        }
        // An ID that this schedule cannot have.
        let state = first(|b| b.request_id = "other".into());
        let root = state.scheduler_state.as_ref().unwrap();
        assert!(active::request(root, &starts(&state)[0]).is_err(), "{row}");
    }

    /// Go's generator with a jitter, or without one in the persisted spec. Each row continues from
    /// the mark that Go left. Starts that wait for each other are only compared by their first one.
    #[test]
    #[ignore = "requires Go scheduler jitter fixtures"]
    fn jittered_actions_as_in_go() {
        let data = fs::read(format!("{}.jitter", std::env::var("CHASM_IDS").unwrap())).unwrap();
        let mut data = data.as_slice();
        let mut registry = Registry::default();
        registry.register(library()).unwrap();
        let registry = Arc::new(registry);
        let mut backend = Backend::new(false);
        let (mut rows, mut moved, mut missed, mut early) = (0, 0, 0, 0);
        while !data.is_empty() {
            backend.scheduler = active::tests::tweakables(&mut data);
            backend.scheduler.generator_jitter_fix =
                take::<prost_types::Duration>(&mut data).seconds == 1;
            let before = take::<SchedulerMigrationState>(&mut data);
            let now = from_proto_timestamp(Some(&take(&mut data)));
            let go_starts = take::<InvokerState>(&mut data).buffered_starts;
            let info = take::<ScheduleInfo>(&mut data);
            let go_generator = take::<GeneratorState>(&mut data);
            let wakeup = from_proto_timestamp(Some(&take(&mut data)));
            let fix = backend.scheduler.generator_jitter_fix;
            let row = format!("row {rows}, {fix}: {before:?} at {now}");
            rows += 1;

            backend.now = now;
            let mut tree = load(&registry, &mut backend, &before);
            let mut nodes = tree.close(&mut backend, None).unwrap().updated;
            backend.commit();
            let mut tree = Tree::load(registry.clone(), &backend, nodes.clone()).unwrap();
            tree.update::<Scheduler, _>(
                &mut backend,
                &ComponentRef::default(),
                Intent::Progress,
                |ctx, root| {
                    let inv = ctx.component(root, INVOKER)?.unwrap();
                    let generator = ctx.component(root, GENERATOR)?.unwrap();
                    active::generate(ctx, root, generator, inv)
                },
            )
            .expect(&row);
            nodes.extend(tree.close(&mut backend, None).unwrap().updated);
            backend.commit();
            let tree = Tree::load(registry.clone(), &backend, nodes.clone()).unwrap();
            let (after, _) = state(&tree, &backend);

            let policy = before.scheduler_state.as_ref().unwrap().schedule.as_ref();
            let all = policy.unwrap().policies.unwrap().overlap_policy != 0;
            let mut actual = starts(&after).to_vec();
            for b in &mut actual {
                b.attempt = 0;
                b.desired_time = None;
            }
            let compared = if all {
                go_starts.len()
            } else {
                go_starts.len().min(1)
            };
            assert_eq!(actual[..compared], go_starts[..compared], "{row}");
            assert!(actual.iter().all(|b| go_starts.contains(b)), "{row}");
            let counts = after.scheduler_state.as_ref().unwrap().info.as_ref();
            let count = counts.unwrap().missed_catchup_window;
            assert_eq!(count, info.missed_catchup_window, "{row}");
            let generator = after.generator_state.as_ref().unwrap();
            assert_eq!(
                generator.last_processed_time, go_generator.last_processed_time,
                "{row}"
            );
            assert_eq!(
                generator.future_action_times, go_generator.future_action_times,
                "{row}"
            );
            let timer = tasks(attributes(&nodes["Generator"]), now).1;
            assert_eq!(timer, (wakeup > now).then_some(wakeup), "{row}");

            let requests = tree
                .read::<Scheduler, _>(&backend, &ComponentRef::default(), active::requests)
                .expect(&row);
            assert_eq!(requests.len(), compared.min(5), "{row}");
            for (request, start) in requests.iter().zip(&go_starts) {
                assert_eq!(request.request_id, start.request_id, "{row}");
                assert_eq!(request.workflow_id, start.workflow_id, "{row}");
            }
            let differs = |b: &&BufferedStart| b.nominal_time != b.actual_time;
            moved += go_starts.iter().filter(differs).count();
            missed += count;
            // The boundary is over, but not the jitter.
            let boundary = wakeup.timestamp() - wakeup.timestamp().rem_euclid(7);
            early += usize::from(wakeup > now && boundary <= now.timestamp());
        }
        assert_eq!(rows, 7 * 2 * 2 * 2 * 2 * 39);
        assert!(moved > 0 && missed > 0 && early > 0);
    }

    /// What Go's generator, `ProcessBuffer` and `Execute` make of schedules whose starts fail, with
    /// many of them waiting at once: the calls, and the state and persisted tasks around each task.
    /// Rust continues from each state of Go to the same one.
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
        let id = |name| crate::type_id::generate_type_id(name);
        let ready_effects = BTreeSet::from([id("scheduler.execute")]);
        let (mut rows, mut retried, mut dropped, mut started) = (0, 0, 0, 0);
        let (mut most_waiting, mut most_buffered, mut most_sent, mut expired) = (0, 0, 0, 0);
        let mut overruns = 0;
        while !data.is_empty() {
            let mut interval =
                || from_proto_duration(Some(&take::<prost_types::Duration>(&mut data)));
            let (initial_interval, maximum_interval) = (interval(), interval());
            let kind = take::<WorkflowType>(&mut data).name;
            let now = from_proto_timestamp(Some(&take(&mut data)));
            let count = take::<prost_types::Duration>(&mut data).seconds;
            let mut calls: HashMap<_, _> = (0..count)
                .map(|_| {
                    let request = take::<StartWorkflowExecutionRequest>(&mut data);
                    let error = ServiceError::from_status(take::<RpcStatus>(&mut data));
                    (request.request_id.clone(), (request, error))
                })
                .collect();
            let before = take::<SchedulerMigrationState>(&mut data);
            let after = take::<SchedulerMigrationState>(&mut data);
            let go_invoker = take::<ChasmComponentAttributes>(&mut data);
            let go_generator = take::<ChasmComponentAttributes>(&mut data);
            let waiting = starts(&before).len();
            let row = format!("row {rows}: {kind} at {now} with {waiting} starts");
            if rows % 50 == 0 && (1..100).contains(&waiting) && fresh(&before) {
                refuse_others(&registry, &before, &row);
            }
            rows += 1;

            backend.now = now;
            let mut nodes = {
                let mut tree = load(&registry, &mut backend, &before);
                tree.close(&mut backend, None).unwrap().updated
            };
            backend.commit();
            let mut tree = Tree::load(registry.clone(), &backend, nodes.clone()).unwrap();
            let (loaded, valid) = state(&tree, &backend);
            assert_eq!(loaded, before, "{row}");
            assert!(valid || kind != "execute", "{row}");
            let mut failed = HashMap::new();
            match kind.as_str() {
                "generate" => tree
                    .update::<Scheduler, _>(
                        &mut backend,
                        &reference,
                        Intent::Progress,
                        |ctx, root| {
                            let inv = ctx.component(root, INVOKER)?.unwrap();
                            let generator = ctx.component(root, GENERATOR)?.unwrap();
                            active::generate(ctx, root, generator, inv)
                        },
                    )
                    .expect(&row),
                "process" => {
                    let run = tree.run_due_pure_tasks(&mut backend, now).expect(&row);
                    assert_eq!(run, 1, "{row}");
                }
                "execute" => {
                    let requests = tree
                        .read::<Scheduler, _>(&backend, &reference, active::requests)
                        .expect(&row);
                    assert!(!requests.is_empty(), "{row}");
                    most_sent = most_sent.max(requests.len());
                    let mut outcomes = Vec::new();
                    for request in requests {
                        let start = starts(&before)
                            .iter()
                            .find(|b| b.request_id == request.request_id)
                            .unwrap();
                        let attempt = Attempt {
                            number: start.attempt,
                            time: now,
                            initial_interval,
                            maximum_interval,
                        };
                        let call = calls.remove(&request.request_id);
                        assert_eq!(attempt.exhausted(), call.is_none(), "{row}: {start:?}");
                        let result = match call {
                            Some((expected, error)) => {
                                assert_eq!(request, expected, "{row}");
                                match error {
                                    Some(error) => Err(attempt.retry_at(&error)),
                                    None => Ok(BufferedStart {
                                        request_id: request.request_id.clone(),
                                        workflow_id: request.workflow_id.clone(),
                                        run_id: "run".into(),
                                        start_time: Some(to_proto_timestamp(now)),
                                        ..Default::default()
                                    }),
                                }
                            }
                            None => Err(None),
                        };
                        match &result {
                            Ok(_) => {
                                started += 1;
                                let root = before.scheduler_state.as_ref().unwrap();
                                let policies = root.schedule.as_ref().unwrap().policies.as_ref();
                                let window =
                                    active::catchup_window(policies.unwrap(), Default::default());
                                let fire = from_proto_timestamp(start.actual_time.as_ref());
                                expired += usize::from(now > add(fire, window));
                            }
                            Err(None) => dropped += 1,
                            Err(Some(_)) => {
                                retried += 1;
                                failed.insert(request.request_id.clone(), start.attempt);
                            }
                        }
                        outcomes.push(Outcome {
                            request,
                            attempt: attempt.number,
                            result,
                        });
                    }
                    assert!(calls.is_empty(), "{row}: Go sent {calls:?}");
                    // A delivery that lost the race changes nothing.
                    let stale = outcomes
                        .iter()
                        .filter(|o| o.result.is_err())
                        .map(|o| Outcome {
                            attempt: o.attempt - 1,
                            ..o.clone()
                        });
                    let stale: Vec<_> = stale.collect();
                    let mut record = |outcomes: Vec<Outcome>| {
                        tree.update::<Scheduler, _>(
                            &mut backend,
                            &reference,
                            Intent::Progress,
                            |ctx, root| record(ctx, root, outcomes),
                        )
                        .expect(&row)
                    };
                    assert!(!record(stale), "{row}");
                    assert!(record(outcomes.clone()), "{row}");
                    assert!(!record(outcomes), "{row}");
                }
                other => panic!("unexpected task {other}"),
            }
            nodes.extend(tree.close(&mut backend, None).unwrap().updated);
            backend.commit();
            let tree = Tree::load(registry.clone(), &backend, nodes.clone()).unwrap();
            let (mut actual, valid) = state(&tree, &backend);

            // Each side has its own timers and its own jitter.
            let sides = [
                (&after, &go_invoker, &go_generator, false),
                (
                    &actual,
                    attributes(&nodes["Invoker"]),
                    attributes(&nodes["Generator"]),
                    true,
                ),
            ];
            for (state, invoker, generator, rust) in sides {
                let i = state.invoker_state.as_ref().unwrap();
                let processed = from_proto_timestamp(i.last_processed_time.as_ref());
                let ends = i.buffered_starts.iter();
                let ends = ends.map(|b| from_proto_timestamp(b.backoff_time.as_ref()));
                let end = ends.filter(|at| *at > processed).min();
                let (effects, timer) = tasks(invoker, processed);
                let ready = i.buffered_starts.iter().any(|b| eligible(i, b));
                assert_eq!(
                    effects == ready_effects,
                    ready,
                    "{row}, {rust}: {effects:?}"
                );
                assert_eq!(valid, ready, "{row}, {rust}");
                // Go can miss a later timer while a start is ready. The result of that start arms it.
                if rust || !ready {
                    assert_eq!(timer, end, "{row}, {rust}");
                }
                if kind == "generate" && fresh(state) {
                    let next = (now.timestamp().div_euclid(10) + 1) * 10;
                    let next = DateTime::from_timestamp(next, 0);
                    assert_eq!(tasks(generator, now).1, next, "{row}, {rust}");
                }
                for b in &i.buffered_starts {
                    let Some(attempt) = failed.get(&b.request_id) else {
                        continue;
                    };
                    assert_eq!(b.attempt, attempt + 1, "{row}, {rust}");
                    let doubled = initial_interval.as_nanos() << (attempt - 1);
                    let longest = doubled.min(maximum_interval.as_nanos());
                    let delay = from_proto_timestamp(b.backoff_time.as_ref()) - now;
                    let delay = delay.num_nanoseconds().unwrap();
                    assert!(
                        delay >= longest / 10 * 8 - 1 && delay <= longest,
                        "{row}, {rust}"
                    );
                }
            }
            assert_eq!(starts(&actual).len(), starts(&after).len(), "{row}");
            let invoker = actual.invoker_state.as_mut().unwrap();
            for (b, go) in invoker.buffered_starts.iter_mut().zip(starts(&after)) {
                if failed.contains_key(&b.request_id) {
                    b.backoff_time = go.backoff_time;
                }
            }
            let root = after.scheduler_state.as_ref().unwrap();
            overruns += usize::from(root.info.as_ref().unwrap().buffer_dropped > 0);
            most_buffered = most_buffered.max(starts(&after).len());
            if starts(&after).len() < 1000 {
                most_waiting = most_waiting.max(starts(&after).len());
            }
            assert_eq!(comparable(actual), comparable(after), "{row}");
        }
        println!(
            "{rows} rows, {started} started, {expired} after their window, {retried} retried, \
             {dropped} dropped, {most_waiting} waiting, {most_sent} sent together"
        );
        assert!(rows > 2000 && started > 100 && retried > 1000 && dropped > 100);
        assert!(expired > 20 && most_waiting >= 25 && most_sent == 5);
        assert!(most_buffered == 1000 && overruns > 0);
    }
}
