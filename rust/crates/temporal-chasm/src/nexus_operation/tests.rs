//! `go_transactions` runs the same steps as `evals/chasm/nexus_operation_test.go.txt`, which records
//! everything that Go persists.

use std::sync::Arc;

use temporal_common::backoff;
use temporal_common::timestamp::to_proto_duration;
use temporal_proto::temporal::api::common::v1::link;
use temporal_proto::temporal::api::failure::v1::CanceledFailureInfo;
use temporal_proto::temporal::server::chasm::lib::callbacks::proto::v1 as pb;

use super::*;
use crate::component_ref::ComponentRef;
use crate::context::Intent;
use crate::live::Tree;
use crate::live::tests::{Backend, Line, Step, base, compare, node_lines, seconds, sort};
use crate::registry::Registry;

type Result<T, E = ServiceError> = std::result::Result<T, E>;

struct Store;

const OP: ComponentField<Operation> = ComponentField::new("Op");

impl Component for Store {
    type Data = OperationState;

    const FIELDS: &'static [&'static str] = &[OP.name()];

    fn lifecycle_state(_ctx: &Context<'_>, _this: Handle<Self>) -> Result<LifecycleState> {
        Ok(LifecycleState::Running)
    }
}

/// Go's `mockStoreComponent`.
struct Calls;

impl OperationStore for Calls {
    fn on_started(
        &self,
        ctx: &mut MutableContext<'_>,
        _store: NodeId,
        operation: Handle<Operation>,
        token: String,
        time: Option<DateTime<Utc>>,
        _links: Vec<Link>,
    ) -> Result<()> {
        let event = Event {
            time,
            ..Default::default()
        };
        start(ctx, operation, event, token)
    }

    fn on_completed(
        &self,
        ctx: &mut MutableContext<'_>,
        _store: NodeId,
        operation: Handle<Operation>,
        result: Option<Payload>,
        _links: Vec<Link>,
    ) -> Result<()> {
        succeed(ctx, operation, Event::default(), result)
    }

    fn on_failed(
        &self,
        ctx: &mut MutableContext<'_>,
        _store: NodeId,
        operation: Handle<Operation>,
        cause: Failure,
    ) -> Result<()> {
        fail(ctx, operation, &Event::default(), cause)
    }

    fn on_canceled(
        &self,
        ctx: &mut MutableContext<'_>,
        _store: NodeId,
        operation: Handle<Operation>,
        cause: Failure,
    ) -> Result<()> {
        cancel(ctx, operation, &Event::default(), cause)
    }

    fn on_timed_out(
        &self,
        ctx: &mut MutableContext<'_>,
        _store: NodeId,
        operation: Handle<Operation>,
        cause: Failure,
        from_attempt: bool,
    ) -> Result<()> {
        time_out(ctx, operation, cause, from_attempt)
    }

    fn on_cancellation_completed(
        &self,
        ctx: &mut MutableContext<'_>,
        _store: NodeId,
        operation: Handle<Operation>,
    ) -> Result<()> {
        let cancellation = ctx.component(operation, CANCELLATION)?.unwrap();
        cancellation::succeed(ctx, cancellation)
    }

    fn on_cancellation_failed(
        &self,
        ctx: &mut MutableContext<'_>,
        _store: NodeId,
        operation: Handle<Operation>,
        cause: Failure,
    ) -> Result<()> {
        let cancellation = ctx.component(operation, CANCELLATION)?.unwrap();
        cancellation::fail(ctx, cancellation, Some(cause))
    }
}

fn registry() -> Arc<Registry> {
    let mut registry = Registry::default();
    let store = ComponentType::new::<Store>("mockStore").implements::<dyn OperationStore>(&Calls);
    for library in [
        library(|_| false),
        callback::library(),
        visibility::library(),
        Library::new("mockStore").component(store),
    ] {
        registry.register(library).unwrap();
    }
    Arc::new(registry)
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Kind {
    Visibility,
    Callback,
    System,
    Store,
}

fn payload(data: &'static str) -> Payload {
    Payload {
        data: data.into(),
        ..Default::default()
    }
}

fn links(id: &str) -> Vec<Link> {
    vec![Link {
        variant: Some(link::Variant::BatchJob(link::BatchJob {
            job_id: id.into(),
        })),
    }]
}

fn failure(message: &str) -> Failure {
    Failure {
        message: message.into(),
        ..Default::default()
    }
}

fn canceled() -> Failure {
    Failure {
        failure_info: Some(FailureInfo::CanceledFailureInfo(
            CanceledFailureInfo::default(),
        )),
        ..failure("canceled")
    }
}

fn cancel_request(request_id: &str) -> CancellationState {
    CancellationState {
        request_id: request_id.into(),
        requested_time: Some(to_proto_timestamp(base())),
        identity: "identity".into(),
        reason: "reason".into(),
        ..Default::default()
    }
}

fn success() -> chasm_nexus_completion::Outcome {
    chasm_nexus_completion::Outcome::Success(payload("result"))
}

fn retry_policy() -> impl RetryPolicy<()> {
    backoff::constant(Duration::from_secs(10), None, 0.0)
}

const TIMEOUTS: [i64; 3] = [100, 200, 1000];

struct Test {
    kind: Kind,
    name: &'static str,
    tree: Tree,
    backend: Backend,
    steps: Vec<Step>,
}

impl Test {
    /// The timeouts are schedule-to-start, start-to-close and schedule-to-close.
    fn new(kind: Kind, name: &'static str, timeouts: [i64; 3]) -> Self {
        let [to_start, start_to_close, to_close] = timeouts
            .map(|timeout| (timeout != 0).then(|| to_proto_duration(Duration::from_secs(timeout))));
        let state = OperationState {
            endpoint_id: "endpoint-id".into(),
            endpoint: match kind {
                Kind::System => SYSTEM_ENDPOINT.into(),
                _ => "endpoint".into(),
            },
            service: "service".into(),
            operation: "operation".into(),
            scheduled_time: Some(to_proto_timestamp(base())),
            schedule_to_start_timeout: to_start,
            start_to_close_timeout: start_to_close,
            schedule_to_close_timeout: to_close,
            request_id: "request".into(),
            ..Default::default()
        };
        let backend = Backend::new(false);
        let tree = if kind == Kind::Store {
            let data = OperationState {
                endpoint: "store".into(),
                ..Default::default()
            };
            Tree::create::<Store>(registry(), &backend, data)
        } else {
            Tree::create::<Operation>(registry(), &backend, state.clone())
        };
        let mut test = Self {
            kind,
            name,
            tree: tree.unwrap(),
            backend,
            steps: Vec::new(),
        };
        if kind == Kind::Store {
            let root = ComponentRef::default();
            test.tree
                .update(
                    &mut test.backend,
                    &root,
                    Intent::Observe,
                    |ctx, store: Handle<Store>| {
                        let operation = ctx.set_component(store, OP, state)?;
                        schedule(ctx, operation)
                    },
                )
                .unwrap();
        } else {
            test.update(|ctx, root| {
                let data = OperationRequestData {
                    input: Some(payload("input")),
                    identity: "identity".into(),
                    ..Default::default()
                };
                ctx.set_data(root, REQUEST_DATA, data)?;
                if kind == Kind::Visibility {
                    visibility::create(
                        ctx,
                        root,
                        VISIBILITY,
                        Default::default(),
                        Default::default(),
                    )?;
                }
                if kind == Kind::Callback {
                    let target = pb::callback::Nexus {
                        url: "http://address:666/path".into(),
                        ..Default::default()
                    };
                    let target = pb::Callback {
                        variant: Some(pb::callback::Variant::Nexus(target)),
                        ..Default::default()
                    };
                    let time = Some(to_proto_timestamp(base()));
                    let state = callback::standby("callback-request".into(), time, target);
                    ctx.insert_component(root, CALLBACKS, &"attach-0".into(), state)?;
                }
                schedule(ctx, root)
            })
            .unwrap();
        }
        test.close("create");
        test
    }

    fn update<R>(
        &mut self,
        update: impl FnOnce(&mut MutableContext<'_>, Handle<Operation>) -> Result<R>,
    ) -> Result<R> {
        let root = ComponentRef::default();
        if self.kind == Kind::Store {
            return self.tree.update(
                &mut self.backend,
                &root,
                Intent::Observe,
                |ctx, store: Handle<Store>| {
                    let operation = ctx.component(store, OP)?.unwrap();
                    update(ctx, operation)
                },
            );
        }
        self.tree
            .update(&mut self.backend, &root, Intent::Observe, update)
    }

    fn read<R>(&self, read: impl FnOnce(&Context<'_>, Handle<Operation>) -> Result<R>) -> R {
        let root = ComponentRef::default();
        self.tree.read(&self.backend, &root, read).unwrap()
    }

    fn status(&self) -> Status {
        self.read(|ctx, this| Ok(ctx.data(this)?.status()))
    }

    fn close(&mut self, name: &str) {
        let mutation = self.tree.close(&mut self.backend, None).unwrap();
        let mut lines = self.backend.commit();
        lines.extend(node_lines(&mutation.updated));
        lines.extend(mutation.deleted.into_iter().map(Line::Deleted));
        sort(&mut lines);
        let kind = format!("{:?}", self.kind).to_lowercase();
        self.steps.push(Step {
            name: format!("{kind}/{}/{name}", self.name),
            clean: false,
            lines,
        });
    }

    /// Runs a transaction some seconds after the operation was scheduled.
    fn step(
        &mut self,
        name: &str,
        time: i64,
        update: impl FnOnce(&mut MutableContext<'_>, Handle<Operation>) -> Result<()>,
    ) {
        self.backend.now = seconds(time);
        self.update(update).unwrap();
        self.close(name);
    }

    fn save(&mut self, name: &str, time: i64, result: InvocationResult) {
        self.step(name, time, |ctx, this| {
            save_invocation_result(ctx, this, result, &retry_policy())
        });
    }

    fn start(&mut self, time: i64) {
        let result = InvocationResult::Started {
            token: "token".into(),
            links: links("start"),
        };
        self.save("start", time, result);
    }

    fn request_cancel(&mut self, name: &str, time: i64) {
        self.step(name, time, |ctx, this| {
            request_cancel(ctx, this, cancel_request("cancel"))
        });
    }

    fn save_cancel(&mut self, name: &str, time: i64, outcome: cancellation::Outcome) {
        self.step(name, time, |ctx, this| {
            let cancellation = ctx.component(this, CANCELLATION)?.unwrap();
            cancellation::save_result(ctx, cancellation, outcome, &retry_policy())
        });
    }

    fn complete(&mut self, time: i64, outcome: chasm_nexus_completion::Outcome) {
        let completion = ChasmNexusCompletion {
            outcome: Some(outcome),
            request_id: "request".into(),
            operation_token: "completion-token".into(),
            start_time: Some(to_proto_timestamp(seconds(2))),
            links: links("completion"),
            ..Default::default()
        };
        self.step("complete", time, |ctx, this| {
            handle_completion(ctx, this, completion)
        });
    }

    fn due(&mut self, time: i64) {
        self.backend.now = seconds(time);
        self.tree
            .run_due_pure_tasks(&mut self.backend, seconds(time))
            .unwrap();
        self.close("due");
    }

    fn terminate(&mut self, name: &str, time: i64) {
        self.backend.now = seconds(time);
        let request = TerminateRequest {
            identity: "identity".into(),
            reason: "reason".into(),
            request_id: "terminate".into(),
            ..Default::default()
        };
        self.tree
            .terminate(&mut self.backend, &request, "test")
            .unwrap();
        self.close(name);
    }
}

fn scenarios(kind: Kind) -> Vec<Step> {
    use chasm_nexus_completion::Outcome::Failure as Failed;

    let mut tests = Vec::new();
    let mut run = |name, timeouts, change: &dyn Fn(&mut Test)| {
        let mut test = Test::new(kind, name, timeouts);
        change(&mut test);
        tests.push(test);
    };
    run("canceled while waiting", TIMEOUTS, &|t| {
        t.save(
            "retry",
            1,
            InvocationResult::AttemptFailed(failure("retry")),
        );
        t.due(11);
        t.request_cancel("cancel", 12);
        t.request_cancel("cancel again", 13);
        t.start(14);
        let retry = cancellation::Outcome::AttemptFailed(failure("cancel retry"));
        t.save_cancel("cancel retry", 15, retry);
        t.due(25);
        t.save_cancel("cancel result", 26, cancellation::Outcome::Succeeded);
        t.complete(27, Failed(canceled()));
    });
    run("cancellation refused", [0; 3], &|t| {
        t.start(1);
        t.request_cancel("cancel", 2);
        let refused = cancellation::Outcome::Failed(failure("refused"));
        t.save_cancel("cancel result", 3, refused);
        t.complete(4, success());
        t.request_cancel("cancel again", 5);
    });
    run("completed before start", TIMEOUTS, &|t| {
        t.complete(3, success());
    });
    run("failed while backing off", TIMEOUTS, &|t| {
        t.save(
            "retry",
            1,
            InvocationResult::AttemptFailed(failure("retry")),
        );
        t.complete(3, Failed(failure("failed")));
    });
    run("synchronous", TIMEOUTS, &|t| {
        let result = InvocationResult::Succeeded {
            result: Some(payload("result")),
            links: links("result"),
        };
        t.save("result", 1, result);
    });
    run("attempt failed", TIMEOUTS, &|t| {
        t.save("result", 1, InvocationResult::Failed(failure("failed")));
    });
    run("attempt canceled", TIMEOUTS, &|t| {
        t.save("result", 1, InvocationResult::Canceled(canceled()));
    });
    run("attempt timed out", TIMEOUTS, &|t| {
        t.save("result", 1, InvocationResult::TimedOut(failure("timeout")));
    });
    run("schedule to start", TIMEOUTS, &|t| t.due(100));
    run("start to close", TIMEOUTS, &|t| {
        t.start(1);
        t.due(201);
    });
    run("schedule to close", [0, 0, 1000], &|t| t.due(1000));
    if kind != Kind::Store {
        run("terminated", TIMEOUTS, &|t| {
            t.start(1);
            t.terminate("terminate", 2);
            t.terminate("terminate again", 3);
        });
    }
    tests.into_iter().flat_map(|test| test.steps).collect()
}

#[test]
#[ignore = "needs the Go fixture from evals/chasm"]
fn go_transactions() {
    let kinds = [Kind::Visibility, Kind::Callback, Kind::System, Kind::Store];
    let rust: Vec<_> = kinds.into_iter().flat_map(scenarios).collect();
    compare(&rust, ".nexus-operations");
}

fn message<T: std::fmt::Debug>(result: Result<T>) -> String {
    result.unwrap_err().message().to_owned()
}

#[test]
fn events_of_other_requests_are_refused() {
    let mut test = Test::new(Kind::System, "", TIMEOUTS);
    let event = Event {
        request_id: "other".into(),
        time: None,
    };
    let refused = "invalid transition: event request ID \"other\" does not match operation request ID \"request\"";
    let result = test.update(|ctx, this| start(ctx, this, event.clone(), "token".into()));
    assert_eq!(message(result), refused);
    let result = test.update(|ctx, this| fail(ctx, this, &event, failure("failed")));
    assert_eq!(message(result), refused);

    for request_id in ["", "other"] {
        let completion = ChasmNexusCompletion {
            request_id: request_id.into(),
            outcome: Some(success()),
            ..Default::default()
        };
        let result = test.update(|ctx, this| handle_completion(ctx, this, completion));
        assert_eq!(message(result), "operation not found");
    }
    let completion = ChasmNexusCompletion {
        request_id: "request".into(),
        ..Default::default()
    };
    let result = test.update(|ctx, this| handle_completion(ctx, this, completion));
    assert_eq!(message(result), "invalid completion outcome");
}

#[test]
fn cancellation_is_requested_once_while_open() {
    let mut test = Test::new(Kind::System, "", TIMEOUTS);
    test.request_cancel("cancel", 1);
    let result = test.update(|ctx, this| request_cancel(ctx, this, cancel_request("other")));
    assert_eq!(
        message(result),
        "cancellation already requested with request ID cancel"
    );
    test.complete(3, success());
    // A repeated request can arrive after the operation closed.
    test.request_cancel("cancel again", 4);
    let result = test.update(|ctx, this| request_cancel(ctx, this, cancel_request("other")));
    assert_eq!(message(result), "operation already completed");
}

#[test]
fn termination_is_idempotent_by_request() {
    let mut test = Test::new(Kind::System, "", TIMEOUTS);
    let request = |id: &str| TerminateRequest {
        request_id: id.into(),
        ..Default::default()
    };
    let mut terminate =
        |id: &str| test.update(|ctx, this| Operation::terminate(ctx, this, &request(id)));
    terminate("first").unwrap();
    terminate("first").unwrap();
    assert_eq!(
        message(terminate("second")),
        "already terminated with request ID first"
    );
    assert_eq!(test.status(), Status::Terminated);

    let mut test = Test::new(Kind::System, "", TIMEOUTS);
    test.complete(3, success());
    let result = test.update(|ctx, this| Operation::terminate(ctx, this, &request("first")));
    assert_eq!(message(result), "operation already completed");
}

#[test]
fn polls_return_the_outcome() {
    let mut test = Test::new(Kind::System, "", TIMEOUTS);
    test.start(1);
    let response = test.read(poll_response);
    assert_eq!(response.run_id, "run");
    assert_eq!(response.operation_token, "token");
    assert_eq!(response.wait_stage(), NexusOperationWaitStage::Started);
    assert_eq!(response.outcome, None);
    test.complete(2, success());
    let response = test.read(poll_response);
    assert_eq!(response.wait_stage(), NexusOperationWaitStage::Closed);
    assert_eq!(
        response.outcome,
        Some(poll::Outcome::Result(payload("result")))
    );

    let mut test = Test::new(Kind::System, "", TIMEOUTS);
    test.save("result", 1, InvocationResult::Failed(failure("failed")));
    let response = test.read(poll_response);
    assert_eq!(
        response.outcome,
        Some(poll::Outcome::Failure(failure("failed")))
    );
}

#[test]
fn wait_stages() {
    use NexusOperationWaitStage::{Closed, Started, Unspecified};

    for (status, started, closed) in [
        (Status::Scheduled, false, false),
        (Status::BackingOff, false, false),
        (Status::Started, true, false),
        (Status::Succeeded, true, true),
        (Status::Terminated, true, true),
    ] {
        assert_eq!(is_wait_stage_reached(status, Started), started);
        assert_eq!(is_wait_stage_reached(status, Closed), closed);
        assert!(!is_wait_stage_reached(status, Unspecified));
    }
}

#[test]
fn time_can_be_skipped_while_backing_off() {
    let mut test = Test::new(Kind::System, "", TIMEOUTS);
    assert!(!test.read(allows_time_skipping));
    test.save(
        "retry",
        1,
        InvocationResult::AttemptFailed(failure("retry")),
    );
    assert!(test.read(allows_time_skipping));
    test.request_cancel("cancel", 2);
    assert!(!test.read(allows_time_skipping));
}

#[test]
fn standalone_operations() {
    let request = StartNexusOperationRequest {
        endpoint_id: "endpoint-id".into(),
        frontend_request: Some(StartNexusOperationExecutionRequest {
            endpoint: "endpoint".into(),
            service: "service".into(),
            operation: "operation".into(),
            request_id: "start".into(),
            input: Some(payload("input")),
            ..Default::default()
        }),
        ..Default::default()
    };
    let mut backend = Backend::new(false);
    let state = standalone(&request, backend.now);
    let mut tree = Tree::create::<Operation>(registry(), &backend, state).unwrap();
    let mut start = |links: Vec<Link>| {
        let request = StartNexusOperationExecutionRequest {
            links,
            ..request.frontend_request.clone().unwrap()
        };
        tree.update(
            &mut backend,
            &ComponentRef::default(),
            Intent::Observe,
            |ctx, root| initialize_standalone(ctx, root, request, |_| Ok(())),
        )
    };
    assert!(start(links("unsupported")).is_err());
    start(Vec::new()).unwrap();
    tree.read(
        &backend,
        &ComponentRef::default(),
        |ctx, root: Handle<Operation>| {
            let state = ctx.data(root)?;
            assert_eq!(state.status(), Status::Scheduled);
            assert_eq!(state.attempt, 1);
            assert!(!state.request_id.is_empty());
            assert_ne!(state.request_id, "start");
            let data = ctx.data_field(root, REQUEST_DATA)?.unwrap();
            assert_eq!(data.input, Some(payload("input")));
            assert!(ctx.component(root, VISIBILITY)?.is_some());
            Ok(())
        },
    )
    .unwrap();
}
