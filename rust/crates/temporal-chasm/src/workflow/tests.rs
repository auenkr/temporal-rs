//! `go_transactions` runs the same steps as `evals/chasm/workflow_test.go.txt`, which records
//! everything that Go persists.

use std::cell::Cell;
use std::sync::Arc;

use temporal_common::backoff;
use temporal_common::go::Duration;
use temporal_common::timestamp::{to_proto_duration, to_proto_timestamp};
use temporal_proto::temporal::api::common::v1::{Link, Payload, callback as api, link};
use temporal_proto::temporal::api::enums::v1::{
    EventType, NexusOperationCancellationState, PendingNexusOperationState,
};
use temporal_proto::temporal::api::failure::v1::{CanceledFailureInfo, failure::FailureInfo};
use temporal_proto::temporal::api::history::v1::{
    HistoryEvent, NexusOperationCancelRequestCompletedEventAttributes,
    NexusOperationCancelRequestedEventAttributes, NexusOperationCompletedEventAttributes,
    NexusOperationScheduledEventAttributes, NexusOperationStartedEventAttributes,
    history_event::Attributes,
};
use temporal_proto::temporal::api::workflow::v1::PendingNexusOperationInfo;
use temporal_proto::temporal::server::api::enums::v1::WorkflowExecutionState as ExecutionState;
use temporal_proto::temporal::server::api::persistence::v1::{
    ChasmNexusCompletion, chasm_nexus_completion::Outcome,
};

use super::*;
use crate::component_ref::ComponentRef;
use crate::context::Intent;
use crate::live::Tree;
use crate::live::tests::{Backend, Line, Step, base, compare, node_lines, seconds, sort};
use crate::nexus_operation::{self, CANCELLATION, InvocationResult, cancellation};
use crate::registry::Registry;
use crate::visibility;

type Result<T, E = ServiceError> = std::result::Result<T, E>;

fn registry() -> Arc<Registry> {
    let mut registry = Registry::default();
    for library in [
        library(),
        nexus_operation::library(|_| false),
        callback::library(),
        visibility::library(),
    ] {
        registry.register(library).unwrap();
    }
    Arc::new(registry)
}

fn payload(data: &'static str) -> Payload {
    Payload {
        data: data.into(),
        ..Default::default()
    }
}

fn links(id: &str) -> Vec<Link> {
    vec![Link {
        variant: Some(link::Variant::BatchJob(link::BatchJob { job_id: id.into() })),
    }]
}

fn failure(message: &str) -> Failure {
    Failure {
        message: message.into(),
        ..Default::default()
    }
}

fn canceled() -> Failure {
    let info = CanceledFailureInfo::default();
    Failure {
        failure_info: Some(FailureInfo::CanceledFailureInfo(info)),
        ..failure("canceled")
    }
}

fn callbacks(names: &[&str]) -> Vec<common::Callback> {
    let nexus = |name: &&str| api::Nexus {
        url: format!("http://address:666/{name}"),
        header: [("key".to_owned(), "value".to_owned())].into(),
    };
    names
        .iter()
        .map(|name| common::Callback {
            variant: Some(api::Variant::Nexus(nexus(name))),
            ..Default::default()
        })
        .collect()
}

fn addition(update_id: &str, request_id: &str, names: &[&str]) -> CallbackAddition {
    CallbackAddition {
        update_id: update_id.into(),
        request_id: request_id.into(),
        callbacks: callbacks(names),
    }
}

fn reference(event_type: EventType, event_id: i64) -> CallbackAttachmentEventReference {
    CallbackAttachmentEventReference {
        event_type: event_type.into(),
        event_id,
    }
}

fn event(event_type: EventType, attributes: Attributes) -> HistoryEvent {
    HistoryEvent {
        event_type: event_type.into(),
        attributes: Some(attributes),
        ..Default::default()
    }
}

fn started(scheduled_event_id: i64) -> HistoryEvent {
    let attributes = NexusOperationStartedEventAttributes {
        scheduled_event_id,
        request_id: "request".into(),
        operation_token: "token".into(),
        ..Default::default()
    };
    event(
        EventType::NexusOperationStarted,
        Attributes::NexusOperationStartedEventAttributes(attributes),
    )
}

fn cancel_completed(scheduled_event_id: i64) -> HistoryEvent {
    let attributes = NexusOperationCancelRequestCompletedEventAttributes {
        scheduled_event_id,
        ..Default::default()
    };
    event(
        EventType::NexusOperationCancelRequestCompleted,
        Attributes::NexusOperationCancelRequestCompletedEventAttributes(attributes),
    )
}

fn completed(scheduled_event_id: i64) -> HistoryEvent {
    let attributes = NexusOperationCompletedEventAttributes {
        scheduled_event_id,
        request_id: "request".into(),
        result: Some(payload("result")),
    };
    event(
        EventType::NexusOperationCompleted,
        Attributes::NexusOperationCompletedEventAttributes(attributes),
    )
}

fn retry_policy() -> impl backoff::RetryPolicy<()> {
    backoff::constant(Duration::from_secs(10), None, 0.0)
}

struct Test {
    name: &'static str,
    tree: Tree,
    backend: Backend,
    steps: Vec<Step>,
}

impl Test {
    fn new(name: &'static str) -> Self {
        let mut backend = Backend::new(false);
        backend.state.set_state(ExecutionState::Running);
        backend.state.set_status(ExecutionStatus::Running);
        let tree = Tree::create::<Workflow>(registry(), &backend, WorkflowState::default());
        let mut test = Self {
            name,
            tree: tree.unwrap(),
            backend,
            steps: Vec::new(),
        };
        test.close_transaction("create");
        test
    }

    fn update<R>(
        &mut self,
        update: impl FnOnce(&mut MutableContext<'_>, Handle<Workflow>) -> Result<R>,
    ) -> Result<R> {
        let root = ComponentRef::default();
        self.tree
            .update(&mut self.backend, &root, Intent::Observe, update)
    }

    fn read<R>(&self, read: impl FnOnce(&Context<'_>, Handle<Workflow>) -> Result<R>) -> Result<R> {
        let root = ComponentRef::default();
        self.tree
            .read(&self.backend, &root, read)
    }

    fn close_transaction(&mut self, name: &str) {
        let mutation = self.tree.close(&mut self.backend, None).unwrap();
        let mut lines = self.backend.commit();
        lines.extend(node_lines(&mutation.updated));
        lines.extend(mutation.deleted.into_iter().map(Line::Deleted));
        sort(&mut lines);
        self.steps.push(Step {
            name: format!("{}/{name}", self.name),
            clean: false,
            lines,
        });
    }

    /// Runs a transaction some seconds after the workflow was created.
    fn step(
        &mut self,
        name: &str,
        time: i64,
        update: impl FnOnce(&mut MutableContext<'_>, Handle<Workflow>) -> Result<()>,
    ) {
        self.backend.now = seconds(time);
        self.update(update).unwrap();
        self.close_transaction(name);
    }

    fn operation(
        &mut self,
        name: &str,
        time: i64,
        id: i64,
        update: impl FnOnce(&mut MutableContext<'_>, Handle<Operation>) -> Result<()>,
    ) {
        self.step(name, time, |ctx, workflow| {
            let operation = ctx.item(workflow, OPERATIONS, &id)?.unwrap();
            update(ctx, operation)
        });
    }

    fn schedule(&mut self, time: i64, name: &str) {
        let timeout = |seconds| Some(to_proto_duration(Duration::from_secs(seconds)));
        let attributes = NexusOperationScheduledEventAttributes {
            endpoint_id: "endpoint-id".into(),
            endpoint: "endpoint".into(),
            service: "service".into(),
            operation: name.into(),
            input: Some(payload("input")),
            schedule_to_start_timeout: timeout(100),
            start_to_close_timeout: timeout(200),
            schedule_to_close_timeout: timeout(1000),
            request_id: "request".into(),
            workflow_task_completed_event_id: 4,
            ..Default::default()
        };
        let event = event(
            EventType::NexusOperationScheduled,
            Attributes::NexusOperationScheduledEventAttributes(attributes),
        );
        self.step("schedule", time, |ctx, workflow| {
            nexus::add_event(ctx, workflow, event)
        });
    }

    fn save(&mut self, name: &str, time: i64, id: i64, result: InvocationResult) {
        self.operation(name, time, id, |ctx, operation| {
            nexus_operation::save_invocation_result(ctx, operation, result, &retry_policy())
        });
    }

    fn start(&mut self, time: i64, id: i64) {
        let result = InvocationResult::Started {
            token: "token".into(),
            links: links("start"),
        };
        self.save("start", time, id, result);
    }

    fn request_cancel(&mut self, time: i64, scheduled_event_id: i64) {
        let attributes = NexusOperationCancelRequestedEventAttributes {
            scheduled_event_id,
            workflow_task_completed_event_id: 4,
        };
        let event = event(
            EventType::NexusOperationCancelRequested,
            Attributes::NexusOperationCancelRequestedEventAttributes(attributes),
        );
        self.step("cancel", time, |ctx, workflow| {
            nexus::add_event(ctx, workflow, event)
        });
    }

    fn save_cancel(&mut self, time: i64, id: i64, outcome: cancellation::Outcome) {
        self.operation("cancel result", time, id, |ctx, operation| {
            let cancellation = ctx.component(operation, CANCELLATION)?.unwrap();
            cancellation::save_result(ctx, cancellation, outcome, &retry_policy())
        });
    }

    fn complete(&mut self, time: i64, id: i64, outcome: Outcome) {
        let completion = ChasmNexusCompletion {
            outcome: Some(outcome),
            request_id: "request".into(),
            operation_token: "completion-token".into(),
            start_time: Some(to_proto_timestamp(seconds(2))),
            links: links("completion"),
            ..Default::default()
        };
        self.operation("complete", time, id, |ctx, operation| {
            nexus_operation::handle_completion(ctx, operation, completion)
        });
    }

    fn due(&mut self, time: i64) {
        self.backend.now = seconds(time);
        self.tree
            .run_due_pure_tasks(&mut self.backend, seconds(time))
            .unwrap();
        self.close_transaction("due");
    }

    fn cherry_pick(&mut self, name: &str, time: i64, event: HistoryEvent) {
        let event = HistoryEvent {
            event_id: 50,
            event_time: Some(to_proto_timestamp(seconds(3))),
            ..event
        };
        self.step(name, time, |ctx, workflow| {
            assert!(nexus::cherry_pick(ctx, workflow, &event, false)?);
            Ok(())
        });
    }

    fn close(&mut self, time: i64, status: ExecutionStatus) {
        self.backend.state.set_state(ExecutionState::Completed);
        self.backend.state.set_status(status);
        self.step("close", time, process_close_callbacks);
    }

    fn attach(&mut self, time: i64, request_id: &str, names: &[&str]) {
        let at = Some(to_proto_timestamp(base()));
        self.step("attach", time, |ctx, workflow| {
            add_completion_callbacks(ctx, workflow, at, request_id, &callbacks(names))
        });
    }

    /// The event ID is 0 if there is no reference to an event.
    fn attach_to_update(&mut self, time: i64, addition: &CallbackAddition, event_id: i64) {
        let at = Some(to_proto_timestamp(base()));
        let event = (event_id != 0)
            .then(|| reference(EventType::WorkflowExecutionOptionsUpdated, event_id));
        self.step("attach to update", time, |ctx, workflow| {
            add_update_completion_callbacks(ctx, workflow, at, addition, event)
        });
    }

    fn set_event_id(&mut self, time: i64, event_type: EventType, event_id: i64) {
        let event = reference(event_type, event_id);
        self.step("set event", time, |ctx, workflow| {
            set_callback_attachment_event_id(ctx, workflow, &"update".into(), "request", event)
        });
    }

    fn pending(&self, blocked: bool, throttled: bool) -> Vec<PendingNexusOperationInfo> {
        let blocked = |endpoint: &str| endpoint == "endpoint" && blocked;
        let throttled = |endpoint: &str| endpoint == "endpoint" && throttled;
        self.read(|ctx, workflow| nexus::pending_operations(ctx, workflow, blocked, throttled))
            .unwrap()
    }
}

fn success() -> Outcome {
    Outcome::Success(payload("result"))
}

fn scenarios() -> Vec<Step> {
    let mut tests = Vec::new();
    let mut run = |name, change: &dyn Fn(&mut Test)| {
        let mut test = Test::new(name);
        change(&mut test);
        tests.push(test);
    };
    run("operation canceled", &|t| {
        t.schedule(0, "operation");
        t.start(1, 5);
        t.request_cancel(2, 5);
        t.save_cancel(3, 5, cancellation::Outcome::Succeeded);
        t.complete(4, 5, Outcome::Failure(canceled()));
    });
    run("operation canceled before start", &|t| {
        t.schedule(0, "operation");
        t.request_cancel(1, 5);
        t.request_cancel(2, 5);
        t.start(3, 5);
        t.save_cancel(4, 5, cancellation::Outcome::Failed(failure("refused")));
        t.complete(5, 5, success());
    });
    run("operation completed before start", &|t| {
        t.schedule(0, "operation");
        t.complete(3, 5, success());
    });
    run("operation failed", &|t| {
        t.schedule(0, "operation");
        t.save("fail", 1, 5, InvocationResult::Failed(failure("failed")));
    });
    run("operation timed out", &|t| {
        t.schedule(0, "operation");
        t.due(100);
    });
    run("started operation timed out", &|t| {
        t.schedule(0, "operation");
        t.start(1, 5);
        t.due(201);
    });
    run("two operations", &|t| {
        t.schedule(0, "first");
        t.schedule(1, "second");
        t.start(2, 6);
        t.start(3, 5);
        t.complete(4, 6, success());
        t.complete(5, 5, Outcome::Failure(failure("failed")));
    });
    run("closed with an operation", &|t| {
        t.schedule(0, "operation");
        t.start(1, 5);
        t.close(2, ExecutionStatus::Completed);
    });
    run("closed with a new operation", &|t| {
        t.schedule(0, "operation");
        t.close(1, ExecutionStatus::Terminated);
    });
    run("reapplied events", &|t| {
        t.schedule(0, "operation");
        t.request_cancel(1, 5);
        t.cherry_pick("started", 10, started(5));
        t.cherry_pick("cancel request completed", 11, cancel_completed(5));
        t.cherry_pick("completed", 12, completed(5));
    });
    run("callbacks", &|t| {
        t.attach(1, "first", &["a", "b"]);
        t.attach(2, "first", &["a", "b"]);
        t.attach(3, "second", &["c"]);
    });
    run("callback of a closed workflow", &|t| {
        t.attach(1, "first", &["a"]);
        t.close(2, ExecutionStatus::Failed);
    });
    run("update completed", &|t| {
        let update = addition("update", "request", &["a"]);
        t.attach_to_update(1, &update, BUFFERED_EVENT_ID);
        t.set_event_id(2, EventType::WorkflowExecutionUpdateAccepted, 8);
        t.set_event_id(3, EventType::WorkflowExecutionOptionsUpdated, 9);
        t.set_event_id(4, EventType::WorkflowExecutionOptionsUpdated, 10);
        t.attach_to_update(5, &update, 11);
        t.step("completed", 6, |ctx, workflow| {
            process_update_callbacks(ctx, workflow, &"update".into())
        });
    });
    run("update with older callbacks", &|t| {
        let update = addition("update", "request", &["a", "b"]);
        t.attach_to_update(1, &update, 0);
        t.attach_to_update(2, &update, 8);
        t.attach_to_update(3, &addition("update", "other", &["c"]), 9);
        t.attach_to_update(4, &addition("other", "request", &["d"]), 10);
    });
    run("update rejected", &|t| {
        t.attach_to_update(1, &addition("update", "request", &["a"]), 7);
        t.step("reject", 2, |ctx, workflow| {
            reject_update(ctx, workflow, &"unknown".into(), failure("rejected"))?;
            reject_update(ctx, workflow, &"update".into(), failure("rejected"))
        });
    });
    run("update of a closed workflow", &|t| {
        t.attach_to_update(1, &addition("update", "request", &["a"]), 7);
        t.close(2, ExecutionStatus::ContinuedAsNew);
    });
    run("signals", &|t| {
        let (first, second) = ("first".into(), "second".into());
        t.step("add", 1, |ctx, workflow| {
            add_incoming_signal(ctx, workflow, &first, BUFFERED_EVENT_ID)
        });
        t.step("add", 2, |ctx, workflow| {
            add_incoming_signal(ctx, workflow, &second, 6)
        });
        t.step("add again", 3, |ctx, workflow| {
            add_incoming_signal(ctx, workflow, &first, 7)
        });
        t.step("update", 4, |ctx, workflow| {
            update_incoming_signal(ctx, workflow, &first, 8)
        });
        t.step("update unknown", 5, |ctx, workflow| {
            update_incoming_signal(ctx, workflow, &"unknown".into(), 9)
        });
    });
    tests.into_iter().flat_map(|test| test.steps).collect()
}

#[test]
#[ignore = "needs the Go fixture from evals/chasm"]
fn go_transactions() {
    compare(&scenarios(), ".workflows");
}

#[test]
fn events_that_do_not_apply_are_skipped() {
    let mut test = Test::new("");
    test.schedule(0, "operation");
    let mut pick = |event: &HistoryEvent, exclude| {
        test.update(|ctx, workflow| nexus::cherry_pick(ctx, workflow, event, exclude))
    };
    // The operation or its cancellation is not in this branch.
    assert!(!pick(&started(6), false).unwrap());
    assert!(!pick(&cancel_completed(5), false).unwrap());
    assert!(!pick(&started(5), true).unwrap());
    assert!(pick(&started(5), false).unwrap());
    // It has started already.
    assert!(!pick(&started(5), false).unwrap());

    for event_type in [
        EventType::NexusOperationScheduled,
        EventType::NexusOperationCancelRequested,
    ] {
        let command = HistoryEvent {
            event_type: event_type.into(),
            ..Default::default()
        };
        assert!(!pick(&command, false).unwrap());
    }
    let other = HistoryEvent {
        event_type: EventType::TimerFired.into(),
        ..Default::default()
    };
    assert!(pick(&other, false).is_err());
    assert_eq!(nexus::is_workflow_task_trigger(EventType::TimerFired), None);

    let result = test.update(|ctx, workflow| nexus::apply_event(ctx, workflow, &completed(6)));
    assert_eq!(
        result.unwrap_err().message(),
        "nexus operation not found for scheduled event ID 6"
    );
}

#[test]
fn pending_operations_are_described() {
    let mut test = Test::new("");
    test.schedule(0, "operation");
    let [info] = &test.pending(false, false)[..] else {
        panic!()
    };
    assert_eq!(info.scheduled_event_id, 5);
    assert_eq!(info.operation, "operation");
    assert_eq!(info.attempt, 1);
    assert_eq!(info.state(), PendingNexusOperationState::Scheduled);
    assert_eq!(info.blocked_reason, "");
    assert_eq!(info.cancellation_info, None);
    let info = &test.pending(true, true)[0];
    assert_eq!(info.state(), PendingNexusOperationState::Blocked);
    assert_eq!(info.blocked_reason, "The circuit breaker is open.");
    let info = &test.pending(false, true)[0];
    assert_eq!(info.state(), PendingNexusOperationState::Blocked);
    assert_eq!(
        info.blocked_reason,
        "Requests from this namespace to the endpoint are being rate limited."
    );

    test.start(1, 5);
    test.request_cancel(2, 5);
    let info = &test.pending(true, false)[0];
    assert_eq!(info.state(), PendingNexusOperationState::Started);
    assert_eq!(info.operation_token, "token");
    let cancellation = info.cancellation_info.as_ref().unwrap();
    assert_eq!(
        cancellation.state(),
        NexusOperationCancellationState::Blocked
    );
    assert_eq!(cancellation.blocked_reason, "The circuit breaker is open.");
    assert_eq!(
        cancellation.requested_time,
        Some(to_proto_timestamp(seconds(2)))
    );

    test.complete(3, 5, success());
    assert_eq!(test.pending(false, false), []);
}

#[test]
fn time_is_skipped_only_while_operations_back_off() {
    let mut test = Test::new("");
    let allowed = |test: &Test| {
        test.read(|ctx, workflow| Ok(nexus::allow_time_skipping(ctx, workflow)))
            .unwrap()
    };
    assert!(allowed(&test));
    test.schedule(0, "first");
    test.schedule(0, "second");
    let retry = || InvocationResult::AttemptFailed(failure("retry"));
    test.save("retry", 1, 5, retry());
    assert!(!allowed(&test));
    test.save("retry", 1, 6, retry());
    assert!(allowed(&test));
}

#[test]
fn callbacks_in_flight_count_once() {
    let mut test = Test::new("");
    test.attach(1, "attached", &["a"]);
    test.attach_to_update(2, &addition("update", "attached", &["b"]), 7);
    let validate = |in_flight: &[CallbackAddition], new: &CallbackAddition| {
        let count = Cell::new(None);
        test.read(|ctx, workflow| {
            validate_callback_addition(ctx, workflow, in_flight, new, |usage| {
                count.set(Some(usage.count));
                Ok(())
            })
        })
        .unwrap();
        count.get()
    };
    let new = addition("new", "request", &["c"]);
    assert_eq!(validate(&[], &new), Some(2));
    let held = [
        addition("held", "request", &["d", "e"]),
        // The same request again, one that is attached and one without callbacks.
        addition("held", "request", &["d", "e"]),
        addition("update", "attached", &["b"]),
        addition("held", "other", &[]),
    ];
    assert_eq!(validate(&held, &new), Some(4));
    // None of these attaches anything new.
    assert_eq!(validate(&held, &held[0]), None);
    assert_eq!(validate(&[], &addition("", "attached", &["a"])), None);
    assert_eq!(validate(&[], &addition("new", "request", &[])), None);
}

#[test]
fn update_callbacks_need_the_update() {
    let mut test = Test::new("");
    let result = test.update(|ctx, workflow| {
        process_update_callbacks(ctx, workflow, &"unknown".into())
    });
    assert_eq!(
        result.unwrap_err().message(),
        "update with ID unknown not found"
    );
}
