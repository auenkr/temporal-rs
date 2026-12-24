use std::collections::BTreeMap;
use std::sync::Arc;

use temporal_common::backoff;
use temporal_common::go::Duration;
use temporal_common::timestamp::from_proto_timestamp;
use temporal_proto::temporal::server::api::persistence::v1::WorkflowExecutionState as Data;

use super::*;
use crate::component::DataField;
use crate::component_ref::ComponentRef;
use crate::context::Intent;
use crate::live::Tree;
use crate::live::tests::{Backend, Line};
use crate::registry::Registry;

struct Execution;

const CALLBACKS: ComponentMap<String, Callback> = ComponentMap::new("Callbacks");
const METADATA: DataField<CallbackMetadata> = DataField::new("CallbackMetadata");

impl Component for Execution {
    type Data = Data;

    const FIELDS: &'static [&'static str] = &[CALLBACKS.name(), METADATA.name()];

    fn lifecycle_state(
        ctx: &Context<'_>,
        this: Handle<Self>,
    ) -> Result<LifecycleState, ServiceError> {
        Ok(if ctx.data(this)?.run_id == "closed" {
            LifecycleState::Completed
        } else {
            LifecycleState::Running
        })
    }
}

impl Holder for Execution {
    const COMPLETION_CALLBACKS: ComponentMap<String, Callback> = CALLBACKS;
}

impl Host for Execution {
    fn callback_metadata<'a>(
        ctx: &'a mut MutableContext<'_>,
        this: Handle<Self>,
    ) -> Result<&'a mut CallbackMetadata, ServiceError> {
        ctx.data_field(this, METADATA)?
            .ok_or_else(|| ServiceError::internal("field not initialized: callback metadata"))
    }
}

fn nexus(url: &str) -> common::Callback {
    common::Callback {
        variant: Some(api::Variant::Nexus(api::Nexus {
            url: url.into(),
            header: BTreeMap::from([("key".into(), "value".into())]),
        })),
        ..Default::default()
    }
}

fn handler(task_queue: &str) -> common::Callback {
    common::Callback {
        variant: Some(api::Variant::NexusHandler(api::NexusHandler {
            task_queue_name: task_queue.into(),
            service: "service".into(),
            operation: "operation".into(),
            source_context: None,
        })),
        ..Default::default()
    }
}

struct Test {
    tree: Tree,
    backend: Backend,
}

impl Test {
    fn new() -> Self {
        let mut registry = Registry::default();
        let tests = Library::new("tests").component(ComponentType::new::<Execution>("execution"));
        registry.register(tests).unwrap();
        registry.register(library()).unwrap();
        let backend = Backend::new(false);
        let tree =
            Tree::create::<Execution>(Arc::new(registry), &backend, Data::default()).unwrap();
        let mut test = Self { tree, backend };
        test.root(|ctx, root| ctx.set_data(root, METADATA, CallbackMetadata::default()))
            .unwrap();
        test.close();
        test
    }

    fn root<R>(
        &mut self,
        update: impl FnOnce(&mut MutableContext<'_>, Handle<Execution>) -> Result<R, ServiceError>,
    ) -> Result<R, ServiceError> {
        self.tree.update(
            &mut self.backend,
            &ComponentRef::default(),
            Intent::Observe,
            update,
        )
    }

    fn attach(
        &mut self,
        request_id: &str,
        callbacks: &[common::Callback],
    ) -> Result<(), ServiceError> {
        self.root(|ctx, root| {
            validate_and_attach(
                ctx,
                root,
                request_id,
                None,
                callbacks,
                CallbackRequestId::Reused,
                |usage| {
                    if usage.count > 2 {
                        return Err(ServiceError::failed_precondition("too many"));
                    }
                    Ok(())
                },
            )
        })
    }

    fn complete(&mut self) {
        self.root(|ctx, root| {
            ctx.data_mut(root)?.run_id = "closed".into();
            schedule_completion_callbacks(ctx, root)
        })
        .unwrap();
    }

    fn save(&mut self, key: &str, outcome: Outcome) -> Result<(), ServiceError> {
        let policy = backoff::Exponential::new(Duration::from_secs(1));
        self.root(|ctx, root| {
            let callback = ctx.item(root, CALLBACKS, &key.to_owned())?.unwrap();
            save_result(ctx, callback, outcome, &policy)
        })
    }

    fn state(&self, key: &str) -> CallbackState {
        self.tree
            .read(
                &self.backend,
                &ComponentRef::default(),
                |ctx, root: Handle<Execution>| {
                    let callback = ctx.item(root, CALLBACKS, &key.to_owned())?.unwrap();
                    ctx.data(callback).cloned()
                },
            )
            .unwrap()
    }

    fn metadata(&self) -> CallbackMetadata {
        self.tree
            .read(
                &self.backend,
                &ComponentRef::default(),
                |ctx, root: Handle<Execution>| Ok(*ctx.data_field(root, METADATA)?.unwrap()),
            )
            .unwrap()
    }

    /// Returns the destinations of new invocations and the number of new timers.
    fn close(&mut self) -> (Vec<String>, usize) {
        self.tree.close(&mut self.backend, None).unwrap();
        let mut destinations = Vec::new();
        let mut timers = 0;
        for line in self.backend.commit() {
            match line {
                Line::SideEffect { destination, .. } => destinations.push(destination),
                Line::Pure(..) => timers += 1,
                _ => {}
            }
        }
        (destinations, timers)
    }
}

#[test]
fn destinations() {
    let get = |callback: &common::Callback| destination(Some(&from_api(callback).unwrap()));
    assert_eq!(
        get(&nexus("http://address:666/path/to/callback?query=string")).unwrap(),
        "http://address:666"
    );
    assert_eq!(
        get(&handler("completions-task-queue")).unwrap(),
        "nexus-handler://completions-task-queue"
    );
    let error = get(&nexus("http://invalid url/path")).unwrap_err();
    assert!(error.message().contains("failed to parse URL:"));
    assert_eq!(destination(Some(&pb::Callback::default())).unwrap(), "");
}

#[test]
fn callbacks_are_retried_until_they_are_delivered() {
    let mut test = Test::new();
    let callbacks = [nexus("http://address:666/path"), handler("queue")];
    test.attach("request", &callbacks).unwrap();
    assert_eq!(test.close(), (Vec::new(), 0));
    assert_eq!(test.state("request-0").status(), Status::Standby);
    assert_eq!(test.state("request-0").request_id, "request");

    test.complete();
    let expected = vec!["http://address:666".into(), "nexus-handler://queue".into()];
    assert_eq!(test.close(), (expected, 0));

    let now = test.backend.now;
    test.save("request-0", Outcome::AttemptFailed("test".into()))
        .unwrap();
    assert_eq!(test.close(), (Vec::new(), 1));
    let state = test.state("request-0");
    assert_eq!(state.status(), Status::BackingOff);
    assert_eq!(state.attempt, 1);
    assert_eq!(
        state.last_attempt_failure,
        Some(failure("test".into(), false))
    );
    assert_eq!(
        state.last_attempt_complete_time,
        Some(to_proto_timestamp(now))
    );
    let next = from_proto_timestamp(state.next_attempt_schedule_time.as_ref());
    let delay = (next - now).num_milliseconds();
    assert!((800..=1000).contains(&delay), "{delay}");

    // The callback still waits.
    assert_eq!(
        test.tree
            .run_due_pure_tasks(&mut test.backend, now)
            .unwrap(),
        0
    );
    let run = test
        .tree
        .run_due_pure_tasks(&mut test.backend, next)
        .unwrap();
    assert_eq!(run, 1);
    assert_eq!(test.close(), (vec!["http://address:666".into()], 0));
    let state = test.state("request-0");
    assert_eq!(state.status(), Status::Scheduled);
    assert_eq!(state.attempt, 1);
    assert_eq!(state.next_attempt_schedule_time, None);
    assert!(state.last_attempt_failure.is_some());

    test.save("request-0", Outcome::Succeeded).unwrap();
    test.save("request-1", Outcome::Failed("failed".into()))
        .unwrap();
    assert_eq!(test.close(), (Vec::new(), 0));
    let state = test.state("request-0");
    assert_eq!(state.status(), Status::Succeeded);
    assert_eq!(state.attempt, 2);
    assert_eq!(state.last_attempt_failure, None);
    let state = test.state("request-1");
    assert_eq!(state.status(), Status::Failed);
    assert_eq!(
        state.last_attempt_failure,
        Some(failure("failed".into(), true))
    );

    let error = test.save("request-0", Outcome::Succeeded).unwrap_err();
    assert_eq!(error.message(), "invalid transition from Succeeded");
}

#[test]
fn a_request_attaches_its_callbacks_once() {
    let mut test = Test::new();
    let callbacks = [nexus("http://a"), handler("b")];
    let error = test.attach("", &callbacks).unwrap_err();
    assert!(error.message().contains("without a request ID"));
    test.attach("", &[]).unwrap();

    test.attach("first", &callbacks).unwrap();
    test.attach("first", &callbacks).unwrap();
    let mut usage = Usage::default();
    usage.reserve(&callbacks);
    assert_eq!(usage.count, 2);
    assert_eq!(Usage::of(&test.metadata()), usage);

    test.attach("second", &callbacks[..1]).unwrap();
    assert_eq!(test.metadata().total_callbacks_count, 3);
    assert_eq!(
        test.attach("third", &callbacks).unwrap_err().message(),
        "too many"
    );

    test.complete();
    test.attach("first", &callbacks).unwrap();
    let error = test.attach("third", &callbacks).unwrap_err();
    assert!(error.message().contains("closed execution"));
}

#[test]
fn callbacks_that_cannot_be_converted_are_not_attached() {
    let mut test = Test::new();
    let callbacks = [nexus("http://a"), common::Callback::default()];
    let error = test.attach("request", &callbacks).unwrap_err();
    assert_eq!(error.message(), "unsupported callback variant: <nil>");
    assert_eq!(test.metadata(), CallbackMetadata::default());
}

#[test]
fn api_callbacks() {
    for callback in [nexus("http://a"), handler("b")] {
        assert_eq!(to_api(&from_api(&callback).unwrap()).unwrap(), callback);
    }
    assert!(to_api(&pb::Callback::default()).is_err());

    let mut state = standby(String::new(), None, from_api(&handler("b")).unwrap());
    let get = |state: &CallbackState, blocked| {
        api_state(state, |destination| {
            assert_eq!(destination, "nexus-handler://b");
            blocked
        })
    };
    assert_eq!(get(&state, true).unwrap(), (ApiState::Standby, ""));
    state.set_status(Status::Scheduled);
    assert_eq!(get(&state, false).unwrap(), (ApiState::Scheduled, ""));
    assert_eq!(
        get(&state, true).unwrap(),
        (ApiState::Blocked, "The circuit breaker is open.")
    );
    state.set_status(Status::Unspecified);
    assert!(get(&state, false).is_err());
    state.status = 99;
    assert_eq!(
        get(&state, false).unwrap_err().message(),
        "unknown callback state: 99"
    );
}
