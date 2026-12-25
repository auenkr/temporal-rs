//! Pause of the workflow, workflow updates and changed options.

use prost_types::Any;
use temporal_common::metrics::Handler;
use temporal_proto::temporal::api::common::v1::{Callback, Priority};
use temporal_proto::temporal::api::deployment::v1::Deployment;
use temporal_proto::temporal::api::enums::v1::{
    UpdateAdmittedEventOrigin, UpdateWorkflowExecutionLifecycleStage as Stage, VersioningBehavior,
};
use temporal_proto::temporal::api::history::v1::{
    WorkflowExecutionOptionsUpdatedEventAttributes, WorkflowExecutionPausedEventAttributes,
    WorkflowExecutionUnpausedEventAttributes,
};
use temporal_proto::temporal::api::protocol::v1::Message;
use temporal_proto::temporal::api::update::v1::{
    Acceptance, Input, Meta, Outcome, Request, Response, outcome,
};
use temporal_proto::temporal::api::workflow::v1::VersioningOverride;
use temporal_proto::temporal::server::api::persistence::v1::update_info::Value;

use super::pending::{SCHEDULED, last_task, run_with_activity};
use super::rebuild::{loader, write};
use super::*;
use crate::effect::Buffer;
use crate::workflow::update::{Limits, Registry, StoredUpdates, WithEffects};

#[test]
fn pause_and_unpause() {
    let mut state = run_with_activity(None);
    schedule(&mut state, WorkflowTaskType::Normal);
    let size = state.base_size;
    let paused = state.add_workflow_execution_paused(WorkflowExecutionPausedEventAttributes {
        identity: "user".to_owned(),
        reason: "reason".to_owned(),
        request_id: "pause".to_owned(),
    });
    assert!(paused.unwrap().worker_may_ignore);
    assert!(state.is_paused() && state.is_running());
    let info = state.execution_info().pause_info.as_ref().unwrap();
    assert_eq!(info.reason, "reason");
    assert!(state.base_size > size);
    // The scheduled workflow task failed, and there is no new one during the pause.
    assert!(!state.has_pending_workflow_task());
    assert_eq!(state.execution_info().workflow_task_attempt, 1);
    state.schedule_workflow_task().unwrap();
    assert!(!state.has_pending_workflow_task());
    assert_eq!(state.pending.activity(SCHEDULED).unwrap().stamp, 1);
    let list = &state.execution_info().search_attributes[attributes::TEMPORAL_PAUSE_INFO];
    let list = decode_keyword_list(list).unwrap();
    assert_eq!(list, ["Workflow:workflow", "Reason:reason"]);

    state
        .add_workflow_execution_unpaused(WorkflowExecutionUnpausedEventAttributes::default())
        .unwrap();
    assert!(!state.is_paused());
    assert!(state.execution_info().pause_info.is_none());
    assert_eq!(state.pending.activity(SCHEDULED).unwrap().stamp, 2);
    let expected = TaskKind::Activity {
        task_queue: "queue".to_owned(),
        scheduled_event_id: SCHEDULED,
        version: 0,
        stamp: 2,
    };
    assert_eq!(last_task(&state, Category::TRANSFER).kind, expected);
    let search_attributes = &state.execution_info().search_attributes;
    assert!(!search_attributes.contains_key(attributes::TEMPORAL_PAUSE_INFO));
}

fn update_request(id: &str) -> Request {
    Request {
        meta: Some(meta(id)),
        request_id: format!("request-{id}"),
        ..Default::default()
    }
}

fn meta(id: &str) -> Meta {
    Meta {
        update_id: id.to_owned(),
        ..Default::default()
    }
}

#[test]
fn update_is_accepted_and_completed() {
    let (mut state, _) = run_after_first_task();
    let before = (state.base_size, state.execution_state.encoded_len());
    let accepted =
        state.add_workflow_execution_update_accepted("u", "message", 3, Some(update_request("u")));
    let accepted = accepted.unwrap().event_id;
    assert_eq!(accepted, 5);
    assert_eq!(state.execution_info().update_count, 1);
    let request_ids = &state.execution_state().request_ids;
    assert_eq!(request_ids["request-u"].event_id, 5);

    let response = Response {
        meta: Some(meta("u")),
        ..Default::default()
    };
    let completed = state.add_workflow_execution_update_completed(accepted, response);
    assert_eq!(completed.unwrap().event_id, 6);
    let info = state.execution_info();
    assert_eq!(info.update_count, 1);
    let update = &info.update_infos["u"];
    assert!(matches!(&update.value, Some(Value::Completion(c)) if c.event_id == 6));
    // The size of the update, its key and the request ID.
    let growth = prost::Message::encoded_len(update) + 1 + state.execution_state.encoded_len();
    assert_eq!(state.base_size - before.0, (growth - before.1) as i64);
}

#[test]
fn admitted_update() {
    let (mut state, _) = run_after_first_task();
    let origin = UpdateAdmittedEventOrigin::Reapply;
    let admit = |state: &mut MutableState| {
        state.add_workflow_execution_update_admitted(update_request("u"), origin)
    };
    let admitted = admit(&mut state).unwrap();
    assert_eq!(flush(&mut state, &admitted), 5);
    // The event has the request already.
    let accepted = state.add_workflow_execution_update_accepted("u", "message", 3, None);
    accepted.unwrap();
    let update = &state.execution_info().update_infos["u"];
    assert!(matches!(&update.value, Some(Value::Acceptance(a)) if a.event_id == 6));
    assert_eq!(state.execution_info().update_count, 1);
    assert_eq!(
        admit(&mut state),
        Err(Error::internal(
            "Update ID u is already present in mutable state"
        ))
    );
}

#[test]
fn unknown_update_cannot_complete() {
    let (mut state, _) = run_after_first_task();
    let completed = state.add_workflow_execution_update_completed(5, Response::default());
    let expected = "WorkflowExecutionUpdateCompletedEvent doesn't have preceding \
                    WorkflowExecutionUpdateAcceptedEvent";
    assert_eq!(completed, Err(Error::invalid_argument(expected)));
}

fn update_options(
    state: &mut MutableState,
    attributes: WorkflowExecutionOptionsUpdatedEventAttributes,
) -> Result<HistoryEvent> {
    state.add_workflow_execution_options_updated(attributes, Vec::new())
}

#[test]
fn versioning_override_moves_the_workflow_task() {
    let (mut state, _) = scheduled_run();
    let stamp = |state: &MutableState| state.execution_info().workflow_task_stamp;
    let versioning_override = VersioningOverride {
        behavior: VersioningBehavior::Pinned as i32,
        pinned_version: "deployment.build".to_owned(),
        ..Default::default()
    };
    let attributes = WorkflowExecutionOptionsUpdatedEventAttributes {
        versioning_override: Some(versioning_override),
        attached_request_id: "options".to_owned(),
        ..Default::default()
    };
    let event = update_options(&mut state, attributes.clone()).unwrap();
    assert!(event.worker_may_ignore);
    assert_eq!(stamp(&state), 1);
    assert!(state.execution_state().request_ids.contains_key("options"));
    let deployment = Deployment {
        series_name: "deployment".to_owned(),
        build_id: "build".to_owned(),
    };
    assert_eq!(state.effective_deployment(), Some(deployment));
    let behavior = state.effective_versioning_behavior();
    assert_eq!(behavior, VersioningBehavior::Pinned);
    assert_eq!(state.execution_info().worker_deployment_name, "deployment");

    // The same override again changes nothing.
    update_options(&mut state, attributes).unwrap();
    assert_eq!(stamp(&state), 1);

    let unset = WorkflowExecutionOptionsUpdatedEventAttributes {
        unset_versioning_override: true,
        ..Default::default()
    };
    update_options(&mut state, unset).unwrap();
    assert_eq!(stamp(&state), 2);
    assert_eq!(state.effective_deployment(), None);
    assert!(state.execution_info().worker_deployment_name.is_empty());
}

#[test]
fn changed_priority_moves_the_workflow_task() {
    let (mut state, _) = scheduled_run();
    let attributes = WorkflowExecutionOptionsUpdatedEventAttributes {
        priority: Some(Priority {
            priority_key: 1,
            ..Default::default()
        }),
        ..Default::default()
    };
    for _ in 0..2 {
        update_options(&mut state, attributes.clone()).unwrap();
        assert_eq!(state.execution_info().workflow_task_stamp, 1);
    }
}

#[test]
fn callbacks_are_refused() {
    let (mut state, _) = run_after_first_task();
    let attributes = WorkflowExecutionOptionsUpdatedEventAttributes {
        attached_completion_callbacks: vec![Callback::default()],
        ..Default::default()
    };
    let refused = update_options(&mut state, attributes);
    assert!(matches!(refused, Err(Error::NotPorted(_))));
}

/// An update through the registry, and again after the run is loaded.
#[tokio::test]
async fn update_registry() {
    fn registry(updates: &StoredUpdates<'_>) -> Registry {
        let namespace = "namespace".to_owned();
        Registry::new(
            updates,
            namespace,
            Handler::noop(),
            Box::new(Limits::default),
        )
    }
    fn message(body: &impl prost::Name) -> Message {
        Message {
            protocol_instance_id: "u".to_owned(),
            body: Some(Any::from_msg(body).unwrap()),
            ..Default::default()
        }
    }

    let (mut state, _) = run_after_first_task();
    let mut effects = Buffer::default();
    let no_events = loader(Vec::new(), Vec::new());
    let updates = StoredUpdates {
        state: &state,
        events: &no_events,
    };
    let updates_of_run = registry(&updates);
    let (update, existed) = updates_of_run.find_or_create(&updates, "u").await.unwrap();
    assert!(!existed);

    let mut request = update_request("u");
    request.input = Some(Input {
        name: "name".to_owned(),
        ..Default::default()
    });
    let mut store = WithEffects {
        state: &mut state,
        effects: &mut effects,
    };
    update.admit(&request, &mut store).unwrap();
    assert!(effects.apply());
    assert_eq!(updates_of_run.send(false, 3).len(), 1);

    let acceptance = Acceptance {
        accepted_request_message_id: "u/request".to_owned(),
        accepted_request_sequencing_event_id: 2,
        ..Default::default()
    };
    let outcome = Outcome {
        value: Some(outcome::Value::Success(Default::default())),
    };
    let response = Response {
        meta: Some(meta("u")),
        outcome: Some(outcome.clone()),
    };
    let mut store = WithEffects {
        state: &mut state,
        effects: &mut effects,
    };
    for message in [message(&acceptance), message(&response)] {
        update.on_protocol_message(&message, &mut store).unwrap();
    }
    let (_, events) = write(&mut state);
    assert!(effects.apply());
    assert!(update.is_completed() && updates_of_run.is_empty());

    let events = loader(events, Vec::new());
    let updates = StoredUpdates {
        state: &state,
        events: &events,
    };
    let updates_of_run = registry(&updates);
    assert!(updates_of_run.is_empty());
    let found = updates_of_run.find(&updates, "u").await.unwrap();
    assert_eq!(found.accepted_event_id(), 5);
    let status = found.wait_lifecycle_stage(Stage::Completed, std::time::Duration::ZERO, None);
    assert_eq!(status.await.unwrap().outcome, Some(outcome));
    assert!(updates_of_run.find(&updates, "other").await.is_none());
}

#[test]
fn scheduler_callback_requires_exact_root_and_envelope() {
    use temporal_chasm::component_ref::{ComponentRef, ExecutionKey};
    use temporal_proto::temporal::api::common::v1::callback::Variant;

    let root = ComponentRef::root(
        ExecutionKey {
            namespace_id: "ns".into(),
            business_id: "schedule".into(),
            run_id: "original".into(),
        },
        temporal_chasm::scheduler::archetype(),
    );
    let headers = |target: &ComponentRef, envelope| {
        let callback = temporal_chasm::nexus::generate_callback(
            target.serialize(),
            "sched-auto-one",
            envelope,
        );
        let Some(Variant::Nexus(nexus)) = callback.variant else {
            panic!("expected Nexus callback");
        };
        nexus.header
    };
    let validate = |ns, request, target: &ComponentRef, envelope| {
        super::super::callbacks::scheduler_token(ns, request, &headers(target, envelope))
    };
    let valid = validate("ns", "sched-auto-one", &root, true).unwrap();
    assert_eq!(valid.component_ref.as_ref(), root.serialize());
    assert!(validate("other", "sched-auto-one", &root, true).is_err());
    assert!(validate("ns", "different", &root, true).is_err());
    assert!(validate("ns", "sched-auto-one", &root, false).is_err());
    let mut current = root.clone();
    current.key.run_id.clear();
    let mut nested = root.clone();
    nested.path.push("Invoker".into());
    let mut other = root;
    other.archetype_id = temporal_chasm::type_id::workflow_archetype_id();
    for invalid in [current, nested, other] {
        assert!(validate("ns", "sched-auto-one", &invalid, true).is_err());
    }
}
