//! The end of a run.

use std::collections::BTreeMap;

use prost::Message as _;
use temporal_proto::temporal::api::enums::v1::{ArchivalState, RetryState};
use temporal_proto::temporal::api::history::v1::{
    WorkflowExecutionCompletedEventAttributes, WorkflowExecutionFailedEventAttributes,
};
use temporal_proto::temporal::api::worker::v1::worker_command;
use temporal_proto::temporal::api::workflowservice::v1::RequestCancelWorkflowExecutionRequest as FrontendCancelRequest;
use temporal_proto::temporal::server::api::historyservice::v1::RequestCancelWorkflowExecutionRequest;
use temporal_proto::temporal::server::api::token::v1::Task as TaskToken;

use super::pending::{SCHEDULED, last_task, run_with_activity, start_activity};
use super::*;
use crate::time;

fn own_namespace() -> NamespaceKey {
    NamespaceKey::Id("namespace-id".to_owned())
}

/// Provides the result of the lookup that every close needs.
pub(super) fn with_namespace(state: &mut MutableState) {
    let namespace = Arc::clone(&state.namespace);
    state
        .provide_namespace(own_namespace(), Ok(namespace))
        .unwrap();
}

pub(super) fn complete_workflow(state: &mut MutableState) -> Result<HistoryEvent> {
    state.add_workflow_execution_completed(WorkflowExecutionCompletedEventAttributes {
        workflow_task_completed_event_id: 4,
        new_execution_run_id: "next".to_owned(),
        ..Default::default()
    })
}

#[test]
fn completed() {
    let (mut state, _) = run_after_first_task();
    with_namespace(&mut state);
    let event = complete_workflow(&mut state).unwrap();
    assert_eq!(event.event_id, 5);
    assert!(!state.is_running());
    assert_eq!(state.execution_state().status(), Status::Completed);
    let info = state.execution_info();
    assert_eq!(info.new_execution_run_id, "next");
    assert_eq!(info.close_time, Some(to_proto_timestamp(NOW)));
    assert_eq!(state.close_version(), Ok(0));

    let transfer = last_task(&state, Category::TRANSFER);
    let expected = TaskKind::CloseExecution {
        version: 0,
        skip_parent_verification: false,
        delete_after_close: false,
        delete_stage: Default::default(),
    };
    assert_eq!(transfer.kind, expected);
    let visibility = last_task(&state, Category::VISIBILITY);
    assert_eq!(visibility.kind, TaskKind::CloseVisibility { version: 0 });
    let timer = last_task(&state, Category::TIMER);
    assert_eq!(timer.visibility_time, time::add(NOW, Duration::HOUR));
    assert!(matches!(timer.kind, TaskKind::DeleteHistoryEvent { .. }));

    assert_eq!(
        complete_workflow(&mut state),
        Err(Error::internal(
            "invalid mutable state action: mutation after finish"
        ))
    );
}

/// "Unknown" is not "not found": the default retention could be shorter than the real one.
#[test]
fn namespace_not_in_the_cache_at_close() {
    let (mut state, _) = run_after_first_task();
    let unknown = Err(Error::NamespaceNotLoaded(own_namespace()));
    assert_eq!(complete_workflow(&mut state), unknown);
}

#[test]
fn failing_namespace_lookup_at_close() {
    let (mut state, _) = run_after_first_task();
    let unavailable = ServiceError::unavailable("database");
    let lookup = state.provide_namespace(own_namespace(), Err(unavailable.clone()));
    assert_eq!(lookup, Err(unavailable.into()));
    // The failure is not remembered as "not found".
    let unknown = Err(Error::NamespaceNotLoaded(own_namespace()));
    assert_eq!(complete_workflow(&mut state), unknown);
}

#[test]
fn default_retention_of_a_deleted_namespace() {
    let (mut state, _) = run_after_first_task();
    let missing = ServiceError::namespace_not_found("namespace-id");
    state
        .provide_namespace(own_namespace(), Err(missing))
        .unwrap();
    complete_workflow(&mut state).unwrap();
    let timer = last_task(&state, Category::TIMER);
    let expected = time::add(NOW, Duration::from_hours(24));
    assert_eq!(timer.visibility_time, expected);
}

#[test]
fn archival_replaces_the_deletion() {
    let (mut state, _) = run_after_first_task();
    with_namespace(&mut state);
    let mut config = NamespaceConfig::default();
    config.set_history_archival_state(ArchivalState::Enabled);
    let detail = NamespaceDetail {
        config: Some(config),
        ..Default::default()
    };
    state.namespace = Arc::new(Namespace::new(detail, false, 0));
    state.settings.history_archival_configured = true;
    complete_workflow(&mut state).unwrap();
    let archival = last_task(&state, Category::ARCHIVAL);
    assert_eq!(archival.kind, TaskKind::ArchiveExecution { version: 0 });
    assert_eq!(archival.visibility_time, NOW);
    let timers = &state.insert_tasks()[&Category::TIMER];
    let deletes = |task: &Task| matches!(task.kind, TaskKind::DeleteHistoryEvent { .. });
    assert!(!timers.iter().any(deletes));
}

#[test]
fn failed_and_timed_out() {
    let (mut state, _) = run_after_first_task();
    with_namespace(&mut state);
    let attributes = WorkflowExecutionFailedEventAttributes {
        retry_state: RetryState::InProgress as i32,
        new_execution_run_id: "retry".to_owned(),
        ..Default::default()
    };
    state.add_workflow_execution_failed(attributes).unwrap();
    assert_eq!(state.execution_state().status(), Status::Failed);
    assert_eq!(state.execution_info().new_execution_run_id, "retry");

    let (mut state, _) = run_after_first_task();
    with_namespace(&mut state);
    let timed_out = state.time_out_workflow(RetryState::Timeout, String::new());
    timed_out.unwrap();
    assert_eq!(state.execution_state().status(), Status::TimedOut);
}

/// A started workflow task fails first. A deletion needs neither the retention nor visibility.
#[test]
fn terminated_during_a_workflow_task() {
    let (mut state, _) = scheduled_run();
    start(&mut state);
    state
        .terminate_workflow("reason", None, "identity", true, Vec::new())
        .unwrap();
    assert_eq!(state.next_event_id(), 6);
    assert_eq!(state.execution_state().status(), Status::Terminated);
    // The failure of the workflow task starts a new batch.
    assert_eq!(state.execution_info().completion_event_batch_id, 4);
    assert!(!state.has_pending_workflow_task());
    let transfer = last_task(&state, Category::TRANSFER);
    let expected = TaskKind::CloseExecution {
        version: 0,
        skip_parent_verification: false,
        delete_after_close: true,
        delete_stage: Default::default(),
    };
    assert_eq!(transfer.kind, expected);
    let visibility = last_task(&state, Category::VISIBILITY);
    assert_ne!(visibility.kind, TaskKind::CloseVisibility { version: 0 });
}

#[test]
fn running_activities_are_canceled() {
    let mut state = run_with_activity(None);
    with_namespace(&mut state);
    start_activity(&mut state);
    let clock = VectorClock {
        clock: 3,
        ..Default::default()
    };
    let changed = state.pending.change_and_sync_activity(SCHEDULED, |ai| {
        ai.worker_control_task_queue = "control".to_owned();
        ai.started_clock = Some(clock);
    });
    changed.unwrap();
    complete_workflow(&mut state).unwrap();
    let TaskKind::WorkerCommands {
        commands,
        control_task_queue,
    } = &last_task(&state, Category::OUTBOUND).kind
    else {
        panic!("no commands for the worker");
    };
    assert_eq!(control_task_queue, "control");
    let [command] = &commands[..] else {
        panic!("{commands:?}");
    };
    let Some(worker_command::Type::CancelActivity(cancel)) = &command.r#type else {
        panic!("{command:?}");
    };
    let token = TaskToken::decode(cancel.task_token.clone()).unwrap();
    let expected = TaskToken {
        namespace_id: "namespace-id".to_owned(),
        workflow_id: "workflow".to_owned(),
        run_id: "run".to_owned(),
        scheduled_event_id: SCHEDULED,
        attempt: 1,
        activity_id: "a".to_owned(),
        activity_type: "activity".to_owned(),
        clock: Some(clock),
        ..Default::default()
    };
    assert_eq!(token, expected);
}

#[test]
fn commands_for_the_worker_of_an_activity() {
    let mut state = run_with_activity(None);
    start_activity(&mut state);
    let set = |state: &mut MutableState, queue: &str, clock| {
        let changed = state.pending.change_and_sync_activity(SCHEDULED, |ai| {
            ai.worker_control_task_queue = queue.to_owned();
            ai.started_clock = clock;
        });
        changed.unwrap();
        state.cancel_activity_command(state.pending().activity(SCHEDULED).unwrap())
    };
    let clock = Some(VectorClock::default());
    assert_eq!(set(&mut state, "", clock), None);
    // It waits for its next attempt.
    assert_eq!(set(&mut state, "control", None), None);
    let (queue, command) = set(&mut state, "control", clock).unwrap();
    assert_eq!(queue, "control");

    let commands = BTreeMap::from([(queue, vec![command])]);
    state.settings.enable_cancel_activity_worker_command = false;
    state.add_worker_commands(commands.clone());
    assert!(!state.insert_tasks().contains_key(&Category::OUTBOUND));
    state.settings.enable_cancel_activity_worker_command = true;
    state.add_worker_commands(commands.clone());
    let expected = TaskKind::WorkerCommands {
        commands: commands["control"].clone(),
        control_task_queue: "control".to_owned(),
    };
    assert_eq!(last_task(&state, Category::OUTBOUND).kind, expected);
}

#[test]
fn cancel_requested_once() {
    let (mut state, _) = run_after_first_task();
    let request = RequestCancelWorkflowExecutionRequest {
        cancel_request: Some(FrontendCancelRequest {
            request_id: "cancel".to_owned(),
            reason: "reason".to_owned(),
            ..Default::default()
        }),
        ..Default::default()
    };
    let event = state.add_workflow_execution_cancel_requested(request.clone());
    assert_eq!(flush(&mut state, &event.unwrap()), 5);
    assert!(state.execution_info().cancel_requested);
    assert_eq!(state.execution_info().cancel_request_id, "cancel");
    assert_eq!(
        state.add_workflow_execution_cancel_requested(request),
        Err(invalid_action("add-workflow-cancel-requested-event"))
    );
}

#[test]
fn schedules_at_most_one_workflow_task() {
    let (mut state, _) = run_after_first_task();
    state.schedule_workflow_task().unwrap();
    state.schedule_workflow_task().unwrap();
    assert_eq!(state.next_event_id(), 6);
}

/// The ID that Go calculates for "workflow.workflow" is compared in the differential test.
#[test]
fn deletion_names_the_archetype() {
    let (mut state, _) = run_after_first_task();
    with_namespace(&mut state);
    complete_workflow(&mut state).unwrap();
    let timer = last_task(&state, Category::TIMER);
    let TaskKind::DeleteHistoryEvent { archetype_id, .. } = timer.kind else {
        panic!("{timer:?}");
    };
    let expected = temporal_common::farm::fingerprint32(b"workflow.workflow");
    assert_eq!(archetype_id, expected);
}

#[test]
fn cancellation_evidence() {
    let mut previous = None;
    for id in ["db5d38bb-8c98-5640-bb3d-b1819326096a", "other-caller"] {
        let (mut state, _) = run_after_first_task();
        let event = state
            .add_workflow_execution_cancel_requested(RequestCancelWorkflowExecutionRequest {
                cancel_request: Some(FrontendCancelRequest {
                    request_id: id.into(),
                    identity: "same".into(),
                    reason: "same".into(),
                    ..Default::default()
                }),
                ..Default::default()
            })
            .unwrap();
        assert_eq!(state.execution_info().cancel_request_id, id);
        assert!(event.attributes.is_some());
        assert!(event.links.is_empty());
        if let Some(attrs) = previous.replace(event.attributes.clone()) {
            assert_eq!(attrs, event.attributes);
        }
        if let Some(dir) = std::env::var_os("CANCEL_EVIDENCE") {
            let path = |name: &str| std::path::Path::new(&dir).join(format!("{name}{id}"));
            let info = state.execution_info().encode_to_vec();
            std::fs::write(path("rust-info"), info).unwrap();
            std::fs::write(path("rust-event"), event.encode_to_vec()).unwrap();
            let info = std::fs::read(path("go-info")).unwrap();
            let info = WorkflowExecutionInfo::decode(info.as_slice()).unwrap();
            assert!(info.cancel_requested);
            assert_eq!(info.cancel_request_id, id);
            let data = std::fs::read(path("go-event")).unwrap();
            let other = HistoryEvent::decode(data.as_slice()).unwrap();
            assert_eq!(other.attributes, event.attributes);
            assert!(other.links.is_empty());
        }
        let (mut replay, _) = run_after_first_task();
        replay.apply_workflow_execution_cancel_requested();
        assert!(replay.execution_info().cancel_requested);
        assert!(replay.execution_info().cancel_request_id.is_empty());
    }
}
