//! State from events, and tasks from state.

use async_trait::async_trait;
use temporal_common::clock::EventTimeSource;
use temporal_common::metrics::Handler;
use temporal_proto::temporal::api::command::v1::{
    RequestCancelExternalWorkflowExecutionCommandAttributes, StartTimerCommandAttributes,
};
use temporal_proto::temporal::api::history::v1::{
    WorkflowExecutionContinuedAsNewEventAttributes, WorkflowExecutionSignaledEventAttributes,
    WorkflowPropertiesModifiedExternallyEventAttributes,
};

use super::close::{complete_workflow, with_namespace};
use super::pending::{SCHEDULED, run_with_activity, start_activity};
use super::*;
use crate::events::{EventCache, HistoryReader};
use crate::history_builder::EventAttributes;
use crate::workflow::event_loader::EventLoader;

pub(super) type Batches = Vec<Vec<Stored<HistoryEvent>>>;

pub(super) fn write(state: &mut MutableState) -> (WorkflowSnapshot, Batches) {
    with_namespace(state);
    let closed = state.close_transaction_as_snapshot(TransactionPolicy::Active, None);
    let (snapshot, batches) = closed.unwrap();
    let batches = batches.into_iter().map(|batch| batch.events).collect();
    (snapshot, batches)
}

fn empty_run() -> MutableState {
    let mut state = MutableState::new(
        Arc::new(TestShard::default()),
        Settings::default(),
        Arc::new(Namespace::new(namespace_detail(), false, 0)),
        "workflow",
        "run",
        NOW,
    );
    with_namespace(&mut state);
    state
}

fn rebuild(batches: Batches) -> Result<MutableState> {
    let mut state = empty_run();
    let next = state.apply_events("request", batches, NewRun::default())?;
    assert!(next.is_none());
    Ok(state)
}

fn event(event_id: i64, attributes: impl EventAttributes) -> Stored<HistoryEvent> {
    let attributes = attributes.into_attributes();
    let mut event = HistoryEvent {
        event_id,
        event_time: Some(to_proto_timestamp(NOW)),
        ..Default::default()
    };
    event.set_event_type(crate::history_builder::attributes::event_type(&attributes));
    event.attributes = Some(attributes);
    Stored::new(event)
}

pub(super) fn kinds(tasks: &BTreeMap<Category, Vec<Task>>, category: Category) -> Vec<TaskKind> {
    let tasks = tasks.get(&category).into_iter().flatten();
    tasks.map(|task| task.kind.clone()).collect()
}

/// A run with an activity that has ended, one that runs, a timer, a request to cancel another
/// workflow, a signal and a workflow task.
pub(super) fn busy_run() -> MutableState {
    let mut state = run_with_activity(None);
    let started = start_activity(&mut state).unwrap();
    flush(&mut state, &started);
    let timer = StartTimerCommandAttributes {
        timer_id: "timer".to_owned(),
        start_to_fire_timeout: Some(to_proto_duration(Duration::from_secs(10))),
    };
    state.add_timer_started(4, timer).unwrap();
    let cancel = RequestCancelExternalWorkflowExecutionCommandAttributes {
        workflow_id: "other".to_owned(),
        ..Default::default()
    };
    let namespace_id = "namespace-id".to_owned();
    let request_id = "cancel-request".to_owned();
    state
        .add_request_cancel_external_initiated(4, request_id, cancel, namespace_id)
        .unwrap();
    let signal = WorkflowExecutionSignaledEventAttributes {
        signal_name: "signal".to_owned(),
        ..Default::default()
    };
    let signal = state.add_workflow_execution_signaled(signal, Vec::new());
    flush(&mut state, &signal.unwrap());
    schedule(&mut state, WorkflowTaskType::Normal);
    state
}

#[test]
fn same_state_from_events() {
    let mut original = busy_run();
    let (snapshot, batches) = write(&mut original);
    assert!(batches.len() > 1);
    let rebuilt = rebuild(batches).unwrap();

    assert_eq!(rebuilt.next_event_id(), snapshot.next_event_id);
    assert_eq!(rebuilt.execution_state().status(), Status::Running);
    let (ours, theirs) = (rebuilt.execution_info(), &snapshot.execution_info);
    assert_eq!(ours.signal_count, 1);
    assert_eq!(ours.last_first_event_id, theirs.last_first_event_id);
    assert_eq!(ours.last_running_clock, theirs.last_running_clock);
    assert_eq!(ours.search_attributes, theirs.search_attributes);
    assert_eq!(ours.auto_reset_points, theirs.auto_reset_points);
    let items = |info: &WorkflowExecutionInfo| {
        info.version_histories.clone().unwrap().histories[0]
            .items
            .clone()
    };
    assert_eq!(items(ours), items(theirs));
    assert_eq!(rebuilt.current_branch_token().unwrap(), b"branch of run");

    let theirs = original.pending_workflow_task().unwrap();
    let ours = rebuilt.pending_workflow_task().unwrap();
    assert_eq!(ours.scheduled_event_id, theirs.scheduled_event_id);
    assert_eq!((ours.attempt, ours.timeout), (1, theirs.timeout));

    let activity = |state: &MutableState| {
        let mut ai = state.pending().activity(SCHEDULED).unwrap().clone();
        ai.last_update_versioned_transition = None;
        ai
    };
    assert_eq!(activity(&rebuilt), activity(&original));
    let expiry = |state: &MutableState| state.pending().timer("timer").unwrap().expiry_time;
    assert_eq!(expiry(&rebuilt), expiry(&original));
    assert_eq!(rebuilt.pending().request_cancels().items().len(), 1);

    let transfer = Category::TRANSFER;
    assert_eq!(
        kinds(rebuilt.insert_tasks(), transfer),
        kinds(&snapshot.tasks, transfer)
    );
}

/// The first transaction of a run: its start and a workflow task.
fn new_run_events() -> Batches {
    let (mut state, event, _) = started_run(Settings::default());
    let scheduled = state.add_first_workflow_task_scheduled(None, &event, false);
    assert_eq!(scheduled, Ok(2));
    write(&mut state).1
}

#[test]
fn closed_run_and_its_successor() {
    let (mut first, _) = run_after_first_task();
    with_namespace(&mut first);
    complete_workflow(&mut first).unwrap();
    let (_, history) = write(&mut first);
    let second = new_run_events();
    let next = NewRun {
        run_id: "next".to_owned(),
        history: second[0].clone(),
    };

    let mut state = empty_run();
    let next_state = state.apply_events("request", history.clone(), next.clone());
    let next_state = next_state.unwrap().unwrap();
    assert_eq!(state.execution_state().status(), Status::Completed);
    let transfer = kinds(state.insert_tasks(), Category::TRANSFER);
    assert!(matches!(
        transfer.last(),
        Some(TaskKind::CloseExecution { .. })
    ));
    assert_eq!(next_state.execution_state().run_id, "next");
    assert_eq!(next_state.next_event_id(), 3);
    assert!(next_state.has_pending_workflow_task());

    let running = vec![history[0].clone()];
    let refused = empty_run().apply_events("request", running, next);
    assert_eq!(
        refused.err(),
        Some(Error::internal(
            "Cannot apply events for new run when current run is still running"
        ))
    );
}

#[test]
fn events_that_cannot_be_applied() {
    assert_eq!(
        rebuild(vec![Vec::new()]).err(),
        Some(Error::internal("encounter history size being zero"))
    );
    let modified = WorkflowPropertiesModifiedExternallyEventAttributes::default();
    let error = rebuild(vec![vec![event(1, modified)]]).err().unwrap();
    assert_eq!(
        error.to_string(),
        "Workflow/activity property modification not implemented"
    );
    let unknown = Stored::new(HistoryEvent {
        event_id: 1,
        event_type: 9999,
        ..Default::default()
    });
    assert_eq!(
        rebuild(vec![vec![unknown]]).err(),
        Some(Error::invalid_argument("Unknown event type: 9999"))
    );
}

#[test]
fn successor_must_have_the_announced_id() {
    let history = new_run_events();
    let continued = WorkflowExecutionContinuedAsNewEventAttributes {
        new_execution_run_id: "announced".to_owned(),
        ..Default::default()
    };
    let next = NewRun {
        run_id: "other".to_owned(),
        ..Default::default()
    };
    let batches = vec![history[0].clone(), vec![event(3, continued)]];
    let refused = empty_run().apply_events("request", batches, next);
    let message = refused.err().unwrap().to_string();
    assert!(message.ends_with("task newRunID: other, event newRunID: announced"));
}

struct Store {
    events: Vec<HistoryEvent>,
    last_batch: Vec<HistoryEvent>,
}

#[async_trait]
impl HistoryReader for Store {
    async fn read_history_branch(
        &self,
        _: i32,
        _: &[u8],
        min_event_id: i64,
        max_event_id: i64,
    ) -> Result<Vec<HistoryEvent>> {
        let range = min_event_id..max_event_id;
        let mut events = self.events.clone();
        events.retain(|event| range.contains(&event.event_id));
        if events.is_empty() {
            return Err(Error::not_found("no events"));
        }
        Ok(events)
    }

    async fn read_last_history_batch(
        &self,
        _: i32,
        _: &[u8],
        _: i64,
        _: i64,
    ) -> Result<Vec<HistoryEvent>> {
        Ok(self.last_batch.clone())
    }
}

pub(super) fn loader(events: Batches, last_batch: Batches) -> EventLoader {
    let messages = |batches: Batches| {
        let events = batches.into_iter().flatten();
        events.map(Stored::into_message).collect()
    };
    let store = Store {
        events: messages(events),
        last_batch: messages(last_batch),
    };
    let cache = EventCache::new(
        Arc::new(store),
        Arc::new(EventTimeSource::new()),
        Handler::noop(),
        1 << 20,
        Duration::HOUR,
        false,
    );
    EventLoader {
        cache: Arc::new(cache),
        shard_id: 1,
        shard_uuid: "shard".to_owned(),
    }
}

#[tokio::test]
async fn full_refresh() {
    let mut state = busy_run();
    let (_, events) = write(&mut state);
    let events = loader(events, Vec::new());
    assert!(state.insert_tasks().is_empty());
    state.refresh_tasks(&events, false).await.unwrap();

    let timers = kinds(state.insert_tasks(), Category::TIMER);
    assert!(timers.contains(&TaskKind::WorkflowRunTimeout { version: 0 }));
    let timer = |kind: &TaskKind| matches!(kind, TaskKind::UserTimer { .. });
    assert_eq!(timers.iter().filter(|kind| timer(kind)).count(), 1);
    let activity = |kind: &TaskKind| matches!(kind, TaskKind::ActivityTimeout { .. });
    assert_eq!(timers.iter().filter(|kind| activity(kind)).count(), 1);
    let visibility = kinds(state.insert_tasks(), Category::VISIBILITY);
    assert_eq!(visibility[0], TaskKind::StartVisibility { version: 0 });
    // The activity has started, so only the workflow task and the request remain.
    let transfer = kinds(state.insert_tasks(), Category::TRANSFER);
    assert!(matches!(transfer[0], TaskKind::Workflow { .. }));
    assert!(matches!(transfer[1], TaskKind::CancelExecution { .. }));
    assert_eq!(transfer.len(), 2);
}

#[tokio::test]
async fn nothing_to_refresh() {
    let mut state = busy_run();
    let (_, events) = write(&mut state);
    let mut since = *state.current_versioned_transition().unwrap();
    since.transition_count += 1;
    let refresh = PartialRefresh {
        since,
        ..Default::default()
    };
    let events = loader(events, Vec::new());
    state.refresh_some_tasks(&events, &refresh).await.unwrap();
    assert!(state.insert_tasks().is_empty());
}

#[tokio::test]
async fn closed_run_is_refreshed() {
    let (mut state, _) = run_after_first_task();
    with_namespace(&mut state);
    complete_workflow(&mut state).unwrap();
    let (_, events) = write(&mut state);
    with_namespace(&mut state);
    let events = loader(events, Vec::new());
    state.refresh_tasks(&events, true).await.unwrap();
    let transfer = kinds(state.insert_tasks(), Category::TRANSFER);
    assert!(matches!(
        transfer[..],
        [TaskKind::CloseExecution {
            skip_parent_verification: true,
            ..
        }]
    ));
    let completion = events.completion_event(&state).await.unwrap();
    assert_eq!(completion.event_id, 5);
}

#[tokio::test]
async fn termination_without_its_batch() {
    let (mut state, _) = run_after_first_task();
    with_namespace(&mut state);
    state
        .terminate_workflow("reason", None, "identity", false, Vec::new())
        .unwrap();
    let (_, events) = write(&mut state);
    let lost = loader(Vec::new(), Vec::new());
    let missing = |name| {
        Err(Error::internal(format!(
            "unable to get workflow {name} event"
        )))
    };
    assert_eq!(lost.completion_event(&state).await, missing("completion"));
    assert_eq!(lost.start_event(&state).await, missing("start"));

    let found = loader(Vec::new(), events).completion_event(&state).await;
    let found = found.unwrap();
    assert_eq!(found.event_type(), EventType::WorkflowExecutionTerminated);
}

#[tokio::test]
async fn reset_refreshes_name_only_transfers_with_the_resolved_namespace() {
    use temporal_proto::temporal::api::history::v1::{
        RequestCancelExternalWorkflowExecutionInitiatedEventAttributes,
        SignalExternalWorkflowExecutionInitiatedEventAttributes,
        StartChildWorkflowExecutionInitiatedEventAttributes,
    };
    let (mut original, _) = run_after_first_task();
    let (_, mut batches) = write(&mut original);
    batches.push(vec![
        event(
            5,
            StartChildWorkflowExecutionInitiatedEventAttributes {
                namespace: "target".into(),
                workflow_id: "child".into(),
                ..Default::default()
            },
        ),
        event(
            6,
            RequestCancelExternalWorkflowExecutionInitiatedEventAttributes {
                namespace: "target".into(),
                workflow_execution: Some(execution()),
                ..Default::default()
            },
        ),
        event(
            7,
            SignalExternalWorkflowExecutionInitiatedEventAttributes {
                namespace: "target".into(),
                workflow_execution: Some(execution()),
                ..Default::default()
            },
        ),
    ]);
    let mut detail = namespace_detail();
    let info = detail.info.as_mut().unwrap();
    info.id = "target-id".into();
    info.name = "target".into();
    let mut state = empty_run();
    state
        .provide_namespace(
            NamespaceKey::Name("target".into()),
            Ok(Arc::new(Namespace::new(detail, false, 0))),
        )
        .unwrap();
    let events = loader(batches.clone(), Vec::new());
    state
        .apply_events("request", batches, NewRun::default())
        .unwrap();
    state
        .finish_replay(vec![1], version_history::item(7, 0), 1, &events)
        .await
        .unwrap();
    let transfer = kinds(state.insert_tasks(), Category::TRANSFER);
    let mut ids = Vec::new();
    for task in transfer {
        match task {
            TaskKind::StartChildExecution {
                target_namespace_id,
                ..
            } => ids.push(target_namespace_id),
            TaskKind::CancelExecution { target, .. } | TaskKind::SignalExecution { target, .. } => {
                ids.push(target.namespace_id)
            }
            _ => {}
        }
    }
    assert_eq!(ids, ["target-id"; 3]);
}
