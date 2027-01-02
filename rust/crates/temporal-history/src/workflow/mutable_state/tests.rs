mod chain;
mod changes;
mod close;
mod pending;
mod rebuild;
mod standalone_retry;
mod standalone_retry_pickup;
mod state_sync;
mod transaction;

use std::sync::Mutex;
use std::sync::atomic::{AtomicI64, Ordering};

use temporal_proto::temporal::api::common::v1::{
    WorkerVersionStamp, WorkflowExecution, WorkflowType,
};
use temporal_proto::temporal::api::enums::v1::{
    TaskQueueKind, TimeoutType, WorkflowTaskFailedCause,
};
use temporal_proto::temporal::api::taskqueue::v1::TaskQueue;
use temporal_proto::temporal::api::workflowservice::v1::{
    RespondWorkflowTaskCompletedRequest, StartWorkflowExecutionRequest as FrontendStartRequest,
};
use temporal_proto::temporal::server::api::enums::v1::WorkflowTaskType;
use temporal_proto::temporal::server::api::historyservice::v1::StartWorkflowExecutionRequest;
use temporal_proto::temporal::server::api::persistence::v1::{
    NamespaceConfig, NamespaceDetail, NamespaceInfo,
};

use temporal_searchattribute::sadefs as attributes;

use super::versioning::decode_keyword_list;
use super::*;
use crate::tasks::{TaskKind, WorkflowTaskTimeout};

const NOW: Time = match Time::from_timestamp(1_700_000_000, 0) {
    Some(time) => time,
    None => panic!("valid timestamp"),
};

#[derive(Default)]
struct TestShard {
    clock: AtomicI64,
    /// How long the test runs.
    seconds: AtomicI64,
    memory_tasks: Mutex<Vec<Task>>,
}

impl Shard for TestShard {
    fn now(&self) -> Time {
        NOW + chrono::Duration::seconds(self.seconds.load(Ordering::SeqCst))
    }

    fn generate_task_ids(&self, count: usize) -> Result<Vec<i64>> {
        let first = self.clock.fetch_add(count as i64, Ordering::SeqCst);
        Ok((first..first + count as i64).collect())
    }

    fn new_vector_clock(&self) -> Result<VectorClock> {
        self.clock.fetch_add(1, Ordering::SeqCst);
        Ok(self.current_vector_clock())
    }

    fn current_vector_clock(&self) -> VectorClock {
        VectorClock {
            clock: self.clock.load(Ordering::SeqCst),
            ..Default::default()
        }
    }

    fn add_speculative_workflow_task_timeout_task(&self, task: Task) -> Result<()> {
        self.memory_tasks.lock().unwrap().push(task);
        Ok(())
    }

    fn cache_event(&self, _: &WorkflowKey, _: &HistoryEvent) {}

    fn current_cluster_name(&self) -> String {
        "active".to_owned()
    }

    fn cluster_name_for_failover_version(&self, _: bool, version: i64) -> String {
        let cluster = if version % 10 == 2 {
            "standby"
        } else {
            "active"
        };
        cluster.to_owned()
    }

    fn is_version_from_same_cluster(&self, a: i64, b: i64) -> bool {
        (a - b) % 10 == 0
    }

    fn new_history_branch(
        &self,
        workflow: &WorkflowKey,
        _: Duration,
        _: Duration,
        _: Duration,
    ) -> Result<Bytes> {
        Ok(format!("branch of {}", workflow.run_id).into())
    }

    fn random(&self) -> f64 {
        0.0
    }
}

fn execution() -> WorkflowExecution {
    WorkflowExecution {
        workflow_id: "workflow".to_owned(),
        run_id: "run".to_owned(),
    }
}

fn queue(name: &str) -> TaskQueue {
    TaskQueue {
        name: name.to_owned(),
        kind: TaskQueueKind::Normal as i32,
        ..Default::default()
    }
}

fn namespace_detail() -> NamespaceDetail {
    NamespaceDetail {
        info: Some(NamespaceInfo {
            id: "namespace-id".to_owned(),
            name: "namespace".to_owned(),
            ..Default::default()
        }),
        config: Some(NamespaceConfig {
            retention: Some(to_proto_duration(Duration::HOUR)),
            ..Default::default()
        }),
        ..Default::default()
    }
}

/// A started run without a workflow task.
fn started_run(settings: Settings) -> (MutableState, HistoryEvent, Arc<TestShard>) {
    started_run_in(Namespace::new(namespace_detail(), false, 0), settings)
}

fn started_run_in(
    namespace: Namespace,
    settings: Settings,
) -> (MutableState, HistoryEvent, Arc<TestShard>) {
    let shard = Arc::new(TestShard::default());
    let namespace = Arc::new(namespace);
    let execution = execution();
    let mut state = MutableState::new(
        Arc::clone(&shard) as Arc<dyn Shard>,
        settings,
        namespace,
        &execution.workflow_id,
        &execution.run_id,
        NOW,
    );
    let request = StartWorkflowExecutionRequest {
        attempt: 1,
        start_request: Some(FrontendStartRequest {
            request_id: "request".to_owned(),
            workflow_type: Some(WorkflowType {
                name: "type".to_owned(),
            }),
            task_queue: Some(queue("queue")),
            workflow_run_timeout: Some(to_proto_duration(Duration::from_secs(100))),
            workflow_task_timeout: Some(to_proto_duration(Duration::from_secs(10))),
            ..Default::default()
        }),
        ..Default::default()
    };
    let event = state
        .add_workflow_execution_started(&execution, &request)
        .unwrap();
    (state, event, shard)
}

/// A run with a scheduled first workflow task.
fn scheduled_run() -> (MutableState, Arc<TestShard>) {
    let (mut state, event, shard) = started_run(Settings::default());
    let scheduled = state.add_first_workflow_task_scheduled(None, &event, false);
    assert_eq!(scheduled.unwrap(), 2);
    // The first transaction would write these.
    let histories = state.execution_info.version_histories.as_mut().unwrap();
    histories.histories[0].items = vec![version_history::item(2, 0)];
    state.execution_info.transition_history = vec![VersionedTransition {
        namespace_failover_version: 0,
        transition_count: 1,
    }];
    (state, shard)
}

fn start(state: &mut MutableState) -> (Option<HistoryEvent>, WorkflowTask) {
    let start = WorkflowTaskStart {
        scheduled_event_id: state.execution_info().workflow_task_scheduled_event_id,
        request_id: "start-request".to_owned(),
        task_queue: Some(state.current_task_queue()),
        identity: "worker".to_owned(),
        ..Default::default()
    };
    state.add_workflow_task_started(start).unwrap()
}

fn limits() -> WorkflowTaskCompletionLimits {
    WorkflowTaskCompletionLimits {
        max_reset_points: 2,
        max_search_attribute_value_size: 2048,
    }
}

fn complete(state: &mut MutableState, checksum: &str) -> Option<HistoryEvent> {
    let mut task = state.started_workflow_task().unwrap();
    let request = RespondWorkflowTaskCompletedRequest {
        identity: "worker".to_owned(),
        binary_checksum: checksum.to_owned(),
        ..Default::default()
    };
    let completed = state.add_workflow_task_completed(&mut task, &request, limits());
    completed.unwrap()
}

/// A run whose first workflow task is completed. The next event ID is 5.
fn run_after_first_task() -> (MutableState, Arc<TestShard>) {
    let (mut state, shard) = scheduled_run();
    start(&mut state);
    complete(&mut state, "");
    assert_eq!(state.next_event_id(), 5);
    (state, shard)
}

fn assert_size(state: &MutableState) {
    assert_eq!(
        state.approximate_size(),
        size_of(&state.execution_info, &state.execution_state) + state.pending.size()
    );
}

fn schedule(state: &mut MutableState, kind: WorkflowTaskType) -> WorkflowTask {
    state.add_workflow_task_scheduled(false, kind).unwrap()
}

/// Writes an event that came from outside of a workflow task, and returns its ID.
fn flush(state: &mut MutableState, event: &HistoryEvent) -> i64 {
    assert_eq!(event.event_id, BUFFERED_EVENT_ID);
    state.flush_buffered_events();
    state.next_event_id() - 1
}

fn timers(state: &MutableState) -> usize {
    state
        .insert_tasks()
        .get(&Category::TIMER)
        .map_or(0, Vec::len)
}

#[test]
fn start_of_a_run() {
    let (state, event, _) = started_run(Settings::default());
    assert_eq!(event.event_id, 1);
    let info = state.execution_info();
    assert_eq!(info.first_execution_run_id, "run");
    assert_eq!(info.original_execution_run_id, "run");
    assert_eq!(info.root_workflow_id, "workflow");
    assert_eq!(info.task_queue, "queue");
    assert_eq!(state.execution_state().create_request_id, "request");
    assert_eq!(
        info.workflow_run_expiration_time,
        Some(to_proto_timestamp(NOW + chrono::Duration::seconds(100)))
    );
    assert_size(&state);

    let timer = &state.insert_tasks()[&Category::TIMER];
    assert_eq!(timer.len(), 1);
    assert_eq!(timer[0].kind, TaskKind::WorkflowRunTimeout { version: 0 });
    let visibility = &state.insert_tasks()[&Category::VISIBILITY];
    assert_eq!(visibility[0].kind, TaskKind::StartVisibility { version: 0 });
}

#[test]
fn only_one_start() {
    let (mut state, _, _) = started_run(Settings::default());
    let again = state.add_workflow_execution_started(&execution(), &Default::default());
    assert_eq!(
        again,
        Err(Error::internal(
            "add-workflow-started-event operation failed"
        ))
    );
}

#[test]
fn conflicting_run() {
    let (mut state, event, _) = started_run(Settings::default());
    let mut other = execution();
    other.run_id = "other".to_owned();
    assert_eq!(
        state.apply_workflow_execution_started(None, &other, "", &event),
        Err(Error::internal("applying conflicting run ID: run != other"))
    );
}

#[test]
fn normal_workflow_task() {
    let (mut state, _) = scheduled_run();
    let transfer = &state.insert_tasks()[&Category::TRANSFER];
    let expected = TaskKind::Workflow {
        task_queue: "queue".to_owned(),
        scheduled_event_id: 2,
        version: 0,
        stamp: 0,
    };
    assert_eq!(transfer[0].kind, expected);
    assert_eq!(
        state.add_workflow_task_scheduled(false, WorkflowTaskType::Normal),
        Err(invalid_action("add-workflowtask-scheduled-event"))
    );

    let (event, task) = start(&mut state);
    assert_eq!(event.unwrap().event_id, 3);
    assert_eq!((task.started_event_id, task.attempt), (3, 1));
    // The run timeout and the start-to-close timeout.
    assert_eq!(timers(&state), 2);

    let event = complete(&mut state, "checksum").unwrap();
    assert_eq!(event.event_id, 4);
    assert!(!state.has_pending_workflow_task());
    assert!(state.has_completed_any_workflow_task());
    let info = state.execution_info();
    let points = &info.auto_reset_points.as_ref().unwrap().points;
    assert_eq!(points.len(), 1);
    assert!(points[0].resettable);
    let list = |name| decode_keyword_list(&info.search_attributes[name]).unwrap();
    assert_eq!(list(attributes::BUILD_IDS), ["unversioned"]);
    assert_eq!(list(attributes::BINARY_CHECKSUMS), ["checksum"]);
    // The timer would fire within the limit, so it is deleted.
    let deleted = &state.best_effort_delete_tasks()[&Category::TIMER];
    assert_eq!(deleted.len(), 1);
}

#[test]
fn reset_points_are_limited() {
    let (mut state, _) = scheduled_run();
    for checksum in ["a", "b", "b", "c"] {
        if !state.has_pending_workflow_task() {
            schedule(&mut state, WorkflowTaskType::Normal);
        }
        start(&mut state);
        complete(&mut state, checksum);
    }
    let points = &state.execution_info().auto_reset_points;
    let points = points.iter().flat_map(|points| &points.points);
    let checksums: Vec<_> = points.map(|point| &point.binary_checksum[..]).collect();
    assert_eq!(checksums, ["b", "c"]);
}

fn fail(state: &mut MutableState, cause: WorkflowTaskFailedCause) -> Option<HistoryEvent> {
    let mut task = state.pending_workflow_task().unwrap();
    let failure = WorkflowTaskFailure {
        cause,
        ..Default::default()
    };
    state.add_workflow_task_failed(&mut task, failure).unwrap()
}

#[test]
fn retries_are_transient() {
    let (mut state, _) = scheduled_run();
    start(&mut state);
    let event = fail(&mut state, WorkflowTaskFailedCause::BadBinary);
    assert_eq!(event.unwrap().event_id, 4);

    for attempt in 2..=5 {
        let task = schedule(&mut state, WorkflowTaskType::Normal);
        assert_eq!((task.scheduled_event_id, task.attempt), (5, attempt));
        // 5 s for the fourth attempt, then twice as much, both without the random part.
        let timeout = [10, 10, 14, 18][attempt as usize - 2];
        assert_eq!(task.timeout, Duration::from_secs(timeout));
        let (event, task) = start(&mut state);
        assert_eq!((event, task.started_event_id), (None, 6));
        assert_eq!(state.next_event_id(), 5);
        if attempt < 5 {
            assert_eq!(fail(&mut state, WorkflowTaskFailedCause::BadBinary), None);
        }
    }
    let info = state.transient_workflow_task_info(&state.pending_workflow_task().unwrap(), "");
    let ids: Vec<_> = info
        .history_suffix
        .iter()
        .map(|event| event.event_id)
        .collect();
    assert_eq!(ids, [5, 6]);

    // The events of the successful attempt are written.
    let event = complete(&mut state, "").unwrap();
    assert_eq!(event.event_id, 7);
    assert_eq!(state.execution_info().workflow_task_attempt, 1);
}

#[test]
fn reported_problems() {
    let (mut state, _) = scheduled_run();
    let name = attributes::TEMPORAL_REPORTED_PROBLEMS;
    for attempt in 1..=5 {
        if attempt > 1 {
            schedule(&mut state, WorkflowTaskType::Normal);
        }
        start(&mut state);
        assert!(!state.execution_info().search_attributes.contains_key(name));
        fail(&mut state, WorkflowTaskFailedCause::BadBinary);
    }
    let problems = decode_keyword_list(&state.execution_info().search_attributes[name]);
    assert_eq!(
        problems.unwrap(),
        [
            "category=WorkflowTaskFailed",
            "cause=WorkflowTaskFailedCauseBadBinary"
        ]
    );
    schedule(&mut state, WorkflowTaskType::Normal);
    start(&mut state);
    complete(&mut state, "");
    assert!(!state.execution_info().search_attributes.contains_key(name));
    assert_eq!(state.execution_info().last_workflow_task_failure, None);
}

#[test]
fn sticky_queue_timeout() {
    let (mut state, _) = run_after_first_task();
    let timeout = Some(to_proto_duration(Duration::from_secs(5)));
    state.set_sticky_task_queue("sticky", timeout).unwrap();
    let mut task = schedule(&mut state, WorkflowTaskType::Normal);
    let current = state.current_task_queue();
    assert_eq!(current.kind(), TaskQueueKind::Sticky);
    assert_eq!((&*current.name, &*current.normal_name), ("sticky", "queue"));
    // Run timeout, start-to-close of the first task, and schedule-to-start.
    assert_eq!(timers(&state), 3);

    let event = state.add_workflow_task_schedule_to_start_timeout(&mut task);
    assert_eq!(event.unwrap().event_id, 6);
    assert!(!state.is_sticky_task_queue_set());
    // Not a failed attempt, so the next one is a normal task.
    assert_eq!(state.execution_info().workflow_task_attempt, 1);
}

#[test]
fn start_to_close_timeout() {
    let (mut state, _) = scheduled_run();
    let (_, mut task) = start(&mut state);
    let event = state
        .add_workflow_task_timed_out(&mut task)
        .unwrap()
        .unwrap();
    assert_eq!(event.event_type(), EventType::WorkflowTaskTimedOut);
    assert_eq!(state.execution_info().workflow_task_attempt, 2);
}

#[test]
fn speculative_task_that_changes_nothing_is_dropped() {
    let (mut state, shard) = run_after_first_task();
    let task = schedule(&mut state, WorkflowTaskType::Speculative);
    assert_eq!(task.scheduled_event_id, 5);
    let scheduled = shard.memory_tasks.lock().unwrap()[0].clone();
    assert!(state.is_speculative_timeout_task(&scheduled));

    let (event, _) = start(&mut state);
    assert_eq!(event, None);
    // The start replaced the timeout.
    assert!(!state.is_speculative_timeout_task(&scheduled));
    let TaskKind::WorkflowTaskTimeout(timeout) = &scheduled.kind else {
        panic!("wrong task {scheduled:?}");
    };
    assert_eq!(timeout.timeout_type, TimeoutType::ScheduleToStart);
    assert!(timeout.cancel.is_cancelled());

    assert_eq!(complete(&mut state, ""), None);
    assert_eq!(state.next_event_id(), 5);
    assert!(!state.has_pending_workflow_task());
}

#[test]
fn speculative_task_is_converted() {
    let (mut state, _) = run_after_first_task();
    schedule(&mut state, WorkflowTaskType::Speculative);
    start(&mut state);
    let before = timers(&state);
    state.convert_speculative_workflow_task_to_normal().unwrap();
    assert_eq!(state.next_event_id(), 7);
    assert_eq!(timers(&state), before + 1);
    let task = state.started_workflow_task().unwrap();
    assert_eq!(task.kind, WorkflowTaskType::Normal);
    assert_eq!(complete(&mut state, "").unwrap().event_id, 7);
}

#[test]
fn suggests_continue_as_new() {
    let settings = Settings {
        history_count_suggest_continue_as_new: 3,
        ..Default::default()
    };
    let (mut state, event, _) = started_run(settings);
    let scheduled = state.add_first_workflow_task_scheduled(None, &event, false);
    scheduled.unwrap();
    let (_, task) = start(&mut state);
    assert!(task.suggest_continue_as_new);
    assert_eq!(task.suggest_continue_as_new_reasons.len(), 1);
}

#[test]
fn build_id_of_the_first_worker_is_assigned() {
    let (mut state, _) = scheduled_run();
    let start = WorkflowTaskStart {
        scheduled_event_id: 2,
        version_stamp: Some(WorkerVersionStamp {
            build_id: "build".to_owned(),
            use_versioning: true,
        }),
        ..Default::default()
    };
    let (_, task) = state.add_workflow_task_started(start).unwrap();
    assert_eq!(task.build_id, "build");
    let info = state.execution_info();
    assert_eq!(info.assigned_build_id, "build");
    let build_ids = decode_keyword_list(&info.search_attributes[attributes::BUILD_IDS]);
    assert_eq!(build_ids.unwrap(), ["assigned:build", "versioned:build"]);
}

#[test]
fn record_round_trip() {
    let (mut state, shard) = scheduled_run();
    let record = state.to_record();
    let namespace = Arc::clone(&state.namespace);
    let shard = shard as Arc<dyn Shard>;
    let loaded =
        MutableState::from_record(shard, Settings::default(), namespace, record.clone(), 7);
    let mut loaded = loaded.unwrap();
    assert_eq!(loaded.to_record(), record);
    assert_eq!(loaded.update_condition(), (3, 7));
    assert!(!loaded.is_state_dirty());
    start(&mut loaded);
    start(&mut state);
    assert_eq!(loaded.next_event_id(), state.next_event_id());
}

#[test]
fn unported_records_are_refused() {
    let (state, shard) = scheduled_run();
    let mut record = state.to_record();
    record.execution_info.time_skipping_info = Some(Default::default());
    let namespace = Arc::clone(&state.namespace);
    let loaded = MutableState::from_record(shard, Settings::default(), namespace, record, 1);
    assert!(matches!(loaded.err(), Some(Error::NotPorted(_))));
}

#[test]
fn matching_validates_task_stamp_and_started_event() {
    use crate::engine::{activity_valid, workflow_valid};

    let (mut state, _) = scheduled_run();
    let task = state.pending_workflow_task().unwrap();
    let id = task.scheduled_event_id;
    assert!(workflow_valid(&state, id, task.stamp));
    assert!(!workflow_valid(&state, id, task.stamp + 1));
    assert!(!workflow_valid(&state, id + 1, task.stamp));
    start(&mut state);
    assert!(!workflow_valid(&state, id, task.stamp));

    let mut state = pending::run_with_activity(None);
    let id = pending::SCHEDULED;
    let stamp = state.pending().activity(id).unwrap().stamp;
    assert!(activity_valid(&state, id, stamp));
    assert!(!activity_valid(&state, id + 1, stamp));
    assert!(!activity_valid(&state, id, stamp + 1));
    pending::start_activity(&mut state);
    assert!(!activity_valid(&state, id, stamp));
}

#[test]
fn persisted_workflow_timeout_redelivers_once() {
    use crate::engine::background::apply_timeout;
    for sticky in [false, true] {
        let mut state = if sticky {
            let (mut state, _) = run_after_first_task();
            state
                .set_sticky_task_queue("sticky", Some(to_proto_duration(Duration::SECOND)))
                .unwrap();
            schedule(&mut state, WorkflowTaskType::Normal);
            state
        } else {
            let (mut state, _) = scheduled_run();
            start(&mut state);
            state
        };
        let timer = state.insert_tasks()[&Category::TIMER]
            .iter()
            .rev()
            .find_map(|t| match &t.kind {
                TaskKind::WorkflowTaskTimeout(timer) => Some((t.clone(), timer.clone())),
                _ => None,
            })
            .unwrap();
        let (timer, info) = timer;
        let before = state.insert_tasks()[&Category::TRANSFER].len();
        let with = |change: fn(&mut WorkflowTaskTimeout)| {
            let mut info = info.clone();
            change(&mut info);
            Task {
                kind: TaskKind::WorkflowTaskTimeout(info),
                ..timer.clone()
            }
        };
        let stale = with(|info| info.schedule_attempt += 1);
        assert!(!apply_timeout(&mut state, &stale).unwrap());
        let stale = with(|info| info.stamp += 1);
        assert!(!apply_timeout(&mut state, &stale).unwrap());
        assert!(apply_timeout(&mut state, &timer).unwrap());
        assert!(!apply_timeout(&mut state, &timer).unwrap());
        let pending = state.pending_workflow_task().unwrap();
        assert_eq!(pending.attempt, if sticky { 1 } else { 2 });
        assert!(!state.is_sticky_task_queue_set());
        let transfers = &state.insert_tasks()[&Category::TRANSFER];
        assert_eq!(transfers.len(), before + 1);
        assert!(
            matches!(&transfers.last().unwrap().kind, TaskKind::Workflow { scheduled_event_id, .. } if *scheduled_event_id == pending.scheduled_event_id)
        );
    }
}

#[test]
fn visibility_snapshots_follow_workflow_status() {
    use crate::engine::background::visibility_base;
    let (mut state, _) = run_after_first_task();
    let mut task = Task::new(
        state.workflow_key(),
        NOW,
        TaskKind::StartVisibility { version: 0 },
    );
    task.task_id = 41;
    let open = visibility_base(&state, &task, 7);
    assert_eq!(open.task_id, 41);
    assert_eq!(open.shard_id, 7);
    assert_eq!(open.task_queue, "queue");
    assert_eq!(open.status, Status::Running as i32);
    close::with_namespace(&mut state);
    state
        .add_workflow_execution_completed(Default::default())
        .unwrap();
    task.task_id = 42;
    task.kind = TaskKind::CloseVisibility { version: 0 };
    let closed = visibility_base(&state, &task, 7);
    assert_eq!(closed.status, Status::Completed as i32);
    assert_eq!(closed.task_id, 42);
    assert_eq!(closed.execution, open.execution);
    assert_eq!(closed.start_time, open.start_time);
}

#[test]
fn reset_reapplies_only_matching_nexus_outcomes_once() {
    use temporal_proto::temporal::api::enums::v1::ResetReapplyExcludeType;
    use temporal_proto::temporal::api::history::v1::{
        NexusOperationCompletedEventAttributes, NexusOperationScheduledEventAttributes,
    };

    let (mut state, _, _) = started_run(Settings::default());
    let (scheduled, batch) = state.add_nexus_event(
        NexusOperationScheduledEventAttributes {
            request_id: "operation".into(),
            ..Default::default()
        },
        |_| {},
    );
    state.apply_nexus_event(batch, &scheduled).unwrap();
    let outcome = |request: &str| {
        state.history.create(
            NexusOperationCompletedEventAttributes {
                scheduled_event_id: scheduled.event_id,
                request_id: request.into(),
                ..Default::default()
            },
            NOW,
        )
    };
    let stale = outcome("another");
    let completed = outcome("operation");
    let before = state.history.next_event_id();
    let none = BTreeSet::new();
    state.reapply_event(&scheduled, &none).unwrap();
    state.reapply_event(&stale, &none).unwrap();
    state
        .reapply_event(
            &completed,
            &BTreeSet::from([ResetReapplyExcludeType::Nexus as i32]),
        )
        .unwrap();
    assert_eq!(state.history.buffered_events().count(), 0);
    state.reapply_event(&completed, &none).unwrap();
    state.reapply_event(&completed, &none).unwrap();
    assert_eq!(state.history.buffered_events().count(), 1);
    state.flush_buffered_events();
    assert_eq!(state.history.next_event_id(), before + 1);
}

#[test]
fn time_skipping_rebuild_requires_clock_and_does_not_append() {
    use temporal_proto::temporal::api::common::v1::{FastForwardConfig, TimeSkippingConfig};
    use temporal_proto::temporal::api::history::v1::{
        WorkflowExecutionTimeSkippingTransitionedEventAttributes as Transition,
        history_event::Attributes,
    };
    let (mut state, _) = run_after_first_task();
    let event = |target_time, disabled_after_fast_forward| HistoryEvent {
        event_time: Some(to_proto_timestamp(NOW)),
        attributes: Some(
            Attributes::WorkflowExecutionTimeSkippingTransitionedEventAttributes(Transition {
                target_time,
                disabled_after_fast_forward,
                ..Default::default()
            }),
        ),
        ..Default::default()
    };
    let disable = event(None, true);
    state.administrative_rebuild = true;
    assert!(state.replay_time_transition(&disable).is_err());
    state.settings.time_skipping_enabled = true;
    state.settings.max_skip = Duration::from_secs(100);
    let config = TimeSkippingConfig {
        enabled: true,
        max_session_skip_count: 3,
        fast_forward_config: Some(FastForwardConfig {
            id: "rebuild".to_owned(),
            duration: Some(to_proto_duration(Duration::from_secs(70))),
            ..Default::default()
        }),
        ..Default::default()
    };
    state.start_skipping(&config, None).unwrap();
    let next = state.next_event_id();
    state.administrative_rebuild = false;
    assert!(state.replay_time_transition(&disable).is_err());
    state.administrative_rebuild = true;
    assert!(state.replay_time_transition(&event(None, false)).is_err());
    state.replay_time_transition(&disable).unwrap();
    assert!(state.replay_time_transition(&disable).is_err());
    assert_eq!(state.next_event_id(), next);
    assert_eq!(state.now(), NOW);
    let ts = state.execution_info.time_skipping_info.as_ref().unwrap();
    assert_eq!(ts.session_skip_count, 1);
    assert!(ts.fast_forward_info.as_ref().unwrap().has_reached);
    assert!(!ts.config.as_ref().unwrap().enabled);
}

#[test]
fn time_skipping_overdue_replay_counts_recorded_skips_once() {
    use temporal_proto::temporal::api::common::v1::{
        FastForwardConfig, TimeSkippingConfig, TimeSkippingStatePropagation,
    };
    use temporal_proto::temporal::api::history::v1::{
        WorkflowExecutionTimeSkippingTransitionedEventAttributes as Transition,
        history_event::Attributes,
    };
    let (mut state, _) = run_after_first_task();
    state.administrative_rebuild = true;
    state.settings.time_skipping_enabled = true;
    state.settings.max_skip = Duration::from_secs(100);
    let config = TimeSkippingConfig {
        enabled: true,
        max_session_skip_count: 5,
        fast_forward_config: Some(FastForwardConfig {
            id: "inherited".to_owned(),
            duration: Some(to_proto_duration(Duration::from_secs(60))),
            ..Default::default()
        }),
        ..Default::default()
    };
    let propagation = TimeSkippingStatePropagation {
        initial_skipped_duration: Some(to_proto_duration(Duration::from_secs(10))),
        fast_forward_target_time: Some(to_proto_timestamp(NOW)),
        initial_skip_count: 1,
        ..Default::default()
    };
    state.start_skipping(&config, Some(&propagation)).unwrap();
    let next = state.next_event_id();
    for id in [5, 10] {
        let event = HistoryEvent {
            event_id: id,
            event_time: Some(to_proto_timestamp(crate::time::add(
                NOW,
                -Duration::from_secs(3),
            ))),
            attributes: Some(
                Attributes::WorkflowExecutionTimeSkippingTransitionedEventAttributes(Transition {
                    target_time: Some(to_proto_timestamp(NOW)),
                    disabled_after_fast_forward: id == 10,
                    ..Default::default()
                }),
            ),
            ..Default::default()
        };
        state.replay_time_transition(&event).unwrap();
        assert!(state.replay_time_transition(&event).is_err());
    }
    assert_eq!(state.next_event_id(), next);
    assert_eq!(state.skipped(), Duration::from_secs(16));
    let ts = state.execution_info.time_skipping_info.as_ref().unwrap();
    assert_eq!(ts.session_skip_count, 3);
    assert!(ts.fast_forward_info.as_ref().unwrap().has_reached);
    assert!(!ts.config.as_ref().unwrap().enabled);
}

#[test]
fn time_skipping_child_deadline_is_local_and_count_is_fresh() {
    use temporal_proto::temporal::api::common::v1::{FastForwardConfig, TimeSkippingConfig};
    let (mut state, _) = run_after_first_task();
    state.settings.time_skipping_enabled = true;
    state.settings.max_skip = Duration::from_secs(100);
    let mut config = TimeSkippingConfig {
        enabled: true,
        max_session_skip_count: 3,
        fast_forward_config: Some(FastForwardConfig {
            id: "child".to_owned(),
            duration: Some(to_proto_duration(Duration::from_secs(70))),
            ..Default::default()
        }),
        ..Default::default()
    };
    let ns = "namespace-id";
    state.start_skipping(&config, None).unwrap();
    assert!(state.child_clock(ns).is_err());
    let ff = config.fast_forward_config.as_mut().unwrap();
    ff.enable_fast_forward_propagation = true;
    state.start_skipping(&config, None).unwrap();
    assert!(state.child_clock("another-namespace").is_err());
    let (child, propagation) = state.child_clock(ns).unwrap();
    assert_eq!(child, Some(config));
    let propagation = propagation.unwrap();
    assert!(propagation.initial_skipped_duration.is_none());
    assert_eq!(propagation.initial_skip_count, 0);
    assert_eq!(
        propagation.fast_forward_target_time,
        Some(to_proto_timestamp(NOW + chrono::Duration::seconds(70)))
    );
    state.advance_time().unwrap();
    let (child, propagation) = state.child_clock(ns).unwrap();
    assert!(child.unwrap().fast_forward_config.is_none());
    let propagation = propagation.unwrap();
    assert!(propagation.fast_forward_target_time.is_none());
    assert_eq!(propagation.initial_skip_count, 0);
    assert_eq!(
        propagation.initial_skipped_duration,
        Some(to_proto_duration(Duration::from_secs(70)))
    );
}

#[test]
fn time_skipping_child_retry_stops_at_inherited_deadline() {
    use temporal_proto::temporal::api::common::v1::{
        FastForwardConfig, TimeSkippingConfig, TimeSkippingStatePropagation,
    };
    use temporal_proto::temporal::server::api::enums::v1::WorkflowBackoffType;
    let (mut state, _, _) = started_run(Settings::default());
    state.settings.time_skipping_enabled = true;
    state.settings.max_skip = Duration::from_secs(100);
    let at = |seconds| to_proto_timestamp(NOW + chrono::Duration::seconds(seconds));
    state.execution_info.parent_workflow_id = "parent".to_owned();
    state.execution_info.attempt = 2;
    state.execution_info.start_time = Some(at(10));
    state.execution_info.execution_time = Some(at(50));
    let config = TimeSkippingConfig {
        enabled: true,
        max_session_skip_count: 5,
        fast_forward_config: Some(FastForwardConfig {
            id: "retry".to_owned(),
            duration: Some(to_proto_duration(Duration::from_secs(60))),
            ..Default::default()
        }),
        ..Default::default()
    };
    let propagation = TimeSkippingStatePropagation {
        initial_skipped_duration: Some(to_proto_duration(Duration::from_secs(10))),
        initial_skip_count: 1,
        fast_forward_target_time: Some(at(30)),
        ..Default::default()
    };
    state.start_skipping(&config, Some(&propagation)).unwrap();
    let next = state.next_event_id();
    state.advance_time().unwrap();
    state.advance_time().unwrap();
    let mut transition = state.history.buffered_events().next().unwrap().clone();
    transition.event_id = next;
    state.flush_buffered_events();
    assert_eq!(state.next_event_id(), next + 1);
    assert_eq!(state.skipped(), Duration::from_secs(30));
    let ts = state.execution_info.time_skipping_info.as_ref().unwrap();
    assert_eq!(ts.session_skip_count, 2);
    assert!(ts.fast_forward_info.as_ref().unwrap().has_reached);
    let mut tasks = state.insert_tasks().values().flatten().filter(|task| {
        matches!(
            task.kind,
            TaskKind::WorkflowBackoff {
                backoff_type: WorkflowBackoffType::Retry,
                ..
            }
        )
    });
    let due = tasks.next().unwrap().visibility_time;
    assert_eq!(to_proto_timestamp(due), at(20));
    assert!(tasks.next().is_none());

    // A rebuild before physical expiry sees a disabled start config and
    // the previous attempt's count, then the recorded event at ID 2.
    let (mut replay, _, _) = started_run(state.settings.clone());
    replay.administrative_rebuild = true;
    replay.execution_info.parent_workflow_id = "parent".to_owned();
    replay.execution_info.attempt = 2;
    replay
        .start_skipping(ts.config.as_ref().unwrap(), Some(&propagation))
        .unwrap();
    replay.replay_time_transition(&transition).unwrap();
    assert!(replay.replay_time_transition(&transition).is_err());
    assert_eq!(replay.skipped(), state.skipped());
    let restored = replay.execution_info.time_skipping_info.as_ref().unwrap();
    assert_eq!(restored.session_skip_count, ts.session_skip_count);
    assert_eq!(restored.fast_forward_info, ts.fast_forward_info);
}

#[test]
fn time_skipping_bounds_and_physical_deadline() {
    use temporal_proto::temporal::api::command::v1::StartTimerCommandAttributes;
    use temporal_proto::temporal::api::common::v1::{FastForwardConfig, TimeSkippingConfig};
    let (mut state, shard) = run_after_first_task();
    let config = TimeSkippingConfig {
        enabled: true,
        max_session_skip_count: 3,
        fast_forward_config: Some(FastForwardConfig {
            id: "ff".to_owned(),
            duration: Some(to_proto_duration(Duration::from_secs(70))),
            ..Default::default()
        }),
        ..Default::default()
    };
    assert!(state.start_skipping(&config, None).is_err());
    state.settings.time_skipping_enabled = true;
    state.settings.max_skip = Duration::from_secs(60);
    assert!(state.start_skipping(&config, None).is_err());
    state.settings.max_skip = Duration::from_secs(100);
    state.start_skipping(&config, None).unwrap();
    state
        .add_timer_started(
            4,
            StartTimerCommandAttributes {
                timer_id: "timer".to_owned(),
                start_to_fire_timeout: Some(to_proto_duration(Duration::from_secs(40))),
            },
        )
        .unwrap();
    state.advance_time().unwrap();
    assert_eq!(state.now(), NOW + chrono::Duration::seconds(40));
    assert_eq!(shard.now(), NOW);
    assert!(state.create_next_user_timer().unwrap());
    assert!(
        state
            .insert_tasks()
            .values()
            .flatten()
            .any(|task| matches!(task.kind, TaskKind::UserTimer { .. })
                && task.visibility_time == NOW)
    );
    assert!(!state.expire_forward(None));
    assert!(state.fire_due_user_timers(NOW).unwrap());
    state.advance_time().unwrap();
    assert_eq!(state.now(), NOW + chrono::Duration::seconds(70));
    let ts = state.execution_info.time_skipping_info.as_ref().unwrap();
    assert_eq!(ts.session_skip_count, 2);
    assert!(!ts.config.as_ref().unwrap().enabled);
    assert!(ts.fast_forward_info.as_ref().unwrap().has_reached);
}
