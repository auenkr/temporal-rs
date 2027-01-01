//! Start and end of transactions.

use temporal_proto::temporal::api::common::v1::Principal;
use temporal_proto::temporal::api::history::v1::WorkflowExecutionSignaledEventAttributes;
use temporal_proto::temporal::api::history::v1::history_event::Attributes;
use temporal_proto::temporal::api::namespace::v1::{BadBinaries, BadBinaryInfo};
use temporal_proto::temporal::api::workflow::v1::{ResetPointInfo, ResetPoints};
use temporal_proto::temporal::server::api::enums::v1::{LimiterType, TaskPriority};
use temporal_proto::temporal::server::api::persistence::v1::{
    NamespaceReplicationConfig, StorageUsage,
};
use temporal_proto::temporal::server::api::taskqueue::v1::LimiterRef;

use super::close::{complete_workflow, with_namespace};
use super::pending::{SCHEDULED, last_task, run_with_activity, start_activity};
use super::*;
use TransactionPolicy::{Active, Passive};

fn transition(version: i64, count: i64) -> VersionedTransition {
    VersionedTransition {
        namespace_failover_version: version,
        transition_count: count,
    }
}

fn local() -> Namespace {
    Namespace::new(namespace_detail(), false, 0)
}

fn replicated(version: i64) -> Namespace {
    let detail = NamespaceDetail {
        failover_version: version,
        replication_config: Some(NamespaceReplicationConfig {
            clusters: vec!["active".to_owned(), "standby".to_owned()],
            ..Default::default()
        }),
        ..namespace_detail()
    };
    Namespace::new(detail, true, 0)
}

/// A run with a scheduled workflow task whose first transaction is not closed.
fn new_run(namespace: Namespace, settings: Settings) -> (MutableState, Arc<TestShard>) {
    let (mut state, event, shard) = started_run_in(namespace, settings);
    let scheduled = state.add_first_workflow_task_scheduled(None, &event, false);
    assert_eq!(scheduled, Ok(2));
    (state, shard)
}

fn written_run(namespace: Namespace) -> (MutableState, Arc<TestShard>) {
    let (mut state, shard) = new_run(namespace, Settings::default());
    state.close_transaction_as_snapshot(Active, None).unwrap();
    (state, shard)
}

fn begin(state: &mut MutableState, namespace: Namespace) -> bool {
    begin_with(state, namespace, Settings::default())
}

fn begin_with(state: &mut MutableState, namespace: Namespace, settings: Settings) -> bool {
    let started = state.start_transaction(Arc::new(namespace), settings);
    started.unwrap()
}

fn commit(state: &mut MutableState) -> (WorkflowMutation, Vec<WorkflowEvents>) {
    state.close_transaction_as_mutation(Active, None).unwrap()
}

fn signal(state: &mut MutableState) {
    let attributes = WorkflowExecutionSignaledEventAttributes {
        signal_name: "signal".to_owned(),
        ..Default::default()
    };
    let event = state.add_workflow_execution_signaled(attributes, Vec::new());
    event.unwrap();
}

fn event_ids(batch: &WorkflowEvents) -> Vec<i64> {
    batch.events.iter().map(|event| event.event_id).collect()
}

fn history_items(info: &WorkflowExecutionInfo) -> Vec<(i64, i64)> {
    let histories = info.version_histories.as_ref().unwrap();
    let items = histories.histories[0].items.iter();
    items.map(|item| (item.event_id, item.version)).collect()
}

#[test]
fn first_transaction() {
    let (mut state, _) = new_run(local(), Settings::default());
    // Covers the task for the start.
    state.generate_upsert_visibility_task();
    let (snapshot, events) = state.close_transaction_as_snapshot(Active, None).unwrap();

    assert_eq!(events.len(), 1);
    assert_eq!(event_ids(&events[0]), [1, 2]);
    assert_eq!(events[0].prev_transaction_id, 0);
    let info = &snapshot.execution_info;
    assert_eq!(info.last_first_event_id, 1);
    assert_eq!(info.last_first_event_txn_id, events[0].transaction_id);
    assert_eq!(info.last_running_clock, events[0].events[1].task_id);
    assert_eq!(info.state_transition_count, 1);
    assert_eq!(info.last_update_time, Some(to_proto_timestamp(NOW)));
    assert_eq!(history_items(info), [(2, 0)]);

    let first = transition(0, 1);
    assert_eq!(info.transition_history, [first]);
    assert_eq!(
        info.workflow_task_last_update_versioned_transition,
        Some(first)
    );
    assert_eq!(
        snapshot.execution_state.last_update_versioned_transition,
        Some(first)
    );
    // Empty, but from now on tombstones are complete.
    let tombstones = &info.sub_state_machine_tombstone_batches;
    assert_eq!(tombstones.len(), 1);
    assert!(tombstones[0].state_machine_tombstones.is_empty());

    assert_eq!(snapshot.next_event_id, 3);
    assert_eq!((snapshot.condition, snapshot.db_record_version), (1, 2));
    assert_eq!(snapshot.checksum, None);
    let visibility = &snapshot.tasks[&Category::VISIBILITY];
    assert_eq!(visibility.len(), 1);
    assert_eq!(visibility[0].kind, TaskKind::UpsertVisibility);
    assert!(!snapshot.tasks.contains_key(&Category::REPLICATION));

    assert!(!state.is_dirty() && !state.is_state_dirty());
    assert_eq!(state.update_condition(), (3, 2));
}

#[test]
fn heartbeat_only_for_first_buffered_input_across_reload() {
    let (mut state, shard) = written_run(local());
    assert!(!begin(&mut state, local()));
    start(&mut state);
    signal(&mut state);
    signal(&mut state);
    let (first, _) = commit(&mut state);
    assert_eq!(first.new_buffered_events.len(), 2);
    assert!(state.first_heartbeat_input_is_new(first.new_buffered_events.len()));
    let mut loaded = MutableState::from_record(
        shard,
        Settings::default(),
        Arc::new(local()),
        state.to_record(),
        first.db_record_version,
    )
    .unwrap();
    assert!(!begin(&mut loaded, local()));
    signal(&mut loaded);
    let (second, _) = commit(&mut loaded);
    assert_eq!(second.new_buffered_events.len(), 1);
    assert!(!loaded.first_heartbeat_input_is_new(second.new_buffered_events.len()));
    assert!(!begin(&mut loaded, local()));
    complete(&mut loaded, "");
    commit(&mut loaded);
    assert_eq!(loaded.first_heartbeat_input(), None);
}

#[test]
fn buffered_events_between_transactions() {
    let (mut state, shard) = written_run(local());
    let first_batch = state.execution_info().last_first_event_txn_id;
    assert!(!begin(&mut state, local()));
    start(&mut state);
    signal(&mut state);
    let (mutation, events) = commit(&mut state);
    assert_eq!(event_ids(&events[0]), [3]);
    assert_eq!(events[0].prev_transaction_id, first_batch);
    assert_eq!(mutation.new_buffered_events.len(), 1);
    assert!(!mutation.clear_buffered_events);
    assert_eq!((mutation.condition, mutation.db_record_version), (3, 3));
    let history = &mutation.execution_info.transition_history;
    assert_eq!(*history, [transition(0, 2)]);

    // A state that is loaded now continues in the same way as the one in memory.
    let record = state.to_record();
    assert_eq!(record.buffered_events.len(), 1);
    let mut loaded = MutableState::from_record(
        shard,
        Settings::default(),
        Arc::new(local()),
        record,
        mutation.db_record_version,
    )
    .unwrap();
    for state in [&mut state, &mut loaded] {
        assert!(!begin(state, local()));
        complete(state, "");
        let (mutation, events) = commit(state);
        assert_eq!(events.len(), 1);
        assert_eq!(event_ids(&events[0]), [4, 5]);
        assert!(mutation.clear_buffered_events);
        assert!(mutation.new_buffered_events.is_empty());
        assert_eq!(history_items(&mutation.execution_info), [(5, 0)]);
        assert!(state.to_record().buffered_events.is_empty());
    }
}

#[test]
fn dirty_start() {
    let (mut state, _) = new_run(local(), Settings::default());
    assert_eq!(
        state.start_transaction(Arc::new(local()), Settings::default()),
        Err(Error::unavailable(
            "MutableState encountered dirty transaction"
        ))
    );
}

#[test]
fn only_the_active_cluster_adds_events() {
    let (mut state, _) = written_run(replicated(1));
    begin(&mut state, replicated(2));
    signal(&mut state);
    let error = ServiceError::namespace_not_active("namespace-id", "active", "standby");
    assert_eq!(
        state
            .close_transaction_as_mutation(Active, None)
            .unwrap_err(),
        error.into()
    );
}

#[test]
fn failover_ends_the_workflow_task() {
    let (mut state, _) = written_run(replicated(1));
    begin(&mut state, replicated(1));
    start(&mut state);
    signal(&mut state);
    commit(&mut state);

    // This cluster stays active, so the events get the version of the workflow task.
    assert!(begin(&mut state, replicated(11)));
    assert!(!state.has_started_workflow_task());
    assert!(state.has_pending_workflow_task());
    let (mutation, events) = commit(&mut state);
    let events: Vec<_> = events.iter().flat_map(|batch| &batch.events).collect();
    assert!(events.iter().all(|event| event.version == 1));
    let Some(Attributes::WorkflowTaskFailedEventAttributes(failed)) = &events[0].attributes else {
        panic!("{events:?}");
    };
    assert_eq!(
        failed.cause(),
        WorkflowTaskFailedCause::FailoverCloseCommand
    );
    assert_eq!(events[1].event_type(), EventType::WorkflowExecutionSignaled);
    assert!(mutation.clear_buffered_events);

    assert!(!begin(&mut state, replicated(11)));
    assert_eq!(state.current_version(), 11);
}

#[test]
fn too_many_buffered_events() {
    let settings = Settings {
        maximum_buffered_events_batch: 1,
        ..Settings::default()
    };
    let (mut state, _) = written_run(local());
    begin_with(&mut state, local(), settings.clone());
    start(&mut state);
    signal(&mut state);
    let (mutation, _) = commit(&mut state);
    assert_eq!(mutation.new_buffered_events.len(), 1);

    begin_with(&mut state, local(), settings);
    signal(&mut state);
    let (mutation, events) = commit(&mut state);
    let events: Vec<_> = events.iter().flat_map(|batch| &batch.events).collect();
    let Some(Attributes::WorkflowTaskFailedEventAttributes(failed)) = &events[0].attributes else {
        panic!("{events:?}");
    };
    assert_eq!(failed.cause(), WorkflowTaskFailedCause::ForceCloseCommand);
    let signals = events
        .iter()
        .filter(|event| event.event_type() == EventType::WorkflowExecutionSignaled);
    assert_eq!(signals.count(), 2);
    assert!(mutation.clear_buffered_events);
    assert!(mutation.new_buffered_events.is_empty());
    assert!(state.has_pending_workflow_task() && !state.has_started_workflow_task());
}

#[test]
fn principal_of_new_events() {
    let principal = Principal {
        name: "caller".to_owned(),
        ..Default::default()
    };
    for enabled in [false, true] {
        let expected = enabled.then(|| principal.clone());
        let settings = Settings {
            enable_principal_propagation: enabled,
            ..Settings::default()
        };
        let (mut state, _) = written_run(local());
        begin_with(&mut state, local(), settings);
        start(&mut state);
        signal(&mut state);
        let closed = state.close_transaction_as_mutation(Active, Some(&principal));
        let (mutation, events) = closed.unwrap();
        assert_eq!(events[0].events[0].principal, expected);
        assert_eq!(mutation.new_buffered_events[0].principal, expected);
        assert_eq!(state.to_record().buffered_events[0].principal, expected);
    }
}

#[test]
fn replication_tasks() {
    let (mut state, _) = new_run(replicated(1), Settings::default());
    let (snapshot, _) = state.close_transaction_as_snapshot(Active, None).unwrap();
    let tasks = &snapshot.tasks[&Category::REPLICATION];
    assert_eq!(tasks.len(), 1);
    let TaskKind::SyncVersionedTransition(sync) = &tasks[0].kind else {
        panic!("{tasks:?}");
    };
    assert_eq!(sync.versioned_transition, Some(transition(1, 1)));
    assert_eq!(sync.priority, TaskPriority::High);
    assert_eq!((sync.first_event_id, sync.next_event_id), (1, 3));
    assert_eq!(sync.first_event_version, 1);
    assert_eq!(sync.last_version_history_item, None);
    let history = sync.current_version_history.as_ref().unwrap();
    assert_eq!(history.items, [version_history::item(2, 1)]);
    assert!(sync.is_first_task);
    assert_eq!(sync.task_equivalents.len(), 1);

    // Without events.
    begin(&mut state, replicated(1));
    state.visibility_updated = true;
    let (mutation, events) = commit(&mut state);
    assert!(events.is_empty());
    let TaskKind::SyncVersionedTransition(sync) = &mutation.tasks[&Category::REPLICATION][0].kind
    else {
        panic!("{:?}", mutation.tasks);
    };
    assert_eq!((sync.first_event_id, sync.next_event_id), (0, 0));
    assert_eq!(
        sync.last_version_history_item,
        Some(version_history::item(2, 1))
    );
    assert!(!sync.is_first_task && sync.task_equivalents.is_empty());

    // Without state-based replication.
    let settings = Settings {
        enable_transition_history: false,
        ..Settings::default()
    };
    let (mut state, _) = new_run(replicated(1), settings);
    let (snapshot, _) = state.close_transaction_as_snapshot(Active, None).unwrap();
    let tasks = &snapshot.tasks[&Category::REPLICATION];
    assert_eq!(tasks.len(), 1);
    let TaskKind::HistoryReplication(task) = &tasks[0].kind else {
        panic!("{tasks:?}");
    };
    assert_eq!(
        (task.first_event_id, task.next_event_id, task.version),
        (1, 3, 1)
    );
}

#[test]
fn changed_activities_are_replicated() {
    let mut state = run_with_activity(None);
    state.namespace = Arc::new(replicated(1));
    with_namespace(&mut state);
    state.settings.enable_transition_history = false;
    state.transition_history_enabled = false;
    let change = state.pending.change_and_sync_activity(SCHEDULED, |_| ());
    change.unwrap();
    let (mutation, _) = commit(&mut state);
    let expected = TaskKind::SyncActivity {
        version: 0,
        scheduled_event_id: SCHEDULED,
        priority: TaskPriority::Unspecified,
        target_clusters: Vec::new(),
    };
    let tasks = &mutation.tasks[&Category::REPLICATION];
    assert_eq!(tasks.last().unwrap().kind, expected);
}

#[test]
fn transition_history_is_turned_off_and_on() {
    let (mut state, _) = written_run(local());
    let off = Settings {
        enable_transition_history: false,
        ..Settings::default()
    };
    begin_with(&mut state, local(), off);
    start(&mut state);
    let (mutation, _) = commit(&mut state);
    let info = &mutation.execution_info;
    assert!(info.transition_history.is_empty());
    assert_eq!(info.previous_transition_history, [transition(0, 1)]);
    assert_eq!(
        info.last_transition_history_break_point,
        Some(transition(0, 1))
    );
    assert_eq!(info.workflow_task_last_update_versioned_transition, None);
    assert!(info.sub_state_machine_tombstone_batches.is_empty());

    begin(&mut state, local());
    complete(&mut state, "");
    let (mutation, _) = commit(&mut state);
    let info = &mutation.execution_info;
    assert_eq!(info.transition_history, [transition(0, 2)]);
    assert!(info.previous_transition_history.is_empty());
}

#[test]
fn passive_change_without_a_transition() {
    let (mut state, _) = written_run(replicated(1));
    begin(&mut state, replicated(2));
    let clock = state.execution_info().last_running_clock;
    state.visibility_updated = true;
    let closed = state.close_transaction_as_mutation(Passive, None);
    let (mutation, events) = closed.unwrap();
    assert!(events.is_empty() && mutation.tasks.is_empty());
    let info = &mutation.execution_info;
    assert!(info.transition_history.is_empty());
    assert_eq!(info.previous_transition_history, [transition(1, 1)]);
    assert_eq!(info.last_running_clock, clock);
}

#[test]
fn old_tombstones_are_dropped() {
    let (mut state, _) = written_run(local());
    let counts = |state: &MutableState| -> Vec<usize> {
        let batches = &state.execution_info().sub_state_machine_tombstone_batches;
        let sizes = batches.iter().map(|b| b.state_machine_tombstones.len());
        sizes.collect()
    };
    for expected in [vec![0, 1], vec![1]] {
        let settings = Settings {
            tombstone_count_limit: 1,
            ..Settings::default()
        };
        begin_with(&mut state, local(), settings);
        state.pending.delete_signal(7);
        commit(&mut state);
        assert_eq!(counts(&state), expected);
    }
}

#[test]
fn storage_usage_and_checksum() {
    let (mut state, shard) = written_run(local());
    let size = state.approximate_persisted_size();
    state.add_history_size(100);
    shard.seconds.fetch_add(10, Ordering::SeqCst);
    let settings = Settings {
        checksum_generate_probability: 100,
        ..Settings::default()
    };
    begin_with(&mut state, local(), settings);
    start(&mut state);
    let (mutation, _) = commit(&mut state);
    let stats = mutation.execution_info.execution_stats.unwrap();
    let expected = StorageUsage {
        mutable_state_byte_seconds: size * 10,
        history_byte_seconds: 1000,
    };
    assert_eq!(stats.storage_usage, Some(expected));
    assert!(mutation.checksum.is_some());
    assert_eq!(state.to_record().checksum, mutation.checksum);
}

#[test]
fn reset_because_of_a_bad_binary() {
    let detail = NamespaceDetail {
        config: Some(NamespaceConfig {
            bad_binaries: Some(BadBinaries {
                binaries: [("bad".to_owned(), BadBinaryInfo::default())].into(),
            }),
            ..Default::default()
        }),
        ..namespace_detail()
    };
    let point = |checksum: &str, expire_time| ResetPointInfo {
        binary_checksum: checksum.to_owned(),
        resettable: true,
        expire_time,
        ..Default::default()
    };
    let past = to_proto_timestamp(NOW - chrono::Duration::seconds(1));
    let cases = [
        (point("bad", None), true),
        (point("good", None), false),
        (point("bad", Some(past)), false),
    ];
    for (point, is_reset) in cases {
        let (mut state, _) = written_run(local());
        begin(&mut state, Namespace::new(detail.clone(), false, 0));
        state.visibility_updated = true;
        let points = vec![point];
        state.execution_info.auto_reset_points = Some(ResetPoints { points });
        let (mutation, _) = commit(&mut state);
        let transfer = mutation.tasks.get(&Category::TRANSFER);
        let reset = TaskKind::ResetWorkflow { version: 0 };
        let found = transfer.is_some_and(|tasks| tasks.iter().any(|task| task.kind == reset));
        assert_eq!(found, is_reset);
    }

    // It is unknown which binaries are bad.
    let (mut state, _) = new_run(local(), Settings::default());
    let points = vec![point("bad", None)];
    state.execution_info.auto_reset_points = Some(ResetPoints { points });
    let key = NamespaceKey::Id("namespace-id".to_owned());
    assert_eq!(
        state
            .close_transaction_as_snapshot(Active, None)
            .unwrap_err(),
        Error::NamespaceNotLoaded(key)
    );
}

#[test]
fn slots_of_activities_are_released_at_the_end() {
    let slot = LimiterRef {
        limiter_type: LimiterType::Concurrency as i32,
        key: "key".to_owned(),
        slot_id: "slot".to_owned(),
    };
    let mut state = run_with_activity(None);
    let limiters = vec![slot.clone()];
    let change = state
        .pending
        .change_activity(SCHEDULED, |ai| ai.limiters = limiters);
    change.unwrap();
    with_namespace(&mut state);
    complete_workflow(&mut state).unwrap();
    assert!(!matches!(
        last_task(&state, Category::TRANSFER).kind,
        TaskKind::ReleaseLimiter { .. }
    ));
    let (mutation, _) = commit(&mut state);
    let expected = TaskKind::ReleaseLimiter {
        limiters: vec![slot],
    };
    let transfer = &mutation.tasks[&Category::TRANSFER];
    assert_eq!(transfer.last().unwrap().kind, expected);
}

/// A newer server may have written the record. Its fields must survive a change by this one.
#[test]
fn unknown_fields_survive_a_transaction() {
    /// Field 5000 with the value 1.
    const UNKNOWN: [u8; 4] = [0xc0, 0xb8, 0x02, 0x01];

    fn extend<T: prost::Message + Default + prost::Name>(stored: &mut Stored<T>) {
        let mut blob = stored.to_blob().unwrap();
        blob.data.extend(UNKNOWN);
        *stored = Stored::from_blob(&blob).unwrap();
        assert!(stored.has_unknown_fields());
    }

    fn is_kept<T: prost::Message + Default + prost::Name>(stored: &Stored<T>) -> bool {
        let blob = stored.to_blob().unwrap();
        blob.data.windows(4).any(|window| window == UNKNOWN)
    }

    let mut state = run_with_activity(None);
    with_namespace(&mut state);
    let (snapshot, _) = state.close_transaction_as_snapshot(Active, None).unwrap();
    let mut record = state.to_record();
    extend(&mut record.execution_info);
    extend(&mut record.execution_state);
    extend(record.activity_infos.get_mut(&SCHEDULED).unwrap());

    let mut loaded = MutableState::from_record(
        Arc::new(TestShard::default()),
        Settings::default(),
        Arc::new(local()),
        record,
        snapshot.db_record_version,
    )
    .unwrap();
    assert!(!begin(&mut loaded, local()));
    with_namespace(&mut loaded);
    start_activity(&mut loaded).unwrap();
    let (mutation, _) = commit(&mut loaded);
    assert!(is_kept(&mutation.execution_info));
    assert!(is_kept(&mutation.execution_state));
    let activity = &mutation.upsert_activity_infos[&SCHEDULED];
    assert_eq!(activity.request_id, "activity-request");
    assert!(is_kept(activity));
}

#[tokio::test]
async fn only_clean_successful_leases_reuse_the_record() {
    use crate::workflow::cache::Cache;
    use temporal_common::locks::Priority;

    let cache = Cache::new(1, 1, crate::time::Duration::from_secs(60));
    let (state, _) = written_run(local());
    let key = state.workflow_key();
    let expected = state.update_condition();
    let acquire = || cache.acquire(key.clone(), 1, Priority::High);
    let mut first = acquire().await.unwrap();
    first.install(state).unwrap();
    first.release().unwrap();

    let mut second = acquire().await.unwrap();
    assert_eq!(second.state().unwrap().update_condition(), expected);
    drop(second);
    let mut third = acquire().await.unwrap();
    assert!(third.state().is_none());
    let (dirty, _) = new_run(local(), Settings::default());
    third.install(dirty).unwrap();
    assert!(third.release().is_err());
    assert!(acquire().await.unwrap().state().is_none());
}

mod handoff;

#[test]
fn sql_record_version_boundary() {
    for (version, expected) in [(0, 0), (i64::MAX - 1, i64::MAX), (i64::MAX, i64::MIN)] {
        let (mut state, _) = written_run(local());
        state.set_update_condition(3, version);
        assert!(!begin(&mut state, local()));
        start(&mut state);
        let (mutation, _) = commit(&mut state);
        assert_eq!(mutation.db_record_version, expected);
    }
}
