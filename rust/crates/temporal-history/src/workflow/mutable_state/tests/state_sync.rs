//! State and activities of another cluster.

use temporal_proto::temporal::api::failure::v1::Failure;
use temporal_proto::temporal::server::api::historyservice::v1::ActivitySyncInfo;
use temporal_proto::temporal::server::api::persistence::v1::state_machine_tombstone::StateMachineKey;
use temporal_proto::temporal::server::api::persistence::v1::{
    ActivityInfo, ChasmNode, ChildExecutionInfo, ResetChildInfo, SignalInfo, StateMachineTombstone,
    StateMachineTombstoneBatch, UpdateInfo, WorkflowMutableState as StateSnapshot,
    WorkflowMutableStateMutation as StateMutation,
};

use super::pending::SCHEDULED;
use super::rebuild::{busy_run, kinds, loader, write};
use super::*;
use crate::workflow::activity::timer_task_status as timer_status;

fn transition(version: i64, count: i64) -> Option<VersionedTransition> {
    Some(VersionedTransition {
        namespace_failover_version: version,
        transition_count: count,
    })
}

/// The run as another cluster loads it.
fn copy_of(state: &MutableState) -> MutableState {
    let shard: Arc<dyn Shard> = Arc::new(TestShard::default());
    let namespace = Arc::new(Namespace::new(namespace_detail(), false, 0));
    let copy =
        MutableState::from_record(shard, Settings::default(), namespace, state.to_record(), 1);
    copy.unwrap()
}

fn written_run() -> MutableState {
    let mut state = busy_run();
    write(&mut state);
    state
}

fn snapshot_of(state: &MutableState) -> StateSnapshot {
    fn messages<K: Ord, V>(items: BTreeMap<K, Stored<V>>) -> BTreeMap<K, V> {
        let items = items.into_iter();
        items.map(|(k, v)| (k, v.into_message())).collect()
    }
    let record = state.to_record();
    StateSnapshot {
        activity_infos: messages(record.activity_infos),
        timer_infos: messages(record.timer_infos),
        child_execution_infos: messages(record.child_execution_infos),
        request_cancel_infos: messages(record.request_cancel_infos),
        signal_infos: messages(record.signal_infos),
        signal_requested_ids: record.signal_requested_ids.into_iter().collect(),
        execution_info: Some(record.execution_info.into_message()),
        execution_state: Some(record.execution_state.into_message()),
        next_event_id: record.next_event_id,
        ..Default::default()
    }
}

/// What the other cluster sends: here simply everything, although unchanged items are left out in
/// reality.
fn mutation_of(state: &MutableState) -> StateMutation {
    let snapshot = snapshot_of(state);
    let mut info = snapshot.execution_info.unwrap();
    StateMutation {
        updated_activity_infos: snapshot.activity_infos,
        updated_timer_infos: snapshot.timer_infos,
        updated_child_execution_infos: snapshot.child_execution_infos,
        updated_request_cancel_infos: snapshot.request_cancel_infos,
        updated_signal_infos: snapshot.signal_infos,
        updated_update_infos: std::mem::take(&mut info.update_infos),
        signal_requested_ids: snapshot.signal_requested_ids,
        sub_state_machine_tombstone_batches: info.sub_state_machine_tombstone_batches.clone(),
        execution_info: Some(info),
        execution_state: snapshot.execution_state,
        ..Default::default()
    }
}

fn full_size(state: &MutableState) -> i64 {
    size_of(&state.execution_info, &state.execution_state) + state.pending.size()
}

/// How much the counted size exceeds the real one.
fn drift(state: &MutableState) -> i64 {
    state.approximate_size() - full_size(state)
}

#[test]
fn mutation() {
    let mut source = written_run();
    let mut target = copy_of(&source);
    let task_status = target
        .pending()
        .activity(SCHEDULED)
        .unwrap()
        .timer_task_status;
    assert_ne!(task_status, timer_status::NONE);

    source.pending.delete_timer("timer");
    source.pending.add_signal_request("request");
    source
        .pending
        .change_activity(SCHEDULED, |ai| {
            ai.retry_last_failure = Some(Failure {
                message: "failed".to_owned(),
                ..Default::default()
            });
        })
        .unwrap();
    source.pending.add_signal(SignalInfo {
        initiated_event_id: 50,
        ..Default::default()
    });
    source.execution_info.signal_count = 7;
    source.execution_info.execution_stats = None;
    write(&mut source);

    let drift_before = drift(&target);
    target.apply_mutation(mutation_of(&source)).unwrap();
    assert_eq!(drift(&target), drift_before);
    let info = target.execution_info();
    let theirs = source.execution_info();
    assert_eq!(info.transition_history, theirs.transition_history);
    assert_eq!(
        info.sub_state_machine_tombstone_batches,
        theirs.sub_state_machine_tombstone_batches
    );
    assert_eq!(info.signal_count, 7);
    // Local to the cluster.
    assert!(info.execution_stats.is_some());
    assert_eq!(target.execution_state(), source.execution_state());

    let pending = target.pending();
    assert!(pending.timers().items().is_empty());
    assert!(pending.timers().deleted().contains("timer"));
    assert!(pending.signal_requests().ids.contains("request"));
    assert_eq!(pending.signals().items().len(), 1);
    // The unchanged request is not written again.
    assert_eq!(pending.request_cancels().items().len(), 1);
    assert_eq!(pending.request_cancels().updated().count(), 0);
    let ai = pending.activity(SCHEDULED).unwrap();
    assert!(ai.retry_last_failure.is_some());
    assert_eq!(ai.timer_task_status, task_status);
    assert_eq!(
        pending.activity_failure_size(),
        source.pending().activity_failure_size()
    );
}

#[test]
fn snapshot() {
    let mut source = written_run();
    let mut target = copy_of(&source);
    let clock = Some(VectorClock {
        clock: 9,
        ..Default::default()
    });
    target.pending.add_child(ChildExecutionInfo {
        initiated_event_id: 60,
        clock,
        ..Default::default()
    });
    target.pending.add_signal(SignalInfo {
        initiated_event_id: 61,
        ..Default::default()
    });
    let update = |count| UpdateInfo {
        last_update_versioned_transition: transition(0, count),
        ..Default::default()
    };
    let updates = &mut target.execution_info.update_infos;
    updates.insert("old".to_owned(), update(1));

    source.pending.add_child(ChildExecutionInfo {
        initiated_event_id: 60,
        started_run_id: "child-run".to_owned(),
        ..Default::default()
    });
    source
        .pending
        .change_activity(SCHEDULED, |ai| ai.version = 1)
        .unwrap();
    write(&mut source);
    let updates = &mut source.execution_info.update_infos;
    updates.insert("new".to_owned(), update(2));

    let drift_before = drift(&target);
    target.apply_snapshot(snapshot_of(&source)).unwrap();
    // Go counts updates twice. Both of these have the same size.
    assert_eq!(drift(&target), drift_before);
    let updates = &target.execution_info().update_infos;
    assert_eq!(updates.keys().collect::<Vec<_>>(), ["new"]);

    let pending = target.pending();
    assert!(pending.signals().items().is_empty());
    let child = pending.child(60).unwrap();
    assert_eq!((child.clock, &*child.started_run_id), (clock, "child-run"));
    // Another cluster created the timer tasks.
    let ai = pending.activity(SCHEDULED).unwrap();
    assert_eq!(ai.timer_task_status, timer_status::NONE);
}

#[test]
fn update_is_counted_twice() {
    let source = written_run();
    let mut target = copy_of(&source);
    let mut mutation = mutation_of(&source);
    let update = UpdateInfo {
        last_update_versioned_transition: transition(0, 9),
        ..Default::default()
    };
    let size = (prost::Message::encoded_len(&update) + "update".len()) as i64;
    let updates = &mut mutation.updated_update_infos;
    updates.insert("update".to_owned(), update);
    let drift_before = drift(&target);
    target.apply_mutation(mutation).unwrap();
    assert_eq!(drift(&target), drift_before + size);
    assert!(target.execution_info().update_infos.contains_key("update"));
}

#[test]
fn workflow_task() {
    let source = written_run();
    let mut target = copy_of(&source);
    let scheduled = target.pending_workflow_task().unwrap();
    // Without a new transition of the task, it stays as it is.
    let mut mutation = mutation_of(&source);
    let info = mutation.execution_info.as_mut().unwrap();
    info.workflow_task_attempt = 5;
    target.apply_mutation(mutation.clone()).unwrap();
    assert_eq!(target.pending_workflow_task().unwrap(), scheduled);
    assert!(!target.workflow_task_updated);

    let info = mutation.execution_info.as_mut().unwrap();
    info.workflow_task_last_update_versioned_transition = transition(0, 9);
    target.apply_mutation(mutation.clone()).unwrap();
    assert_eq!(target.pending_workflow_task().unwrap().attempt, 5);
    assert!(target.workflow_task_updated);

    // The other cluster keeps speculative tasks in memory.
    let info = mutation.execution_info.as_mut().unwrap();
    info.set_workflow_task_type(WorkflowTaskType::Speculative);
    target.workflow_task_updated = false;
    target.apply_mutation(mutation).unwrap();
    assert!(!target.has_pending_workflow_task());
    assert!(!target.workflow_task_updated);
}

#[test]
fn tombstones() {
    let source = written_run();
    let known = source
        .current_versioned_transition()
        .unwrap()
        .transition_count;
    let batch = |new, key| StateMachineTombstoneBatch {
        versioned_transition: transition(0, known + new),
        state_machine_tombstones: vec![StateMachineTombstone {
            state_machine_key: key,
        }],
    };
    let timer = || Some(StateMachineKey::TimerId("timer".to_owned()));
    let apply = |batches: Vec<_>| -> Result<(usize, bool)> {
        let mut target = copy_of(&source);
        let before = target
            .execution_info()
            .sub_state_machine_tombstone_batches
            .len();
        let mut mutation = mutation_of(&source);
        mutation.updated_timer_infos.clear();
        mutation.sub_state_machine_tombstone_batches = batches;
        target.apply_mutation(mutation)?;
        let batches = &target.execution_info().sub_state_machine_tombstone_batches;
        let has_timer = target.pending().timer("timer").is_some();
        Ok((batches.len() - before, has_timer))
    };
    assert_eq!(apply(vec![batch(0, timer())]), Ok((0, true)));
    assert_eq!(apply(vec![batch(1, timer())]), Ok((1, false)));
    let unknown = Some(StateMachineKey::SignalExternalInitiatedEventId(99));
    let node = Some(StateMachineKey::ChasmNodePath("node".to_owned()));
    assert_eq!(
        apply(vec![batch(1, unknown), batch(2, node)]),
        Ok((2, true))
    );
    let update = Some(StateMachineKey::UpdateId("update".to_owned()));
    for key in [update, None] {
        assert_eq!(
            apply(vec![batch(1, key)]),
            Err(Error::internal("unknown tombstone type"))
        );
    }
}

#[test]
fn unported_state_is_refused() {
    let source = written_run();
    let mut target = copy_of(&source);
    let nodes = BTreeMap::from([(String::new(), ChasmNode::default())]);
    let snapshot = StateSnapshot {
        chasm_nodes: nodes.clone(),
        ..snapshot_of(&source)
    };
    let refused = Err(Error::NotPorted("a run with CHASM nodes"));
    assert_eq!(target.apply_snapshot(snapshot), refused);
    let mutation = StateMutation {
        updated_chasm_nodes: nodes,
        ..mutation_of(&source)
    };
    assert_eq!(target.apply_mutation(mutation), refused);
    assert!(target.apply_snapshot(StateSnapshot::default()).is_err());
}

fn sync_info(ai: &ActivityInfo) -> ActivitySyncInfo {
    ActivitySyncInfo {
        version: ai.version,
        scheduled_event_id: ai.scheduled_event_id,
        scheduled_time: ai.scheduled_time,
        started_event_id: ai.started_event_id,
        started_time: ai.started_time,
        attempt: ai.attempt,
        stamp: ai.stamp,
        first_scheduled_time: ai.first_scheduled_time,
        ..Default::default()
    }
}

#[test]
fn activity() {
    let mut state = written_run();
    let ai = state.pending().activity(SCHEDULED).unwrap().clone();
    let same = sync_info(&ai);
    assert!(!state.resets_activity_timers(&ai, &same));
    for incoming in [
        ActivitySyncInfo {
            version: ai.version + 1,
            ..same.clone()
        },
        ActivitySyncInfo {
            attempt: ai.attempt + 1,
            ..same.clone()
        },
        ActivitySyncInfo {
            stamp: ai.stamp + 1,
            ..same.clone()
        },
    ] {
        assert!(state.resets_activity_timers(&ai, &incoming));
    }

    let drift_before = drift(&state);
    let incoming = ActivitySyncInfo {
        // Waits for a retry. The time of the last start is not taken over.
        started_event_id: crate::constants::EMPTY_EVENT_ID,
        attempt: 3,
        paused: true,
        last_worker_identity: "worker".to_owned(),
        ..same.clone()
    };
    state.sync_activity(incoming, true).unwrap();
    let synced = state.pending().activity(SCHEDULED).unwrap();
    assert_eq!((synced.attempt, synced.started_time), (3, None));
    assert_eq!(synced.timer_task_status, timer_status::NONE);
    assert_eq!(synced.retry_last_worker_identity, "worker");
    // Kept, because the other cluster sent no retry policy.
    assert_eq!(synced.retry_maximum_attempts, ai.retry_maximum_attempts);
    let search_attributes = &state.execution_info().search_attributes;
    assert!(search_attributes.contains_key(attributes::TEMPORAL_PAUSE_INFO));
    // The search attribute is not counted.
    assert!(drift(&state) < drift_before);

    let unknown = ActivitySyncInfo {
        scheduled_event_id: 99,
        ..same
    };
    let missing = Err(Error::internal("unable to get activity info"));
    assert_eq!(state.sync_activity(unknown, false), missing);
}

#[test]
fn transition_history_begins() {
    let mut state = written_run();
    state.execution_info.transition_history.clear();
    state.init_transition_history();
    let first = transition(0, 1);
    let info = state.execution_info();
    assert_eq!(info.transition_history.first(), first.as_ref());
    assert_eq!(info.visibility_last_update_versioned_transition, first);
    assert_eq!(info.workflow_task_last_update_versioned_transition, first);
    let updated = state.execution_state().last_update_versioned_transition;
    assert_eq!(updated, first);
}

#[tokio::test]
async fn reset() {
    let mut state = busy_run();
    let (_, events) = write(&mut state);
    assert!(!state.is_reset_run());
    assert!(!state.is_state_dirty());
    state.set_reset_run_id("reset");
    assert!(state.is_state_dirty());
    write(&mut state);
    assert!(!state.is_state_dirty());
    let children = [("child".to_owned(), ResetChildInfo::default())];
    state.set_children_initialized_post_reset_point(children);
    assert!(state.is_state_dirty());

    let seconds = |seconds| Some(to_proto_duration(Duration::from_secs(seconds)));
    let after = |seconds| {
        Some(to_proto_timestamp(
            NOW + chrono::TimeDelta::seconds(seconds),
        ))
    };
    let events = loader(events, Vec::new());
    state.execution_info.workflow_run_timeout = seconds(100);
    state.restart_timeouts(&events).await.unwrap();
    assert_eq!(
        state.execution_info().workflow_run_expiration_time,
        after(100)
    );
    assert_eq!(
        state.execution_info().workflow_execution_expiration_time,
        None
    );
    let timers = kinds(state.insert_tasks(), Category::TIMER);
    assert!(timers.contains(&TaskKind::WorkflowRunTimeout { version: 0 }));

    state.execution_info.workflow_execution_timeout = seconds(60);
    state.restart_timeouts(&events).await.unwrap();
    let info = state.execution_info();
    assert_eq!(info.workflow_run_expiration_time, after(60));
    assert_eq!(info.workflow_execution_expiration_time, after(60));
}
