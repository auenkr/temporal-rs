//! Preserve a former owner's closed task branch after failover failed that task.
use super::*;
use temporal_persistence::manager::execution::WorkflowEvents;
use temporal_proto::temporal::api::enums::v1::WorkflowTaskFailedCause;
use temporal_proto::temporal::api::history::v1::{
    MarkerRecordedEventAttributes, WorkflowExecutionUpdateCompletedEventAttributes,
    WorkflowTaskCompletedEventAttributes, WorkflowTaskFailedEventAttributes,
    WorkflowTaskScheduledEventAttributes, WorkflowTaskStartedEventAttributes,
};
use temporal_proto::temporal::server::api::persistence::v1::update_info::Value;

// A separately delivered start carries no update result. Require a single
// acceptance immediately before the shared schedule and no intervening epoch.
pub(super) fn split_start(
    state: &MutableState,
    remote: &VersionHistory,
    batches: &[Vec<Stored<HistoryEvent>>],
) -> bool {
    let info = state.execution_info();
    let [batch] = batches else {
        return false;
    };
    let [start] = batch.as_slice() else {
        return false;
    };
    let Some(histories) = &info.version_histories else {
        return false;
    };
    let scheduled = start.event_id - 1;
    scheduled > 1
        && start.event_id < i64::MAX - 3
        && start.task_id > 0
        && start.event_type() == EventType::WorkflowTaskStarted
        && WorkflowTaskStartedEventAttributes::get(start)
            .is_some_and(|a| a.scheduled_event_id == scheduled && !a.request_id.is_empty())
        && state.is_running()
        && !state.is_paused()
        && !state.has_started_workflow_task()
        && state.has_pending_workflow_task()
        && state.next_event_id() == start.event_id + 3
        && info.workflow_task_scheduled_event_id == start.event_id + 2
        && info.reset_run_id.is_empty()
        && info.base_execution_info.is_none()
        && info.new_execution_run_id.is_empty()
        && info.update_count == 1
        && info.update_infos.len() == 1
        && info
            .update_infos
            .values()
            .any(|u| matches!(&u.value, Some(Value::Acceptance(a)) if a.event_id == scheduled - 1))
        && remote.items.len() == 2
        && remote.items[0].event_id == scheduled
        && remote.items[0].version < start.version
        && remote.items[1].version == start.version
        && remote.items[1].event_id >= start.event_id
        && histories.histories.len() == 1
        && histories.histories[0].items
            == [version_history::item(
                start.event_id + 2,
                remote.items[0].version,
            )]
}

// Once the start was committed separately, the next transaction fails it
// at the returned owner's epoch. Only retain the losing result as a sibling.
pub(super) fn split_close(
    state: &MutableState,
    remote: &VersionHistory,
    batches: &[Vec<Stored<HistoryEvent>>],
) -> bool {
    let [batch] = batches else {
        return false;
    };
    !state.is_paused() && retained_update(state.execution_info(), remote, batch, None)
}

// An acknowledged sibling is immutable. After replacement progress, require
// the exact stored branch and prove every replayed event before ACK.
pub(super) fn replayed_update<'a>(
    state: &'a MutableState,
    local: &VersionHistory,
    remote: &VersionHistory,
    batches: &[Vec<Stored<HistoryEvent>>],
) -> Option<&'a VersionHistory> {
    let [batch] = batches else {
        return None;
    };
    let [prefix, start, winner] = local.items.as_slice() else {
        return None;
    };
    let info = state.execution_info();
    let histories = &info.version_histories.as_ref()?.histories;
    let closed = state.execution_state().state() == State::Completed;
    if histories.len() != 3
        || info.base_execution_info.is_some()
        || !info.reset_run_id.is_empty()
        || !info.new_execution_run_id.is_empty()
        || state.is_paused()
        || prefix.event_id.checked_add(1) != Some(start.event_id)
        || winner.version != state.namespace().failover_version()
        || winner.event_id.checked_add(1) != Some(state.next_event_id())
        || remote.items.first()? != prefix
        || remote.items.last()?.version != start.version
        || batch.first()?.event_id != start.event_id.checked_add(1)?
        || !retained_update(info, remote, batch, closed.then_some(winner.event_id))
    {
        return None;
    }
    if !closed
        && (!state.is_running()
            || !state.has_started_workflow_task()
            || info.workflow_task_scheduled_event_id != start.event_id.checked_add(2)?
            || info.workflow_task_started_event_id != start.event_id.checked_add(3)?
            || winner.event_id != info.workflow_task_started_event_id)
    {
        return None;
    }
    let mut siblings = histories
        .iter()
        .filter(|h| h.branch_token != local.branch_token && h.items == remote.items);
    let sibling = siblings.next()?;
    siblings.next().is_none().then_some(sibling)
}

pub(crate) fn retained_update(
    info: &temporal_proto::temporal::server::api::persistence::v1::WorkflowExecutionInfo,
    remote: &VersionHistory,
    batch: &[Stored<HistoryEvent>],
    closed_tip: Option<i64>,
) -> bool {
    let [done, update, close] = batch else {
        return false;
    };
    let Some(attrs) = WorkflowExecutionUpdateCompletedEventAttributes::get(update) else {
        return false;
    };
    let Some(meta) = &attrs.meta else {
        return false;
    };
    if done.event_id <= 3 {
        return false;
    }
    let scheduled = done.event_id - 2;
    let pointer = info.update_infos.get(&meta.update_id);
    let linked = match (pointer.and_then(|u| u.value.as_ref()), closed_tip) {
        (Some(Value::Acceptance(a)), None) => a.event_id == attrs.accepted_event_id,
        (Some(Value::Completion(c)), Some(tip)) => {
            done.event_id.checked_add(5) == Some(tip)
                && c.event_id == tip - 1
                && c.event_batch_id == tip - 2
        }
        _ => false,
    };
    info.update_count == 1
        && info.update_infos.len() == 1
        && !meta.update_id.is_empty()
        && attrs.accepted_event_id == scheduled - 1
        && attrs.outcome.as_ref().is_some_and(|o| o.value.is_some())
        && linked
        && remote.items.len() == 2
        && remote.items[0].event_id == scheduled
        && remote.items[0].version < done.version
        && remote.items[1] == version_history::item(close.event_id, done.version)
        && batch.iter().all(|e| e.task_id > 0)
        && done.event_type() == EventType::WorkflowTaskCompleted
        && WorkflowTaskCompletedEventAttributes::get(done).is_some_and(|a| {
            a.scheduled_event_id == scheduled && a.started_event_id == done.event_id - 1
        })
        && update.event_type() == EventType::WorkflowExecutionUpdateCompleted
        && close.event_type() == EventType::WorkflowExecutionCompleted
        && WorkflowExecutionCompletedEventAttributes::get(close).is_some_and(|a| {
            a.workflow_task_completed_event_id == done.event_id && a.new_execution_run_id.is_empty()
        })
}

// After failback, an atomic start + close from the intervening owner can
// supersede a lower-version task suffix, never a write by the returned owner.
pub(super) fn winning_update(
    state: &MutableState,
    remote: &VersionHistory,
    batches: &[Vec<Stored<HistoryEvent>>],
) -> bool {
    let [start, finish] = batches else {
        return false;
    };
    let ([started], [done, update, close]) = (start.as_slice(), finish.as_slice()) else {
        return false;
    };
    let info = state.execution_info();
    let Some(attrs) = WorkflowExecutionUpdateCompletedEventAttributes::get(update) else {
        return false;
    };
    let Some(meta) = &attrs.meta else {
        return false;
    };
    let scheduled = started.event_id - 1;
    let accepted = scheduled - 1;
    let pointer = info.update_infos.get(&meta.update_id);
    state.is_running()
        && !state.is_paused()
        && !state.has_started_workflow_task()
        && state.has_pending_workflow_task()
        && info.workflow_task_scheduled_event_id == done.event_id + 1
        && state.next_event_id() == done.event_id + 2
        && info.reset_run_id.is_empty()
        && info.base_execution_info.is_none()
        && info.new_execution_run_id.is_empty()
        && info.update_count == 1
        && info.update_infos.len() == 1
        && accepted > 0
        && attrs.accepted_event_id == accepted
        && attrs.outcome.as_ref().is_some_and(|o| o.value.is_some())
        && !meta.update_id.is_empty()
        && matches!(
            pointer.and_then(|u| u.value.as_ref()),
            Some(Value::Acceptance(a)) if a.event_id == accepted
        )
        && remote.items.len() == 2
        && remote.items[0].event_id == scheduled
        && remote.items[0].version < started.version
        && remote.items[1] == version_history::item(close.event_id, started.version)
        && batches.iter().flatten().all(|e| e.task_id > 0)
        && started.event_type() == EventType::WorkflowTaskStarted
        && WorkflowTaskStartedEventAttributes::get(started)
            .is_some_and(|a| a.scheduled_event_id == scheduled)
        && done.event_type() == EventType::WorkflowTaskCompleted
        && WorkflowTaskCompletedEventAttributes::get(done).is_some_and(|a| {
            a.scheduled_event_id == scheduled && a.started_event_id == started.event_id
        })
        && update.event_type() == EventType::WorkflowExecutionUpdateCompleted
        && close.event_type() == EventType::WorkflowExecutionCompleted
        && WorkflowExecutionCompletedEventAttributes::get(close).is_some_and(|a| {
            a.workflow_task_completed_event_id == done.event_id && a.new_execution_run_id.is_empty()
        })
}

// A marker is internal to its task. Never discard or reapply adjacent external inputs.
pub(super) fn superseded(events: &[HistoryEvent], batches: &[Vec<Stored<HistoryEvent>>]) -> bool {
    if batches.len() != 1 || !closing_task(events.iter()) {
        return false;
    }
    replaces_task(&events[0], &batches[0])
}

// The update request belongs to the common prefix. Only the worker response
// was on the displaced branch. Rebuild the acceptance before applying failure.
pub(super) fn displaced_update<'a>(
    state: &MutableState,
    events: &'a [HistoryEvent],
    batches: &[Vec<Stored<HistoryEvent>>],
) -> Option<(&'a str, i64)> {
    let [done, update, close] = events else {
        return None;
    };
    let [batch] = batches else {
        return None;
    };
    let info = state.execution_info();
    let task = WorkflowTaskCompletedEventAttributes::get(done)?;
    let result = WorkflowExecutionUpdateCompletedEventAttributes::get(update)?;
    let id = result.meta.as_ref()?.update_id.as_str();
    let Value::Completion(pointer) = info.update_infos.get(id)?.value.as_ref()? else {
        return None;
    };
    let accepted = result.accepted_event_id;
    (state.execution_state().state() == State::Completed
        && info.reset_run_id.is_empty()
        && info.new_execution_run_id.is_empty()
        && info.update_count == 1
        && info.update_infos.len() == 1
        && !id.is_empty()
        && accepted > 0
        && accepted == done.event_id - 3
        && task.scheduled_event_id == done.event_id - 2
        && task.started_event_id == done.event_id - 1
        && pointer.event_id == update.event_id
        && pointer.event_batch_id == done.event_id
        && result.outcome.as_ref()?.value.is_some()
        && done.event_type() == EventType::WorkflowTaskCompleted
        && update.event_type() == EventType::WorkflowExecutionUpdateCompleted
        && close.event_type() == EventType::WorkflowExecutionCompleted
        && events
            .iter()
            .all(|e| e.version == done.version && e.task_id > 0)
        && WorkflowExecutionCompletedEventAttributes::get(close).is_some_and(|a| {
            a.workflow_task_completed_event_id == done.event_id && a.new_execution_run_id.is_empty()
        })
        && replaces_task(done, batch)
        && batch[0].event_id == done.event_id
        && batch[0].version == state.namespace().failover_version())
    .then_some((id, accepted))
}

fn replaces_task(event: &HistoryEvent, batch: &[Stored<HistoryEvent>]) -> bool {
    let [failed, scheduled] = batch else {
        return false;
    };
    let Some(done) = WorkflowTaskCompletedEventAttributes::get(event) else {
        return false;
    };
    failed.event_type() == EventType::WorkflowTaskFailed
        && scheduled.event_type() == EventType::WorkflowTaskScheduled
        && WorkflowTaskScheduledEventAttributes::get(scheduled).is_some()
        && WorkflowTaskFailedEventAttributes::get(failed).is_some_and(|failure| {
            failure.cause() == WorkflowTaskFailedCause::FailoverCloseCommand
                && failure.started_event_id == done.started_event_id
                && failure.scheduled_event_id == done.scheduled_event_id
        })
}

pub(crate) fn closing_task<'a>(
    mut events: impl DoubleEndedIterator<Item = &'a HistoryEvent>,
) -> bool {
    let Some(done) = events.next() else {
        return false;
    };
    let Some(close) = events.next_back() else {
        return false;
    };
    if done.event_type() != EventType::WorkflowTaskCompleted
        || done.event_id <= 1
        || done.task_id <= 0
        || !WorkflowTaskCompletedEventAttributes::get(done)
            .is_some_and(|a| a.started_event_id == done.event_id - 1 && a.scheduled_event_id > 0)
    {
        return false;
    }
    let mut previous = done.event_id;
    for marker in events {
        if marker.event_type() != EventType::MarkerRecorded
            || previous.checked_add(1) != Some(marker.event_id)
            || marker.version != done.version
            || marker.task_id <= 0
            || !MarkerRecordedEventAttributes::get(marker).is_some_and(|a| {
                a.workflow_task_completed_event_id == done.event_id && !a.marker_name.is_empty()
            })
        {
            return false;
        }
        previous = marker.event_id;
    }
    previous.checked_add(1) == Some(close.event_id)
        && close.event_type() == EventType::WorkflowExecutionCompleted
        && close.version == done.version
        && close.task_id > 0
        && WorkflowExecutionCompletedEventAttributes::get(close).is_some_and(|a| {
            a.workflow_task_completed_event_id == done.event_id && a.new_execution_run_id.is_empty()
        })
}

// StartTransaction has staged a failure and a new schedule. Version history
// still describes the persisted prefix until the active transaction closes.
pub(super) async fn validate_flush(
    shard: &dyn ShardContext,
    state: &mut MutableState,
    remote: &VersionHistory,
    done: &HistoryEvent,
    last: &HistoryEvent,
    epoch: i64,
    split: bool,
) -> Result<()> {
    let info = state.execution_info();
    let histories = info
        .version_histories
        .as_ref()
        .ok_or_else(|| Error::internal("missing failover histories"))?;
    let local = version_history::current(histories)?;
    let task = WorkflowTaskCompletedEventAttributes::of(done)?;
    if !state.is_running()
        || state.is_paused()
        || state.has_buffered_events()
        || state.current_version() != epoch
        || state.namespace().failover_version() != epoch
        || info.base_execution_info.is_some()
        || !info.reset_run_id.is_empty()
        || !info.new_execution_run_id.is_empty()
        || !info.transition_history.is_empty()
        || histories.histories.len() != 1 + usize::from(split)
        || local.items.len() != 1 + usize::from(split)
        || (split && local.items[0] != remote.items[0])
        || local.items[usize::from(split)]
            != version_history::item(task.started_event_id, done.version)
        || (!split && remote.items != [version_history::item(last.event_id, done.version)])
        || info.workflow_task_started_event_id != 0
        || info.workflow_task_scheduled_event_id != done.event_id + 1
    {
        return Err(Error::NotPorted("unsupported former completion flush"));
    }
    let read = ReadHistoryBranchRequest {
        shard_id: shard.shard_id(),
        branch_token: local.branch_token.to_vec(),
        min_event_id: task.started_event_id,
        max_event_id: done.event_id,
        page_size: 2,
        next_page_token: Vec::new(),
    };
    let page = shard
        .services()
        .execution_manager
        .read_history_branch(&read)
        .await?;
    let [started] = page.history_events.as_slice() else {
        return Err(Error::unavailable("missing persisted failover task start"));
    };
    if !page.next_page_token.is_empty()
        || started.event_id != task.started_event_id
        || started.version != done.version
        || started.event_type() != EventType::WorkflowTaskStarted
        || WorkflowTaskStartedEventAttributes::of(started)?.scheduled_event_id
            != task.scheduled_event_id
    {
        return Err(Error::invalid_argument("unrelated former task completion"));
    }
    Ok(())
}

pub(super) async fn retain(
    api: &WorkflowApi,
    mut lease: Lease,
    remote: VersionHistory,
    batches: Vec<Vec<Stored<HistoryEvent>>>,
) -> Result<()> {
    let shard = api.shard()?;
    let state = lease.state().expect("loaded");
    let key = state.workflow_key();
    let info = state.execution_info();
    let histories = info
        .version_histories
        .as_ref()
        .ok_or_else(|| Error::internal("missing completion histories"))?;
    let local = version_history::current(histories)?;
    let done = &batches[0][0];
    let last = batches[0].last().unwrap();
    let split = split_close(state, &remote, &batches);
    let offset = usize::from(split);
    if batches.len() != 1
        || (!split && !closing_task(batches[0].iter().map(|event| &**event)))
        || !state.is_running()
        || info.base_execution_info.is_some()
        || !info.reset_run_id.is_empty()
        || !info.new_execution_run_id.is_empty()
        || histories.histories.len() > 2 + offset
        || local.items.len() != 2 + offset
        || remote.items.len() != 1 + offset
        || (split && local.items[0] != remote.items[0])
        || remote.items[offset] != version_history::item(last.event_id, last.version)
        || local.items[offset] != version_history::item(done.event_id - 1, done.version)
        || local.items[offset + 1].version != state.namespace().failover_version()
        || local.items[offset + 1].event_id != done.event_id + 1
        || state.next_event_id() != done.event_id + 2
    {
        return Err(Error::NotPorted("former-owner branch conflict"));
    }
    for existing in &histories.histories {
        if existing.branch_token == local.branch_token {
            continue;
        }
        let old = version_history::item(done.event_id + 1, local.items[0].version);
        if split && existing.items == [old] {
            continue;
        }
        if existing.items != remote.items {
            return Err(Error::NotPorted("unrelated former completion branch"));
        }
        return backfill::verify_stored_batches(shard.as_ref(), existing, &batches).await;
    }
    let manager = &shard.services().execution_manager;
    let page = manager
        .read_history_branch_by_batch(&ReadHistoryBranchRequest {
            shard_id: shard.shard_id(),
            branch_token: local.branch_token.to_vec(),
            min_event_id: done.event_id - 1,
            max_event_id: state.next_event_id(),
            page_size: 10,
            next_page_token: Vec::new(),
        })
        .await?;
    let [start, fail] = page.history.as_slice() else {
        return Err(Error::NotPorted("unexpected failover task batches"));
    };
    let [started] = start.events.as_slice() else {
        return Err(Error::NotPorted("unexpected failover task start"));
    };
    let [failed, scheduled] = fail.events.as_slice() else {
        return Err(Error::NotPorted("unexpected failover task outcome"));
    };
    let task = WorkflowTaskCompletedEventAttributes::of(done)?;
    let failure = WorkflowTaskFailedEventAttributes::of(failed)?;
    if !page.next_page_token.is_empty()
        || started.event_id != task.started_event_id
        || started.version != done.version
        || WorkflowTaskStartedEventAttributes::of(started)?.scheduled_event_id
            != task.scheduled_event_id
        || failed.event_id != done.event_id
        || failed.version != local.items[offset + 1].version
        || failure.cause() != WorkflowTaskFailedCause::FailoverCloseCommand
        || failure.started_event_id != task.started_event_id
        || failure.scheduled_event_id != task.scheduled_event_id
        || scheduled.event_id != done.event_id + 1
        || scheduled.version != failed.version
        || WorkflowTaskScheduledEventAttributes::get(scheduled).is_none()
    {
        return Err(Error::invalid_argument(
            "unrelated failover task completion",
        ));
    }
    let previous = *page
        .transaction_ids
        .first()
        .ok_or_else(|| Error::internal("missing start transaction"))?;
    let token = manager
        .fork_history_branch(&ForkHistoryBranchRequest {
            shard_id: shard.shard_id(),
            fork_branch_token: local.branch_token.to_vec(),
            fork_node_id: done.event_id,
            info: build_garbage_cleanup_info(&key.namespace_id, &key.workflow_id, &key.run_id),
        })
        .await?;
    let (mut snapshot, events) =
        state.close_transaction_as_snapshot(TransactionPolicy::Passive, None)?;
    if !events.is_empty() {
        return Err(Error::internal("unexpected current history write"));
    }
    version_history::add(
        snapshot.execution_info.version_histories.as_mut().unwrap(),
        version_history::new_history(token.clone(), remote.items),
    )?;
    let transaction_id = shard
        .generate_task_ids(1)?
        .into_iter()
        .next()
        .ok_or_else(|| Error::internal("missing transaction ID"))?;
    shard
        .conflict_resolve_workflow_execution(ConflictResolveWorkflowExecutionRequest {
            shard_id: shard.shard_id(),
            range_id: 0,
            archetype_id: workflow_archetype_id(),
            mode: ConflictResolveWorkflowMode::UpdateCurrent,
            reset_workflow_snapshot: snapshot,
            reset_workflow_events: vec![WorkflowEvents {
                namespace_id: key.namespace_id,
                workflow_id: key.workflow_id,
                run_id: key.run_id,
                branch_token: token,
                prev_transaction_id: previous,
                transaction_id,
                events: batches.into_iter().next().unwrap(),
            }],
            new_workflow_snapshot: None,
            new_workflow_events: Vec::new(),
            current_workflow_mutation: None,
            current_workflow_events: Vec::new(),
        })
        .await?;
    lease.notify();
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn event<A: EventAttributes>(event_id: i64, attrs: A) -> HistoryEvent {
        HistoryEvent {
            event_id,
            task_id: event_id,
            version: 2,
            event_type: A::TYPE as i32,
            attributes: Some(attrs.into_attributes()),
            ..Default::default()
        }
    }

    #[test]
    fn only_accept_the_same_tasks_optional_markers_and_terminal_close() {
        let done = event(
            6,
            WorkflowTaskCompletedEventAttributes {
                scheduled_event_id: 2,
                started_event_id: 5,
                ..Default::default()
            },
        );
        let marker = |id| {
            event(
                7,
                MarkerRecordedEventAttributes {
                    marker_name: "checkpoint".into(),
                    workflow_task_completed_event_id: id,
                    ..Default::default()
                },
            )
        };
        let close = |next: &str| {
            event(
                8,
                WorkflowExecutionCompletedEventAttributes {
                    workflow_task_completed_event_id: 6,
                    new_execution_run_id: next.into(),
                    ..Default::default()
                },
            )
        };
        let mut events = vec![done, marker(6), close("")];
        assert!(closing_task(events.iter()));
        events[2] = close("next");
        assert!(!closing_task(events.iter()));
        events[2] = close("");
        events[2].event_id = 10;
        events.insert(2, marker(6));
        events.insert(3, marker(6));
        events[2].event_id = 8;
        events[3].event_id = 9;
        assert!(closing_task(events.iter()));
        for i in 1..=3 {
            let mut changed = events.clone();
            changed[i] = marker(4);
            changed[i].event_id = events[i].event_id;
            assert!(!closing_task(changed.iter()));
            changed[i] = events[i].clone();
            changed[i].version = 11;
            assert!(!closing_task(changed.iter()));
            changed[i] = events[i].clone();
            changed[i].task_id = 0;
            assert!(!closing_task(changed.iter()));
            changed[i] = events[i].clone();
            changed[i].event_type = EventType::WorkflowExecutionSignaled as i32;
            assert!(!closing_task(changed.iter()));
        }
        events.remove(2);
        assert!(!closing_task(events.iter()));
        let mut terminal = close("");
        terminal.event_id = 7;
        assert!(closing_task([&events[0], &terminal].into_iter()));
        let mut successor = close("next");
        successor.event_id = 7;
        assert!(!closing_task([&events[0], &successor].into_iter()));
        terminal.version = 11;
        assert!(!closing_task([&events[0], &terminal].into_iter()));
        terminal.version = 2;
        terminal.event_type = EventType::WorkflowExecutionTerminated as i32;
        assert!(!closing_task([&events[0], &terminal].into_iter()));
    }
}
