//! Active-to-passive failover with external signals behind a started workflow task.
use super::*;
use temporal_proto::temporal::api::enums::v1::WorkflowTaskFailedCause;
use temporal_proto::temporal::api::history::v1::{
    WorkflowExecutionSignaledEventAttributes, WorkflowTaskFailedEventAttributes,
    WorkflowTaskScheduledEventAttributes,
};

fn failure(event: &HistoryEvent) -> Option<&WorkflowTaskFailedEventAttributes> {
    let failure = WorkflowTaskFailedEventAttributes::get(event)?;
    (event.event_type() == EventType::WorkflowTaskFailed
        && event.task_id > 0
        && failure.cause() == WorkflowTaskFailedCause::FailoverCloseCommand
        && failure.scheduled_event_id > 0
        && failure.scheduled_event_id < failure.started_event_id
        && failure.started_event_id.checked_add(1) == Some(event.event_id))
    .then_some(failure)
}

fn schedule(event: &HistoryEvent) -> bool {
    event.event_type() == EventType::WorkflowTaskScheduled
        && event.task_id > 0
        && WorkflowTaskScheduledEventAttributes::get(event).is_some()
}

fn signal(event: &HistoryEvent) -> bool {
    event.event_type() == EventType::WorkflowExecutionSignaled
        && WorkflowExecutionSignaledEventAttributes::get(event)
            .is_some_and(|s| !s.signal_name.is_empty() && !s.request_id.is_empty())
}

fn winner(batches: &[Vec<Stored<HistoryEvent>>]) -> Option<&WorkflowTaskFailedEventAttributes> {
    let [batch] = batches else { return None };
    let [failed, next] = batch.as_slice() else {
        return None;
    };
    if !schedule(next)
        || failed.version != next.version
        || failed.event_id.checked_add(1) != Some(next.event_id)
    {
        return None;
    }
    failure(failed)
}

pub(super) fn can_flush(
    state: &MutableState,
    remote: &VersionHistory,
    batches: &[Vec<Stored<HistoryEvent>>],
) -> bool {
    let Some(task) = winner(batches) else {
        return false;
    };
    let info = state.execution_info();
    let Some(histories) = &info.version_histories else {
        return false;
    };
    let epoch = state.current_version();
    let pending = state.persisted_buffer();
    let prefix = version_history::item(task.started_event_id, epoch);
    state.is_running()
        && !state.is_paused()
        && info.base_execution_info.is_none()
        && info.reset_run_id.is_empty()
        && info.new_execution_run_id.is_empty()
        && info.transition_history.is_empty()
        && histories.histories.len() == 1
        && histories.histories[0].items == [prefix]
        && remote.items.len() == 2
        && remote.items[0] == prefix
        && epoch > 0
        && epoch < batches[0][0].version
        && batches[0][0].version == state.namespace().failover_version()
        && !pending.is_empty()
        && pending.iter().all(|e| e.version == epoch && signal(e))
        && info.workflow_task_scheduled_event_id
            == batches[0][0]
                .event_id
                .saturating_add(pending.len() as i64 + 1)
}

// These signals remain on their own branch and must be sent to the new
// active owner even when the winning task arrived before the queue read.
pub(crate) fn flushed_signals<'a>(
    mut events: impl DoubleEndedIterator<Item = &'a HistoryEvent>,
) -> bool {
    let (Some(first), Some(last)) = (events.next(), events.next_back()) else {
        return false;
    };
    if failure(first).is_none() || !schedule(last) || last.version != first.version {
        return false;
    }
    let mut previous = first.event_id;
    for event in events {
        if !signal(event)
            || event.task_id <= 0
            || event.version != first.version
            || previous.checked_add(1) != Some(event.event_id)
        {
            return false;
        }
        previous = event.event_id;
    }
    previous != first.event_id && previous.checked_add(1) == Some(last.event_id)
}

pub(super) fn paired(events: &[HistoryEvent], batches: &[Vec<Stored<HistoryEvent>>]) -> bool {
    let Some(new) = winner(batches) else {
        return false;
    };
    flushed_signals(events.iter())
        && failure(&events[0]).is_some_and(|old| {
            old.scheduled_event_id == new.scheduled_event_id
                && old.started_event_id == new.started_event_id
        })
}

pub(super) fn is_flush(batches: &[Vec<Stored<HistoryEvent>>]) -> bool {
    batches.len() == 1 && flushed_signals(batches[0].iter().map(|e| &**e))
}

// A former owner's batch can be the first load after promotion. Only
// commit the already staged failure when it ends the shared started task.
pub(super) fn can_promote(
    state: &MutableState,
    remote: &VersionHistory,
    batches: &[Vec<Stored<HistoryEvent>>],
) -> bool {
    if !is_flush(batches) {
        return false;
    }
    let first = &batches[0][0];
    let last = batches[0].last().unwrap();
    let info = state.execution_info();
    state.is_running()
        && !state.is_paused()
        && state.persisted_buffer().is_empty()
        && state.current_version() == state.namespace().failover_version()
        && state.current_version() > first.version
        && info.reset_run_id.is_empty()
        && info.base_execution_info.is_none()
        && info.new_execution_run_id.is_empty()
        && info.transition_history.is_empty()
        && info.workflow_task_scheduled_event_id == first.event_id + 1
        && info.version_histories.as_ref().is_some_and(|h| {
            h.histories.len() == 1
                && h.histories[0].items
                    == [version_history::item(first.event_id - 1, first.version)]
        })
        && remote.items == [version_history::item(last.event_id, last.version)]
}

pub(super) async fn retain(
    api: &WorkflowApi,
    mut lease: Lease,
    remote: VersionHistory,
    batches: Vec<Vec<Stored<HistoryEvent>>>,
) -> Result<()> {
    use temporal_persistence::manager::execution::{
        UpdateWorkflowExecutionRequest, WorkflowEvents,
    };
    use temporal_proto::temporal::api::history::v1::WorkflowTaskStartedEventAttributes;

    let shard = api.shard()?;
    let loader = super::super::updates::loader(shard.as_ref());
    let (state, registry) = api.update_registry(&mut lease, shard.as_ref(), &loader);
    let key = state.workflow_key();
    let info = state.execution_info();
    let histories = info
        .version_histories
        .as_ref()
        .ok_or_else(|| Error::internal("missing buffered fork histories"))?;
    let local = version_history::current(histories)?;
    let batch = &batches[0];
    let first = &batch[0];
    let last = batch.last().unwrap();
    let task = WorkflowTaskFailedEventAttributes::of(first)?;
    if info.base_execution_info.is_some()
        || !info.reset_run_id.is_empty()
        || !info.new_execution_run_id.is_empty()
        || histories.histories.len() > 2
        || remote.items != [version_history::item(last.event_id, last.version)]
        || local.items.len() != 2
        || local.items[0] != version_history::item(task.started_event_id, first.version)
        || local.items[1].version != state.namespace().failover_version()
        || local.items[1].event_id != state.next_event_id() - 1
    {
        return Err(Error::NotPorted("unrelated buffered signal fork"));
    }
    if let Some(old) = histories
        .histories
        .iter()
        .find(|h| h.branch_token != local.branch_token)
    {
        if old.items != remote.items {
            return Err(Error::unavailable("different buffered branch"));
        }
        return backfill::verify_stored_batches(shard.as_ref(), old, &batches).await;
    }
    if !state.is_running()
        || state.is_paused()
        || state.has_started_workflow_task()
        || info.workflow_task_scheduled_event_id != first.event_id + 1
        || local.items[1].event_id != first.event_id + 1
        || !registry.is_empty()
    {
        return Err(Error::NotPorted("advanced winner during signal backfill"));
    }
    let services = shard.services();
    let manager = &services.execution_manager;
    let page = manager
        .read_history_branch_by_batch(&ReadHistoryBranchRequest {
            shard_id: shard.shard_id(),
            branch_token: local.branch_token.to_vec(),
            min_event_id: task.started_event_id,
            max_event_id: state.next_event_id(),
            page_size: 10,
            next_page_token: Vec::new(),
        })
        .await?;
    let [start, outcome] = page.history.as_slice() else {
        return Err(Error::unavailable("missing winning task batches"));
    };
    let [started] = start.events.as_slice() else {
        return Err(Error::unavailable("missing shared task start"));
    };
    let [failed, scheduled] = outcome.events.as_slice() else {
        return Err(Error::unavailable("unexpected winning task outcome"));
    };
    if !page.next_page_token.is_empty()
        || started.event_id != task.started_event_id
        || started.version != first.version
        || WorkflowTaskStartedEventAttributes::of(started)?.scheduled_event_id
            != task.scheduled_event_id
        || failure(failed).is_none_or(|f| {
            f.scheduled_event_id != task.scheduled_event_id
                || f.started_event_id != task.started_event_id
        })
        || failed.version != local.items[1].version
        || !schedule(scheduled)
        || scheduled.version != failed.version
        || scheduled.event_id != first.event_id + 1
    {
        return Err(Error::invalid_argument("buffered failover task mismatch"));
    }
    let previous = *page
        .transaction_ids
        .first()
        .ok_or_else(|| Error::internal("missing shared transaction"))?;
    let token = manager
        .fork_history_branch(&ForkHistoryBranchRequest {
            shard_id: shard.shard_id(),
            fork_branch_token: local.branch_token.to_vec(),
            fork_node_id: first.event_id,
            info: build_garbage_cleanup_info(&key.namespace_id, &key.workflow_id, &key.run_id),
        })
        .await?;
    // Only the ordered external inputs cross the fork. Retaining the exact
    // source batch in the same mutation supplies the cold replay proof.
    for event in &batch[1..batch.len() - 1] {
        state.reapply_event(event, &Default::default())?;
    }
    let (mut mutation, mut events) =
        state.close_transaction_as_mutation(TransactionPolicy::Active, None)?;
    let histories = mutation
        .execution_info
        .version_histories
        .as_mut()
        .ok_or_else(|| Error::internal("missing winning history"))?;
    version_history::add(
        histories,
        version_history::new_history(token.clone(), remote.items),
    )?;
    let transaction_id = shard
        .generate_task_ids(1)?
        .into_iter()
        .next()
        .ok_or_else(|| Error::internal("missing retained transaction"))?;
    events.push(WorkflowEvents {
        namespace_id: key.namespace_id,
        workflow_id: key.workflow_id,
        run_id: key.run_id,
        branch_token: token,
        prev_transaction_id: previous,
        transaction_id,
        events: batches.into_iter().next().unwrap(),
    });
    shard
        .update_workflow_execution(UpdateWorkflowExecutionRequest {
            shard_id: shard.shard_id(),
            range_id: 0,
            archetype_id: workflow_archetype_id(),
            mode: UpdateWorkflowMode::UpdateCurrent,
            check_run_already_exists: false,
            update_workflow_mutation: mutation,
            update_workflow_events: events,
            new_workflow_snapshot: None,
            new_workflow_events: Vec::new(),
        })
        .await?;
    lease.notify();
    Ok(())
}

pub(super) async fn prove_start(
    shard: &dyn ShardContext,
    state: &mut MutableState,
    remote: &VersionHistory,
    batch: &[Stored<HistoryEvent>],
) -> Result<()> {
    use temporal_proto::temporal::api::history::v1::WorkflowTaskStartedEventAttributes;
    let first = &batch[0];
    let last = batch.last().unwrap();
    let task = WorkflowTaskFailedEventAttributes::of(first)?;
    let info = state.execution_info();
    let histories = info
        .version_histories
        .as_ref()
        .ok_or_else(|| Error::unavailable("missing initial history"))?;
    let local = version_history::current(histories)?;
    if local.items.first() != Some(&version_history::item(task.started_event_id, first.version))
        || remote.items != [version_history::item(last.event_id, last.version)]
        || info.base_execution_info.is_some()
        || !info.reset_run_id.is_empty()
        || !info.transition_history.is_empty()
    {
        return Err(Error::unavailable("unproven initial signal ancestry"));
    }
    let page = shard
        .services()
        .execution_manager
        .read_history_branch(&ReadHistoryBranchRequest {
            shard_id: shard.shard_id(),
            branch_token: local.branch_token.to_vec(),
            min_event_id: task.started_event_id,
            max_event_id: first.event_id,
            page_size: 2,
            next_page_token: Vec::new(),
        })
        .await?;
    let [start] = page.history_events.as_slice() else {
        return Err(Error::unavailable("missing initial task"));
    };
    if !page.next_page_token.is_empty()
        || start.version != first.version
        || start.event_id != task.started_event_id
        || start.event_type() != EventType::WorkflowTaskStarted
        || WorkflowTaskStartedEventAttributes::of(start)?.scheduled_event_id
            != task.scheduled_event_id
    {
        return Err(Error::unavailable("different initial task"));
    }
    Ok(())
}
