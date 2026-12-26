//! Preserve a former owner's closed task branch after failover failed that task.
use super::*;
use temporal_persistence::manager::execution::WorkflowEvents;
use temporal_proto::temporal::api::enums::v1::WorkflowTaskFailedCause;
use temporal_proto::temporal::api::history::v1::{
    MarkerRecordedEventAttributes, WorkflowTaskCompletedEventAttributes,
    WorkflowTaskFailedEventAttributes, WorkflowTaskScheduledEventAttributes,
    WorkflowTaskStartedEventAttributes,
};

// A marker is internal to its task. Never discard or reapply adjacent external inputs.
pub(super) fn superseded(events: &[HistoryEvent], batches: &[Vec<Stored<HistoryEvent>>]) -> bool {
    if events.len() != 3 || !closing_task(&events[0], &events[1], &events[2]) || batches.len() != 1
    {
        return false;
    }
    let [failed, scheduled] = batches[0].as_slice() else {
        return false;
    };
    let done = WorkflowTaskCompletedEventAttributes::get(&events[0]).unwrap();
    failed.event_type() == EventType::WorkflowTaskFailed
        && scheduled.event_type() == EventType::WorkflowTaskScheduled
        && WorkflowTaskScheduledEventAttributes::get(scheduled).is_some()
        && WorkflowTaskFailedEventAttributes::get(failed).is_some_and(|failure| {
            failure.cause() == WorkflowTaskFailedCause::FailoverCloseCommand
                && failure.started_event_id == done.started_event_id
                && failure.scheduled_event_id == done.scheduled_event_id
        })
}

pub(crate) fn closing_task(
    done: &HistoryEvent,
    marker: &HistoryEvent,
    close: &HistoryEvent,
) -> bool {
    done.event_type() == EventType::WorkflowTaskCompleted
        && marker.event_type() == EventType::MarkerRecorded
        && close.event_type() == EventType::WorkflowExecutionCompleted
        && done.event_id > 1
        && done.event_id.checked_add(1) == Some(marker.event_id)
        && marker.event_id.checked_add(1) == Some(close.event_id)
        && [done, marker, close]
            .iter()
            .all(|e| e.version == done.version && e.task_id > 0)
        && WorkflowTaskCompletedEventAttributes::get(done)
            .is_some_and(|a| a.started_event_id == done.event_id - 1 && a.scheduled_event_id > 0)
        && MarkerRecordedEventAttributes::get(marker).is_some_and(|a| {
            a.workflow_task_completed_event_id == done.event_id && !a.marker_name.is_empty()
        })
        && WorkflowExecutionCompletedEventAttributes::get(close).is_some_and(|a| {
            a.workflow_task_completed_event_id == done.event_id && a.new_execution_run_id.is_empty()
        })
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
    if batches.len() != 1
        || batches[0].len() != 3
        || !closing_task(done, &batches[0][1], last)
        || !state.is_running()
        || info.base_execution_info.is_some()
        || !info.reset_run_id.is_empty()
        || !info.new_execution_run_id.is_empty()
        || histories.histories.len() > 2
        || local.items.len() != 2
        || remote.items.len() != 1
        || remote.items[0] != version_history::item(last.event_id, last.version)
        || local.items[0] != version_history::item(done.event_id - 1, done.version)
        || local.items[1].version != state.namespace().failover_version()
        || local.items[1].event_id != done.event_id + 1
        || state.next_event_id() != done.event_id + 2
    {
        return Err(Error::NotPorted("former-owner branch conflict"));
    }
    if let Some(existing) = histories
        .histories
        .iter()
        .find(|h| h.branch_token != local.branch_token)
    {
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
        || failed.version != local.items[1].version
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
    fn only_accept_the_same_tasks_internal_marker_and_terminal_close() {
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
        assert!(closing_task(&done, &marker(6), &close("")));
        assert!(!closing_task(&done, &marker(4), &close("")));
        assert!(!closing_task(&done, &marker(6), &close("next")));
        let mut changed = marker(6);
        changed.version = 11;
        assert!(!closing_task(&done, &changed, &close("")));
        changed = marker(6);
        changed.event_type = EventType::WorkflowExecutionSignaled as i32;
        assert!(!closing_task(&done, &changed, &close("")));
    }
}
