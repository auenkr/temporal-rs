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
