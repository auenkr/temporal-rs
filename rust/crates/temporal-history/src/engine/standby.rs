//! What a cluster does with the tasks of a namespace that is active elsewhere.
use super::*;
use crate::tasks::{Task, TaskKind};
use crate::workflow::event_loader::is_not_found;
use temporal_proto::temporal::server::api::persistence::v1::ActivityInfo;

fn can_start(state: &MutableState, ai: &ActivityInfo) -> bool {
    ai.started_event_id == EMPTY_EVENT_ID && !ai.paused && !state.waits_for_session_binding(ai)
}

/// Whether the state still lacks the change that running the task brings about.
fn is_open(state: &MutableState, task: &Task) -> bool {
    let pending = state.pending();
    match &task.kind {
        // Go asks the parent whether it knows of the end of the child. That call is not ported, so
        // the task waits its whole time.
        TaskKind::CloseExecution { .. } => {
            !state.is_running()
                && state.has_parent()
                && state.execution_info().new_execution_run_id.is_empty()
        }
        TaskKind::StartChildExecution {
            initiated_event_id, ..
        } => pending
            .child(*initiated_event_id)
            .is_some_and(|child| child.started_event_id == EMPTY_EVENT_ID),
        _ if !state.is_running() => false,
        TaskKind::Workflow {
            scheduled_event_id, ..
        } => state.pending_workflow_task().is_some_and(|task| {
            task.scheduled_event_id == *scheduled_event_id
                && task.started_event_id == EMPTY_EVENT_ID
        }),
        TaskKind::Activity {
            scheduled_event_id,
            stamp,
            ..
        } => pending
            .activity(*scheduled_event_id)
            .is_some_and(|ai| ai.stamp == *stamp && can_start(state, ai)),
        TaskKind::ActivityRetry {
            event_id,
            attempt,
            stamp,
            ..
        } => pending
            .activity(*event_id)
            .is_some_and(|ai| ai.stamp == *stamp && ai.attempt <= *attempt && can_start(state, ai)),
        TaskKind::ActivityTimeout {
            event_id,
            attempt,
            stamp,
            ..
        } => pending
            .activity(*event_id)
            .is_some_and(|ai| ai.stamp == *stamp && ai.attempt == *attempt),
        TaskKind::CancelExecution {
            initiated_event_id, ..
        } => pending
            .request_cancels()
            .items()
            .contains_key(initiated_event_id),
        TaskKind::SignalExecution {
            initiated_event_id, ..
        } => pending.signals().items().contains_key(initiated_event_id),
        TaskKind::WorkflowTaskTimeout(timer) => state.pending_workflow_task().is_some_and(|task| {
            task.scheduled_event_id == timer.event_id && task.attempt == timer.schedule_attempt
        }),
        TaskKind::WorkflowBackoff { .. } => !state.had_or_has_workflow_task(),
        TaskKind::UserTimer { event_id } => pending
            .timers()
            .items()
            .values()
            .any(|timer| timer.started_event_id == *event_id),
        TaskKind::WorkflowExecutionTimeout { first_run_id } => {
            state.execution_info().first_execution_run_id == *first_run_id
        }
        _ => true,
    }
}

impl WorkflowApi {
    pub fn is_standalone_pure_timer(task: &Task) -> bool {
        matches!(task.kind, TaskKind::ChasmPure { archetype_id }
            if archetype_id == crate::workflow::mutable_state::standalone::archetype())
    }

    /// Whether the active cluster still has to do the work of the task, as far as this one knows.
    pub async fn waits_for_active_cluster(&self, task: &Task) -> Result<bool> {
        let shard = self.shard()?;
        let archetype = if Self::is_standalone_pure_timer(task) {
            crate::workflow::mutable_state::standalone::archetype()
        } else {
            workflow_archetype_id()
        };
        let mut lease = match self.any_run(&shard, &task.workflow_key, archetype).await {
            Ok(lease) => lease,
            Err(error) if is_not_found(&error) => return Ok(false),
            Err(error) => return Err(error),
        };
        let is_open = is_open(lease.state().expect("loaded"), task);
        lease.release()?;
        Ok(is_open)
    }
}
