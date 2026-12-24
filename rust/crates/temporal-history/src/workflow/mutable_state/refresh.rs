//! Generates the tasks of a run again (`task_refresher.go`).

use temporal_chasm::transition_history::compare;
use temporal_proto::temporal::server::api::enums::v1::WorkflowTaskType;

use super::rebuild::first_workflow_task_backoff;
use super::*;
use crate::constants::EMPTY_EVENT_ID;
use crate::workflow::activity::timer_task_status;
use crate::workflow::event_loader::EventLoader;

/// Which tasks to generate.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct PartialRefresh {
    /// Only for what changed in this transition or later. The default is everything.
    pub since: VersionedTransition,
    /// Children that were already pending before. They need no task once they have started.
    pub previous_children: BTreeSet<i64>,
    pub skip_parent_verification: bool,
}

impl MutableState {
    /// Generates all tasks and makes those invalid that were generated until now.
    pub async fn refresh_tasks(
        &mut self,
        events: &EventLoader,
        skip_parent_verification: bool,
    ) -> Result<()> {
        self.execution_info.task_generation_shard_clock_timestamp =
            self.shard.current_vector_clock().clock;
        let everything = PartialRefresh {
            skip_parent_verification,
            ..Default::default()
        };
        self.refresh_some_tasks(events, &everything).await
    }

    pub async fn refresh_some_tasks(
        &mut self,
        events: &EventLoader,
        refresh: &PartialRefresh,
    ) -> Result<()> {
        let since = &refresh.since;
        self.refresh_start_tasks(events, since).await?;
        self.refresh_close_tasks(events, refresh).await?;
        self.refresh_start_visibility_task(events, since).await?;
        self.refresh_workflow_task_tasks(since)?;
        self.refresh_activity_tasks(since)?;
        self.refresh_timer_tasks(since)?;
        self.refresh_child_tasks(refresh)?;
        self.refresh_external_tasks(events, since).await?;
        self.refresh_upsert_visibility_task(since);
        self.refresh_machine_tasks(since)
    }

    fn is_status_running(&self) -> bool {
        self.execution_state.status() == Status::Running
    }

    fn is_status_open(&self) -> bool {
        self.is_status_running() || self.is_paused()
    }

    /// Also used when a run is reset (`RefreshTasksForWorkflowStart`).
    pub async fn refresh_start_tasks(
        &mut self,
        events: &EventLoader,
        since: &VersionedTransition,
    ) -> Result<()> {
        // These tasks belong to the first transition.
        if !self.is_status_running() || since.transition_count > 1 {
            return Ok(());
        }
        let event = events.start_event(self).await?;
        self.execution_info.workflow_execution_timer_task_status = timer_task_status::NONE;
        let status = self.generate_workflow_start_tasks(event.version);
        self.execution_info.workflow_execution_timer_task_status = status;
        if !self.had_or_has_workflow_task() && first_workflow_task_backoff(&event)? > Duration::ZERO
        {
            self.generate_delayed_workflow_tasks(&event)?;
        }
        Ok(())
    }

    async fn refresh_close_tasks(
        &mut self,
        events: &EventLoader,
        refresh: &PartialRefresh,
    ) -> Result<()> {
        let updated = self.execution_state.last_update_versioned_transition;
        if self.is_status_open() || is_before(updated, &refresh.since) {
            return Ok(());
        }
        let close_time = events.close_time(self).await?;
        self.generate_workflow_close_tasks(close_time, false, refresh.skip_parent_verification)
    }

    async fn refresh_start_visibility_task(
        &mut self,
        events: &EventLoader,
        since: &VersionedTransition,
    ) -> Result<()> {
        let updated = self
            .execution_info
            .visibility_last_update_versioned_transition;
        if !self.is_status_open() || is_before(updated, since) {
            return Ok(());
        }
        let event = events.start_event(self).await?;
        self.generate_record_workflow_started_tasks(event.version);
        Ok(())
    }

    fn refresh_workflow_task_tasks(&mut self, since: &VersionedTransition) -> Result<()> {
        let updated = self
            .execution_info
            .workflow_task_last_update_versioned_transition;
        if !self.is_status_running() || is_before(updated, since) {
            return Ok(());
        }
        let Some(task) = self.pending_workflow_task() else {
            return Ok(());
        };
        if task.kind == WorkflowTaskType::Speculative {
            // Its timeout is only in memory.
            return Ok(());
        }
        if task.started_event_id == EMPTY_EVENT_ID {
            self.generate_schedule_workflow_task_tasks(task.scheduled_event_id)
        } else {
            self.generate_start_workflow_task_tasks(task.scheduled_event_id)
        }
    }

    fn refresh_activity_tasks(&mut self, since: &VersionedTransition) -> Result<()> {
        if !self.is_status_running() {
            return Ok(());
        }
        let is_full = compare(Some(since), None).is_eq();
        for id in self.pending.activities().ids() {
            let Some(ai) = self.pending.activity(id) else {
                continue;
            };
            if is_before(ai.last_update_versioned_transition, since) {
                continue;
            }
            let is_waiting = ai.started_event_id == EMPTY_EVENT_ID && !ai.paused;
            let is_retry = ai.attempt > 1;
            if is_full {
                // So that the timers get tasks again below.
                self.pending
                    .set_activity_timer_status(id, timer_task_status::NONE, None)?;
            }
            if is_waiting && is_retry {
                self.generate_activity_retry_task(id)?;
            } else if is_waiting {
                self.generate_activity_tasks(id)?;
            }
        }
        self.create_next_activity_timer().map(drop)
    }

    fn refresh_timer_tasks(&mut self, since: &VersionedTransition) -> Result<()> {
        if !self.is_status_open() {
            return Ok(());
        }
        let timers = self.pending.timers().items().values();
        let ids: Vec<_> = timers
            .filter(|timer| !is_before(timer.last_update_versioned_transition, since))
            .map(|timer| timer.timer_id.clone())
            .collect();
        for id in ids {
            self.pending
                .set_timer_status(&id, timer_task_status::NONE.into())?;
        }
        self.create_next_user_timer().map(drop)
    }

    fn refresh_child_tasks(&mut self, refresh: &PartialRefresh) -> Result<()> {
        let children = self.pending.children().items();
        let ids: Vec<_> = children
            .iter()
            .filter(|(id, child)| {
                let is_done = child.started_event_id != EMPTY_EVENT_ID
                    && refresh.previous_children.contains(id);
                !is_done && !is_before(child.last_update_versioned_transition, &refresh.since)
            })
            .map(|(id, _)| *id)
            .collect();
        ids.into_iter()
            .try_for_each(|id| self.generate_child_workflow_tasks(id))
    }

    /// Requests to cancel or signal other workflows.
    async fn refresh_external_tasks(
        &mut self,
        events: &EventLoader,
        since: &VersionedTransition,
    ) -> Result<()> {
        if !self.is_status_open() {
            return Ok(());
        }
        let requests = self.pending.request_cancels().items();
        let requests: Vec<_> = requests
            .iter()
            .filter(|(_, info)| !is_before(info.last_update_versioned_transition, since))
            .map(|(id, _)| *id)
            .collect();
        for id in requests {
            let event = events.request_cancel_initiated_event(self, id).await?;
            self.generate_request_cancel_external_tasks(&event)?;
        }
        let signals = self.pending.signals().items();
        let signals: Vec<_> = signals
            .iter()
            .filter(|(_, info)| !is_before(info.last_update_versioned_transition, since))
            .map(|(id, _)| *id)
            .collect();
        for id in signals {
            let event = events.signal_initiated_event(self, id).await?;
            self.generate_signal_external_tasks(&event)?;
        }
        Ok(())
    }

    fn refresh_upsert_visibility_task(&mut self, since: &VersionedTransition) {
        let updated = self
            .execution_info
            .visibility_last_update_versioned_transition;
        // The task for the start covers the first transition.
        let is_first = updated.is_some_and(|updated| updated.transition_count == 1);
        if self.is_status_open() && !is_first && !is_before(updated, since) {
            self.generate_upsert_visibility_task();
        }
    }
}

fn is_before(updated: Option<VersionedTransition>, since: &VersionedTransition) -> bool {
    compare(updated.as_ref(), Some(since)).is_lt()
}
