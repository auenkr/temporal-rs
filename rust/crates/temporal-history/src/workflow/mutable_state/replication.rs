//! The tasks that the end of a transaction adds, most of them for other clusters.

use temporal_chasm::type_id::workflow_archetype_id;
use temporal_proto::temporal::server::api::enums::v1::{
    TaskPriority, TaskType, WorkflowExecutionState as State,
};
use temporal_proto::temporal::server::api::history::v1::VersionHistory;

use super::{MutableState, TransactionPolicy, WorkflowEvents};
use crate::constants::{EMPTY_EVENT_ID, EMPTY_VERSION};
use crate::error::{Error, NamespaceKey, Result};
use crate::tasks::{Category, HistoryReplication, SyncVersionedTransition, Task, TaskKind};
use crate::time;
use crate::workflow::pending::needs_release;

impl MutableState {
    pub(super) fn prepare_tasks(
        &mut self,
        policy: TransactionPolicy,
        events: &[WorkflowEvents],
        clear_buffered_events: bool,
    ) -> Result<()> {
        let is_active = policy == TransactionPolicy::Active;
        if is_active {
            self.generate_release_limiter_task();
            if self.is_running() {
                self.generate_reset_task()?;
            }
        }
        self.generate_machine_tasks()?;
        self.collapse_visibility_tasks();
        if is_active {
            if self.is_running() {
                self.create_next_activity_timer()?;
                self.create_next_user_timer()?;
            }
            self.generate_replication_tasks(events, clear_buffered_events)?;
        } else if self
            .insert_tasks
            .get(&Category::REPLICATION)
            .is_some_and(|tasks| !tasks.is_empty())
        {
            return Err(Error::internal(
                "should not generate replication task when close transaction as passive",
            ));
        }
        Ok(())
    }

    /// Gives back the flow control slots of activities that no longer run.
    fn generate_release_limiter_task(&mut self) {
        let mut limiters = self.pending.released_limiters().to_vec();
        if self.execution_state.state() == State::Completed && self.state_in_db != State::Completed
        {
            for ai in self.pending.activities().items().values() {
                let held = ai.limiters.iter().filter(|limiter| needs_release(limiter));
                limiters.extend(held.cloned());
            }
        }
        if !limiters.is_empty() {
            self.add_task(self.new_task(time::ZERO, TaskKind::ReleaseLimiter { limiters }));
        }
    }

    /// Resets the workflow if a worker with a binary that is now marked as bad worked on it.
    fn generate_reset_task(&mut self) -> Result<()> {
        let points = self.execution_info.auto_reset_points.as_ref();
        if points.is_none_or(|points| points.points.is_empty()) {
            return Ok(());
        }
        let id = self.execution_info.namespace_id.clone();
        let namespace = self
            .look_up_namespace(NamespaceKey::Id(id.clone()))?
            .cloned()
            .ok_or_else(|| temporal_common::error::ServiceError::namespace_not_found(&id))?;
        if self.auto_reset_point(&namespace).is_some() {
            let version = self.current_version();
            self.add_task(self.new_task(time::ZERO, TaskKind::ResetWorkflow { version }));
            tracing::info!(workflow = %self.workflow_key(), "Auto-Reset task is scheduled");
        }
        Ok(())
    }

    /// Keeps only the visibility task that covers the others, in the place of the last one.
    fn collapse_visibility_tasks(&mut self) {
        let Some(tasks) = self.insert_tasks.get_mut(&Category::VISIBILITY) else {
            return;
        };
        let rank = |task: &Task| match task.task_type() {
            kind @ (TaskType::VisibilityStartExecution
            | TaskType::VisibilityUpsertExecution
            | TaskType::VisibilityCloseExecution
            | TaskType::VisibilityDeleteExecution) => Some(kind as i32),
            // Tasks of CHASM components.
            _ => None,
        };
        let Some(last) = tasks.iter().rposition(|task| rank(task).is_some()) else {
            return;
        };
        // The last one of the highest type.
        let keep = tasks.iter().max_by_key(|task| rank(task)).cloned();
        let old = std::mem::take(tasks);
        for (index, task) in old.into_iter().enumerate() {
            if rank(&task).is_none() {
                tasks.push(task);
            } else if index == last {
                tasks.extend(keep.clone());
            }
        }
    }

    fn generate_replication_tasks(
        &mut self,
        events: &[WorkflowEvents],
        clear_buffered_events: bool,
    ) -> Result<()> {
        if self.namespace.cluster_names().len() <= 1 {
            return Ok(());
        }
        let mut tasks = Vec::new();
        if self.settings.replication_multiple_batches {
            tasks.extend(self.history_replication_task(events)?);
        } else {
            for batch in events {
                tasks.extend(self.history_replication_task(std::slice::from_ref(batch))?);
            }
        }
        tasks.extend(self.sync_activity_tasks());
        if self.needs_machine_replication(events, clear_buffered_events) {
            let kind = TaskKind::SyncHsm {
                priority: TaskPriority::Unspecified,
                target_clusters: Vec::new(),
            };
            tasks.push(self.new_task(time::ZERO, kind));
        }
        if self.transition_history_enabled {
            // Replaces the others, which are for clusters that do not support it.
            let task = self.sync_versioned_transition_task(events, tasks)?;
            tasks = task.into_iter().collect();
        }
        if !tasks.is_empty() {
            let category = self.insert_tasks.entry(Category::REPLICATION);
            category.or_default().extend(tasks);
        }
        Ok(())
    }

    fn history_replication_task(&self, batches: &[WorkflowEvents]) -> Result<Option<Task>> {
        let mut events = batches.iter().flat_map(|batch| &batch.events);
        let Some(first) = events.next() else {
            return Ok(None);
        };
        let last = events.next_back().unwrap_or(first);
        let version = first.version;
        for batch in batches {
            let ends = [batch.events.first(), batch.events.last()];
            if ends.into_iter().flatten().any(|e| e.version != version) {
                return Err(Error::internal(
                    "TaskGeneratorImpl encountered contradicting versions",
                ));
            }
        }
        let kind = TaskKind::HistoryReplication(HistoryReplication {
            first_event_id: first.event_id,
            next_event_id: last.event_id + 1,
            version,
            new_run_id: String::new(),
            priority: TaskPriority::Unspecified,
            target_clusters: Vec::new(),
            branch_token: Default::default(),
            new_run_branch_token: Default::default(),
        });
        Ok(Some(self.new_task(time::ZERO, kind)))
    }

    /// For activities that changed without an event.
    fn sync_activity_tasks(&self) -> Vec<Task> {
        let activities = self.pending.activities().items();
        let is_removed = self.is_transition_history_removed();
        let changed = self.pending.sync_activities();
        activities
            .iter()
            .filter(|(id, _)| is_removed || changed.contains(*id))
            .map(|(id, ai)| {
                let kind = TaskKind::SyncActivity {
                    version: ai.version,
                    scheduled_event_id: *id,
                    priority: TaskPriority::Unspecified,
                    target_clusters: Vec::new(),
                };
                self.new_task(self.now(), kind)
            })
            .collect()
    }

    /// `None` if the state did not change for other clusters.
    fn sync_versioned_transition_task(
        &self,
        events: &[WorkflowEvents],
        task_equivalents: Vec<Task>,
    ) -> Result<Option<Task>> {
        let history = self.current_version_history()?;
        let Some(transition) = self.new_transition() else {
            return Ok(None);
        };
        let mut all = events.iter().flat_map(|batch| &batch.events);
        let first = all.next();
        let last = all.next_back().or(first);
        let task = SyncVersionedTransition {
            archetype_id: workflow_archetype_id(),
            priority: TaskPriority::High,
            target_clusters: Vec::new(),
            versioned_transition: Some(transition),
            first_event_version: first.map_or(EMPTY_VERSION, |event| event.version),
            first_event_id: first.map_or(EMPTY_EVENT_ID, |event| event.event_id),
            next_event_id: last.map_or(EMPTY_EVENT_ID, |event| event.event_id + 1),
            last_version_history_item: match first {
                Some(_) => None,
                None => history.items.last().copied(),
            },
            current_version_history: Some(VersionHistory {
                items: history.items.clone(),
                ..Default::default()
            }),
            new_run_id: String::new(),
            is_first_task: self.db_record_version == 1,
            is_force_replication: false,
            task_equivalents,
        };
        let kind = TaskKind::SyncVersionedTransition(Box::new(task));
        Ok(Some(self.new_task(self.now(), kind)))
    }
}
