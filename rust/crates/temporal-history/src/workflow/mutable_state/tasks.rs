//! Generation of tasks (`task_generator.go`).

use temporal_proto::temporal::api::enums::v1::{ContinueAsNewInitiator, TimeoutType};
use temporal_proto::temporal::api::history::v1::{
    HistoryEvent, WorkflowExecutionStartedEventAttributes,
};
use temporal_proto::temporal::server::api::enums::v1::{WorkflowBackoffType, WorkflowTaskType};

use super::sticky::speculative_schedule_to_start_timeout;
use super::{MutableState, WorkflowTask};
use crate::error::{Error, Result};
use crate::history_builder::EventAttributes;
use crate::tasks::{
    CancelHandle, Category, CategoryType, Key, Task, TaskKind, WorkflowTaskTimeout,
};
use crate::time::{self, Duration, Time, from_proto_duration, time_value};
use crate::workflow::activity::timer_task_status;

/// Tasks further in the future are dropped.
const MAX_SCHEDULED_TASK_DURATION: Duration = Duration::from_hours(24 * 365 * 99);

impl MutableState {
    /// The tasks to write with the current transaction.
    pub fn insert_tasks(&self) -> &std::collections::BTreeMap<Category, Vec<Task>> {
        &self.insert_tasks
    }

    /// The tasks to delete after the current transaction. It does not matter if that fails.
    pub fn best_effort_delete_tasks(&self) -> &std::collections::BTreeMap<Category, Vec<Key>> {
        &self.best_effort_delete_tasks
    }

    pub fn add_task(&mut self, mut task: Task) {
        let category = task.category();
        if category.category_type == CategoryType::Scheduled
            && time::sub(task.visibility_time, self.now()) > MAX_SCHEDULED_TASK_DURATION
        {
            tracing::info!(?task, "Dropped long duration scheduled task.");
            return;
        }
        if category.category_type == CategoryType::Scheduled && self.skipped() != Duration::ZERO {
            task.visibility_time = time::add(task.visibility_time, -self.skipped());
        }
        self.insert_tasks.entry(category).or_default().push(task);
    }

    pub(super) fn new_task(&self, visibility_time: Time, kind: TaskKind) -> Task {
        Task::new(self.workflow_key(), visibility_time, kind)
    }

    /// Takes over the keys that the shard assigned to the tasks when it wrote them. The timeouts of
    /// a workflow task are deleted by key when the workflow task ends.
    pub fn record_task_keys(&mut self, tasks: &[Task]) {
        let known = [
            &mut self.schedule_to_start_timeout_task,
            &mut self.start_to_close_timeout_task,
        ];
        for known in known.into_iter().flatten() {
            if let Some(task) = tasks.iter().find(|task| is_same_timeout(task, known)) {
                known.visibility_time = task.visibility_time;
                known.task_id = task.task_id;
            }
        }
    }

    // Start of a run

    /// Returns the new `workflow_execution_timer_task_status`.
    pub(super) fn generate_workflow_start_tasks(&mut self, start_version: i64) -> i32 {
        let info = &self.execution_info;
        let mut status = info.workflow_execution_timer_task_status;
        if !self.is_running() {
            return status;
        }
        let enabled = self.settings.enable_workflow_execution_timeout_timer;
        if !enabled {
            status = timer_task_status::NONE;
        }
        // The first run has a run timeout instead, because most workflows have only one run.
        let is_first_run = info.first_execution_run_id == self.execution_state.run_id;
        let execution_expiration = time_value(info.workflow_execution_expiration_time.as_ref());
        let run_expiration = time_value(info.workflow_run_expiration_time.as_ref());
        if enabled
            && !is_first_run
            && !time::is_zero(execution_expiration)
            && status == timer_task_status::NONE
        {
            self.add_execution_timeout(execution_expiration);
            status = WORKFLOW_EXECUTION_TIMER_CREATED;
        }
        if !time::is_zero(run_expiration)
            && (status == timer_task_status::NONE || run_expiration < execution_expiration)
        {
            let version = start_version;
            let kind = TaskKind::WorkflowRunTimeout { version };
            self.add_task(self.new_task(run_expiration, kind));
        }
        status
    }

    fn add_execution_timeout(&mut self, expiration: Time) {
        let first_run_id = self.execution_info.first_execution_run_id.clone();
        let kind = TaskKind::WorkflowExecutionTimeout { first_run_id };
        let mut task = self.new_task(expiration, kind);
        task.workflow_key.run_id.clear();
        self.add_task(task);
    }

    // A chain timer targets the current run. Its old physical deadline is
    // stale after a skip, even if the logical expiration did not change.
    pub(super) fn refresh_skipped_execution_timeout(&mut self) {
        let info = &self.execution_info;
        let expiration = time_value(info.workflow_execution_expiration_time.as_ref());
        if info.workflow_execution_timer_task_status == WORKFLOW_EXECUTION_TIMER_CREATED
            && !time::is_zero(expiration)
        {
            self.add_execution_timeout(expiration);
        }
    }

    pub(super) fn generate_record_workflow_started_tasks(&mut self, start_version: i64) {
        let version = start_version;
        self.add_task(self.new_task(time::ZERO, TaskKind::StartVisibility { version }));
    }

    /// For a run whose first workflow task starts later.
    pub(super) fn generate_delayed_workflow_tasks(
        &mut self,
        start_event: &HistoryEvent,
    ) -> Result<()> {
        let attributes = WorkflowExecutionStartedEventAttributes::of(start_event)?;
        let backoff = from_proto_duration(attributes.first_workflow_task_backoff.as_ref());
        let start_time = time_value(start_event.event_time.as_ref());
        let backoff_type = match attributes.initiator() {
            ContinueAsNewInitiator::Retry => WorkflowBackoffType::Retry,
            ContinueAsNewInitiator::CronSchedule | ContinueAsNewInitiator::Workflow => {
                WorkflowBackoffType::Cron
            }
            ContinueAsNewInitiator::Unspecified => WorkflowBackoffType::DelayStart,
        };
        let kind = TaskKind::WorkflowBackoff {
            version: start_event.version,
            backoff_type,
        };
        self.add_task(self.new_task(time::add(start_time, backoff), kind));
        Ok(())
    }

    // Workflow tasks

    fn pending_workflow_task_by_id(&self, scheduled_event_id: i64) -> Result<WorkflowTask> {
        self.workflow_task_by_id(scheduled_event_id).ok_or_else(|| {
            Error::internal(format!(
                "it could be a bug, cannot get pending workflow task: {scheduled_event_id}"
            ))
        })
    }

    fn workflow_task_timeout(
        &self,
        workflow_task: &WorkflowTask,
        timeout_type: TimeoutType,
        time: Time,
    ) -> Task {
        let timeout = WorkflowTaskTimeout {
            event_id: workflow_task.scheduled_event_id,
            schedule_attempt: workflow_task.attempt,
            timeout_type,
            version: workflow_task.version,
            stamp: workflow_task.stamp,
            in_memory: workflow_task.kind == WorkflowTaskType::Speculative,
            cancel: CancelHandle::default(),
        };
        self.new_task(time, TaskKind::WorkflowTaskTimeout(timeout))
    }

    /// How long the workflow task may wait on the sticky queue, or `None` on other queues.
    fn sticky_timeout(&self, workflow_task: &WorkflowTask) -> Option<Duration> {
        if !self.is_sticky_task_queue_set() || !self.session_worker_queue().is_empty() {
            return None;
        }
        let queue = workflow_task.task_queue.as_ref();
        let name = queue.map_or("", |queue| &queue.name);
        let (_, timeout) = self.task_queue_schedule_to_start_timeout(name);
        Some(from_proto_duration(timeout.as_ref()))
    }

    pub(super) fn generate_schedule_workflow_task_tasks(
        &mut self,
        scheduled_event_id: i64,
    ) -> Result<()> {
        let workflow_task = self.pending_workflow_task_by_id(scheduled_event_id)?;
        if workflow_task.kind == WorkflowTaskType::Speculative {
            return Err(Error::internal(format!(
                "it could be a bug, GenerateScheduleSpeculativeWorkflowTaskTasks must be called \
                 for speculative workflow task: {scheduled_event_id}"
            )));
        }
        if let Some(timeout) = self.sticky_timeout(&workflow_task) {
            let time = time::add(workflow_task.scheduled_time, timeout);
            let task =
                self.workflow_task_timeout(&workflow_task, TimeoutType::ScheduleToStart, time);
            self.schedule_to_start_timeout_task = Some(task.clone());
            self.add_task(task);
        }
        let kind = TaskKind::Workflow {
            task_queue: workflow_task.task_queue.unwrap_or_default().name,
            scheduled_event_id: workflow_task.scheduled_event_id,
            version: workflow_task.version,
            stamp: workflow_task.stamp,
        };
        self.add_task(self.new_task(time::ZERO, kind));
        Ok(())
    }

    /// Also for a workflow task that was speculative until now. Matching has it already, so there
    /// is only a timeout and no transfer task.
    pub(super) fn generate_schedule_speculative_workflow_task_tasks(
        &mut self,
        workflow_task: &WorkflowTask,
    ) -> Result<()> {
        let timeout = self.sticky_timeout(workflow_task);
        let timeout = timeout.unwrap_or_else(speculative_schedule_to_start_timeout);
        let time = time::add(workflow_task.scheduled_time, timeout);
        let task = self.workflow_task_timeout(workflow_task, TimeoutType::ScheduleToStart, time);
        if workflow_task.kind == WorkflowTaskType::Speculative {
            return self.set_speculative_timeout_task(task);
        }
        self.schedule_to_start_timeout_task = Some(task.clone());
        self.add_task(task);
        Ok(())
    }

    pub(super) fn generate_start_workflow_task_tasks(
        &mut self,
        scheduled_event_id: i64,
    ) -> Result<()> {
        let workflow_task = self.pending_workflow_task_by_id(scheduled_event_id)?;
        let time = time::add(workflow_task.started_time, workflow_task.timeout);
        let task = self.workflow_task_timeout(&workflow_task, TimeoutType::StartToClose, time);
        if workflow_task.kind == WorkflowTaskType::Speculative {
            return self.set_speculative_timeout_task(task);
        }
        self.start_to_close_timeout_task = Some(task.clone());
        self.add_task(task);
        Ok(())
    }

    fn set_speculative_timeout_task(&mut self, mut task: Task) -> Result<()> {
        let ids = self.shard.generate_task_ids(1)?;
        let id = ids.first().copied();
        task.task_id = id.ok_or_else(|| Error::internal("the shard generated no task ID"))?;
        self.speculative_timeout_task = Some(task.clone());
        self.shard.add_speculative_workflow_task_timeout_task(task)
    }

    /// Whether a timeout from the memory queue belongs to the current speculative workflow task.
    pub fn is_speculative_timeout_task(&self, task: &Task) -> bool {
        let current = self.speculative_timeout_task.as_ref();
        current.is_some_and(|current| is_same_timeout(task, current))
    }

    pub fn remove_speculative_timeout_task(&mut self) {
        let task = self.speculative_timeout_task.take();
        if let Some(TaskKind::WorkflowTaskTimeout(timeout)) = task.map(|task| task.kind) {
            timeout.cancel.cancel();
        }
    }

    // Others

    pub(crate) fn generate_activity_tasks(&mut self, scheduled_event_id: i64) -> Result<()> {
        let ai = self.pending.activity(scheduled_event_id).ok_or_else(|| {
            Error::internal(format!(
                "it could be a bug, cannot get pending activity: {scheduled_event_id}"
            ))
        })?;
        let kind = TaskKind::Activity {
            task_queue: ai.task_queue.clone(),
            scheduled_event_id: ai.scheduled_event_id,
            version: ai.version,
            stamp: ai.stamp,
        };
        self.add_task(self.new_task(time::ZERO, kind));
        Ok(())
    }

    pub(super) fn generate_upsert_visibility_task(&mut self) {
        self.add_task(self.new_task(time::ZERO, TaskKind::UpsertVisibility));
    }
}

/// `TimerTaskStatusCreated` as the value of `workflow_execution_timer_task_status`.
const WORKFLOW_EXECUTION_TIMER_CREATED: i32 = 1;

fn is_same_timeout(a: &Task, b: &Task) -> bool {
    match (&a.kind, &b.kind) {
        (TaskKind::WorkflowTaskTimeout(a), TaskKind::WorkflowTaskTimeout(b)) => {
            a.cancel.is_same(&b.cancel)
        }
        _ => false,
    }
}
