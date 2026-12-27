//! The end of a run, and requests to cancel it.

use std::collections::BTreeMap;

use prost::Message as _;
use temporal_proto::temporal::api::common::v1::{Link, Payloads};
use temporal_proto::temporal::api::enums::v1::{
    ArchivalState, RetryState, WorkflowExecutionStatus as Status, WorkflowTaskFailedCause,
};
use temporal_proto::temporal::api::history::v1::history_event::Attributes;
use temporal_proto::temporal::api::history::v1::{
    HistoryEvent, WorkflowExecutionCancelRequestedEventAttributes,
    WorkflowExecutionCanceledEventAttributes, WorkflowExecutionCompletedEventAttributes,
    WorkflowExecutionFailedEventAttributes, WorkflowExecutionTerminatedEventAttributes,
    WorkflowExecutionTimedOutEventAttributes,
};
use temporal_proto::temporal::api::worker::v1::{
    CancelActivityCommand, WorkerCommand, worker_command,
};
use temporal_proto::temporal::server::api::enums::v1::{
    WorkflowExecutionState as State, WorkflowTaskType,
};
use temporal_proto::temporal::server::api::historyservice::v1::RequestCancelWorkflowExecutionRequest;
use temporal_proto::temporal::server::api::persistence::v1::ActivityInfo;
use temporal_proto::temporal::server::api::token::v1::Task as TaskToken;

use super::{MutableState, StickyClearReason, WorkflowTask, WorkflowTaskFailure, invalid_action};
use crate::error::{Error, NamespaceKey, Result};
use crate::history_builder::EventAttributes;
use crate::tasks::{DeleteStage, Task, TaskKind};
use crate::time::{self, Duration, Time, time_value};

const COMPLETED: &str = "add-workflow-completed--event";
const FAILED: &str = "add-workflow-failed-event";
const TIMED_OUT: &str = "add-workflow-timeout-event";
const TERMINATED: &str = "add-workflow-terminated-event";
const CANCELED: &str = "add-workflow-canceled-event";
const CANCEL_REQUESTED: &str = "add-workflow-cancel-requested-event";

const HISTORY_SERVICE_IDENTITY: &str = "history-service";
/// Retention of runs whose namespace no longer exists.
const DEFAULT_RETENTION: Duration = Duration::from_hours(24);

impl MutableState {
    // Closing the run
    //
    // These methods need the current entry of the run's own namespace, see `retention`.

    pub fn add_workflow_execution_completed(
        &mut self,
        attributes: WorkflowExecutionCompletedEventAttributes,
    ) -> Result<HistoryEvent> {
        self.close(COMPLETED, attributes, Vec::new(), false)
    }

    pub fn add_workflow_execution_failed(
        &mut self,
        attributes: WorkflowExecutionFailedEventAttributes,
    ) -> Result<HistoryEvent> {
        self.close(FAILED, attributes, Vec::new(), false)
    }

    pub fn add_workflow_execution_timed_out(
        &mut self,
        attributes: WorkflowExecutionTimedOutEventAttributes,
    ) -> Result<HistoryEvent> {
        self.close(TIMED_OUT, attributes, Vec::new(), false)
    }

    pub fn add_workflow_execution_canceled(
        &mut self,
        attributes: WorkflowExecutionCanceledEventAttributes,
    ) -> Result<HistoryEvent> {
        self.close(CANCELED, attributes, Vec::new(), false)
    }

    pub fn add_workflow_execution_terminated(
        &mut self,
        attributes: WorkflowExecutionTerminatedEventAttributes,
        links: Vec<Link>,
        delete_after_terminate: bool,
    ) -> Result<HistoryEvent> {
        self.close(TERMINATED, attributes, links, delete_after_terminate)
    }

    fn close(
        &mut self,
        action: &str,
        attributes: impl EventAttributes,
        links: Vec<Link>,
        delete_after_close: bool,
    ) -> Result<HistoryEvent> {
        self.check_mutability(action)?;
        let mut event = self.history.create(attributes, self.now());
        event.links = links;
        let (event, batch_id) = self.history.add(event);
        self.apply_workflow_execution_closed(batch_id, &event)?;
        self.schedule_update_callbacks(None)?;
        let close_time = time_value(event.event_time.as_ref());
        self.generate_workflow_close_tasks(close_time, delete_after_close, false)?;
        Ok(event)
    }

    /// Applies any event that ends a run. `batch_id` is the ID of the first event of its batch.
    pub fn apply_workflow_execution_closed(
        &mut self,
        batch_id: i64,
        event: &HistoryEvent,
    ) -> Result<()> {
        // Completion callbacks need the state machine frameworks. Runs that have any are refused.
        let (status, new_run_id) = match &event.attributes {
            Some(Attributes::WorkflowExecutionCompletedEventAttributes(a)) => {
                (Status::Completed, a.new_execution_run_id.as_str())
            }
            Some(Attributes::WorkflowExecutionFailedEventAttributes(a)) => {
                (Status::Failed, a.new_execution_run_id.as_str())
            }
            Some(Attributes::WorkflowExecutionTimedOutEventAttributes(a)) => {
                (Status::TimedOut, a.new_execution_run_id.as_str())
            }
            Some(Attributes::WorkflowExecutionContinuedAsNewEventAttributes(a)) => {
                (Status::ContinuedAsNew, a.new_execution_run_id.as_str())
            }
            Some(Attributes::WorkflowExecutionCanceledEventAttributes(_)) => (Status::Canceled, ""),
            Some(Attributes::WorkflowExecutionTerminatedEventAttributes(_)) => {
                (Status::Terminated, "")
            }
            _ => {
                return Err(Error::internal(format!(
                    "history event {} does not close a workflow",
                    event.event_id
                )));
            }
        };
        self.update_state_status(State::Completed, status)?;
        let info = &mut *self.execution_info;
        info.completion_event_batch_id = batch_id;
        info.new_execution_run_id = new_run_id.to_owned();
        info.close_time = event.event_time;
        self.clear_sticky_task_queue(StickyClearReason::WorkflowClose);
        self.cache_event(event);
        Ok(())
    }

    // Requests to cancel the run

    pub fn add_workflow_execution_cancel_requested(
        &mut self,
        request: RequestCancelWorkflowExecutionRequest,
    ) -> Result<HistoryEvent> {
        self.check_mutability(CANCEL_REQUESTED)?;
        if self.execution_info.cancel_requested {
            return Err(invalid_action(CANCEL_REQUESTED));
        }
        let cancel = request.cancel_request.unwrap_or_default();
        let attributes = WorkflowExecutionCancelRequestedEventAttributes {
            cause: cancel.reason,
            external_initiated_event_id: request.external_initiated_event_id,
            external_workflow_execution: request.external_workflow_execution,
            identity: cancel.identity,
        };
        let mut event = self.history.create(attributes, self.now());
        event.links = cancel.links;
        let (event, _) = self.history.add(event);
        self.apply_workflow_execution_cancel_requested();
        self.execution_info.cancel_request_id = cancel.request_id;
        Ok(event)
    }

    pub fn apply_workflow_execution_cancel_requested(&mut self) {
        self.execution_info.cancel_requested = true;
    }

    // Functions of `util.go`

    /// Fails the workflow task on behalf of the server.
    pub(crate) fn force_fail_workflow_task(
        &mut self,
        mut task: WorkflowTask,
        cause: WorkflowTaskFailedCause,
    ) -> Result<()> {
        let failure = WorkflowTaskFailure {
            cause,
            identity: HISTORY_SERVICE_IDENTITY.to_owned(),
            ..Default::default()
        };
        self.add_workflow_task_failed(&mut task, failure)?;
        self.flush_buffered_events();
        Ok(())
    }

    fn fail_started_workflow_task_for_close(&mut self) -> Result<()> {
        match self.started_workflow_task() {
            Some(task) => {
                self.force_fail_workflow_task(task, WorkflowTaskFailedCause::ForceCloseCommand)
            }
            None => Ok(()),
        }
    }

    /// Schedules a workflow task unless there is one already or the workflow is paused.
    pub fn schedule_workflow_task(&mut self) -> Result<()> {
        if self.has_pending_workflow_task() || self.is_paused() {
            return Ok(());
        }
        self.add_workflow_task_scheduled(false, WorkflowTaskType::Normal)
            .map(drop)
            .map_err(|error| {
                tracing::error!(%error, "cannot schedule a workflow task");
                Error::internal("Failed to add workflow task scheduled event.")
            })
    }

    /// Unlike [`Self::add_workflow_execution_timed_out`], also ends a started workflow task.
    pub fn time_out_workflow(
        &mut self,
        retry_state: RetryState,
        new_execution_run_id: String,
    ) -> Result<()> {
        self.fail_started_workflow_task_for_close()?;
        if retry_state == RetryState::InProgress && !new_execution_run_id.is_empty() {
            // Validate the standby tree while still running. Only the successor
            // may schedule the inherited callback on terminal close.
            self.prepare_callback_workflow_task()?;
        }
        self.add_workflow_execution_timed_out(WorkflowExecutionTimedOutEventAttributes {
            retry_state: retry_state as i32,
            new_execution_run_id,
        })?;
        if self.execution_info.new_execution_run_id.is_empty() {
            self.prepare_callback_workflow_task()?;
        }
        Ok(())
    }

    /// Unlike [`Self::add_workflow_execution_terminated`], also ends a started workflow task.
    pub fn terminate_workflow(
        &mut self,
        reason: &str,
        details: Option<Payloads>,
        identity: &str,
        delete_after_terminate: bool,
        links: Vec<Link>,
    ) -> Result<()> {
        self.fail_started_workflow_task_for_close()?;
        let attributes = WorkflowExecutionTerminatedEventAttributes {
            reason: reason.to_owned(),
            details,
            identity: identity.to_owned(),
        };
        self.add_workflow_execution_terminated(attributes, links, delete_after_terminate)?;
        Ok(())
    }

    // Tasks

    pub(super) fn generate_workflow_close_tasks(
        &mut self,
        close_time: Time,
        delete_after_close: bool,
        skip_parent_verification: bool,
    ) -> Result<()> {
        let version = self.close_version()?;
        // Go adds the deletion of the history before the other tasks.
        let mut archival_time = None;
        if !delete_after_close {
            let retention = self.retention()?;
            if self.is_archival_enabled() {
                let delay = self.full_jitter(self.settings.archival_processor_archive_delay);
                archival_time = Some(time::add(close_time, delay.min(retention)));
            } else {
                let task = self.delete_history_event_task(close_time, retention)?;
                self.add_task(task);
            }
        }
        let kind = TaskKind::CloseExecution {
            version,
            skip_parent_verification,
            delete_after_close,
            delete_stage: DeleteStage::default(),
        };
        self.add_task(self.new_task(time::ZERO, kind));
        if !delete_after_close {
            self.add_task(self.new_task(time::ZERO, TaskKind::CloseVisibility { version }));
        }
        if let Some(time) = archival_time {
            self.add_task(self.new_task(time, TaskKind::ArchiveExecution { version }));
        }
        self.generate_activity_cancel_commands();
        Ok(())
    }

    pub(crate) fn delete_history_event_task(
        &self,
        close_time: Time,
        retention: Duration,
    ) -> Result<Task> {
        let jitter = self.full_jitter(self.settings.retention_timer_jitter_duration);
        let delete_time = time::add(time::add(close_time, retention), jitter);
        let kind = TaskKind::DeleteHistoryEvent {
            version: self.close_version()?,
            branch_token: self.current_version_history()?.branch_token.clone(),
            archetype_id: self.root_archetype(),
            stage: DeleteStage::default(),
        };
        Ok(self.new_task(delete_time, kind))
    }

    /// How long to keep the closed run. The default is only for a namespace that certainly does not
    /// exist: with a wrong retention, history would be deleted too early.
    pub(crate) fn retention(&self) -> Result<Duration> {
        let key = NamespaceKey::Id(self.execution_info.namespace_id.clone());
        let namespace = self.look_up_namespace(key)?;
        Ok(namespace.map_or(DEFAULT_RETENTION, |namespace| namespace.retention()))
    }

    pub(crate) fn is_archival_enabled(&self) -> bool {
        let namespace = &self.namespace;
        let settings = &self.settings;
        (settings.history_archival_configured
            && namespace.history_archival().state == ArchivalState::Enabled)
            || (settings.visibility_archival_configured
                && namespace.visibility_archival().state == ArchivalState::Enabled)
    }

    fn full_jitter(&self, max: Duration) -> Duration {
        Duration::from_nanos((max.as_nanos() as f64 * self.shard.random()) as i64)
    }

    /// Asks the workers of the activities that still run to cancel them.
    fn generate_activity_cancel_commands(&mut self) {
        if !self.settings.enable_cancel_activity_worker_command {
            return;
        }
        let shard = &self.shard;
        let active_cluster = shard
            .cluster_name_for_failover_version(self.namespace.is_global(), self.current_version());
        if active_cluster != shard.current_cluster_name() {
            return;
        }
        let mut commands_by_queue = BTreeMap::<String, Vec<WorkerCommand>>::new();
        for ai in self.pending.activities().items().values() {
            if let Some((control_queue, command)) = self.cancel_activity_command(ai) {
                commands_by_queue
                    .entry(control_queue)
                    .or_default()
                    .push(command);
            }
        }
        self.add_worker_commands(commands_by_queue);
    }

    /// The command that asks the worker of the activity to cancel it, with the control queue of
    /// the worker. Workers of older versions have no control queue. Without a clock, the activity
    /// does not run now.
    pub(crate) fn cancel_activity_command(
        &self,
        ai: &ActivityInfo,
    ) -> Option<(String, WorkerCommand)> {
        if ai.worker_control_task_queue.is_empty() || ai.started_clock.is_none() {
            return None;
        }
        let token = TaskToken {
            namespace_id: self.namespace.id().to_owned(),
            workflow_id: self.execution_info.workflow_id.clone(),
            run_id: self.execution_state.run_id.clone(),
            scheduled_event_id: ai.scheduled_event_id,
            attempt: ai.attempt,
            activity_id: ai.activity_id.clone(),
            activity_type: ai
                .activity_type
                .as_ref()
                .map(|activity_type| activity_type.name.clone())
                .unwrap_or_default(),
            clock: ai.started_clock,
            version: ai.version,
            start_version: ai.start_version,
            ..Default::default()
        };
        let cancel = CancelActivityCommand {
            task_token: token.encode_to_vec().into(),
        };
        let command = WorkerCommand {
            r#type: Some(worker_command::Type::CancelActivity(cancel)),
        };
        Some((ai.worker_control_task_queue.clone(), command))
    }

    /// Adds a task for each control queue.
    pub(crate) fn add_worker_commands(
        &mut self,
        commands_by_queue: BTreeMap<String, Vec<WorkerCommand>>,
    ) {
        if !self.settings.enable_cancel_activity_worker_command {
            return;
        }
        for (control_task_queue, commands) in commands_by_queue {
            let kind = TaskKind::WorkerCommands {
                commands,
                control_task_queue,
            };
            self.add_task(self.new_task(time::ZERO, kind));
        }
    }
}
