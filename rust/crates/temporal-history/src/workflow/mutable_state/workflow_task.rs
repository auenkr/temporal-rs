//! State machine of the workflow task (`workflow_task_state_machine.go`).
//!
//! A run has at most one workflow task. A normal one has its scheduled and started event in the
//! history. A *transient* one is a retry (attempt above 1) and a *speculative* one only delivers
//! updates; their events are written when the task ends, or never.

use temporal_common::backoff::Exponential;
use temporal_common::tqid::Partition;
use temporal_proto::temporal::api::common::v1::WorkerVersionStamp;
use temporal_proto::temporal::api::deployment::v1::{Deployment, WorkerDeploymentVersion};
use temporal_proto::temporal::api::enums::v1::{
    SuggestContinueAsNewReason, TaskQueueKind, TaskQueueType, TimeoutType, VersioningBehavior,
    WorkflowExecutionStatus as Status, WorkflowTaskFailedCause,
};
use temporal_proto::temporal::api::failure::v1::Failure;
use temporal_proto::temporal::api::history::v1::{
    HistoryEvent, WorkflowExecutionStartedEventAttributes, WorkflowTaskCompletedEventAttributes,
    WorkflowTaskFailedEventAttributes, WorkflowTaskScheduledEventAttributes,
    WorkflowTaskStartedEventAttributes, WorkflowTaskTimedOutEventAttributes,
};
use temporal_proto::temporal::api::session::v1::SessionInfo;
use temporal_proto::temporal::api::taskqueue::v1::TaskQueue;
use temporal_proto::temporal::api::workflow::v1::versioning_override::Override;
use temporal_proto::temporal::api::workflowservice::v1::RespondWorkflowTaskCompletedRequest;
use temporal_proto::temporal::server::api::clock::v1::VectorClock;
use temporal_proto::temporal::server::api::enums::v1::{
    WorkflowExecutionState as State, WorkflowTaskType,
};
use temporal_proto::temporal::server::api::history::v1::TransientWorkflowTaskInfo;
use temporal_proto::temporal::server::api::persistence::v1::{
    LastNotifiedTargetVersion, WorkflowExecutionInfo,
};
use temporal_proto::temporal::server::api::persistence::v1::workflow_execution_info::LastWorkflowTaskFailure;
use temporal_proto::temporal::server::api::taskqueue::v1::BuildIdRedirectInfo;
use temporal_worker_versioning::{capabilities, version};

use super::versioning::RescheduleReason;
use super::{EMPTY_UUID, MutableState, StickyClearReason, invalid_action};
use crate::constants::{EMPTY_EVENT_ID, EMPTY_VERSION};
use crate::error::{Error, Result};
use crate::history_builder::EventAttributes;
use crate::tasks::Category;
use crate::time::{
    self, Duration, Time, from_proto_duration, from_proto_timestamp, to_proto_duration,
    to_proto_timestamp,
};

/// Attempts after which the start-to-close timeout grows.
const RETRY_BACKOFF_MIN_ATTEMPTS: i32 = 3;
const RETRY_INITIAL_INTERVAL: Duration = Duration::from_secs(5);
/// Timers that fire later than this after their start are not worth deleting.
const MAX_TIMEOUT_TO_DELETE: Duration = Duration::from_secs(120);

const SCHEDULED: &str = "add-workflowtask-scheduled-event";
const STARTED: &str = "add-workflowtask-started-event";
const COMPLETED: &str = "add-workflowtask-completed-event";
const TIMED_OUT: &str = "add-workflowtask-timedout-event";
const FAILED: &str = "add-workflowtask-failed-event";

/// The workflow task in the execution info. Times can be [`time::ZERO`] or [`time::EPOCH`] if they
/// are not set, as in Go.
#[derive(Clone, Debug, PartialEq)]
pub struct WorkflowTask {
    pub version: i64,
    pub scheduled_event_id: i64,
    pub started_event_id: i64,
    pub request_id: String,
    /// Start-to-close timeout.
    pub timeout: Duration,
    pub attempt: i32,
    /// Unlike `attempt`, not reset when events arrive between the attempts.
    pub attempts_since_last_success: i32,
    pub scheduled_time: Time,
    pub started_time: Time,
    pub started_clock: Option<VectorClock>,
    pub worker_control_queue: String,
    pub task_queue: Option<TaskQueue>,
    /// When the first of a series of heartbeating workflow tasks was scheduled.
    pub original_scheduled_time: Time,
    pub kind: WorkflowTaskType,
    pub suggest_continue_as_new: bool,
    pub suggest_continue_as_new_reasons: Vec<i32>,
    pub history_size_bytes: i64,
    pub build_id: String,
    pub build_id_redirect_counter: i64,
    pub stamp: i32,
}

impl WorkflowTask {
    /// The workflow task in the execution info.
    pub(super) fn from_info(info: &WorkflowExecutionInfo, task_queue: Option<TaskQueue>) -> Self {
        Self {
            version: info.workflow_task_version,
            scheduled_event_id: info.workflow_task_scheduled_event_id,
            started_event_id: info.workflow_task_started_event_id,
            request_id: info.workflow_task_request_id.clone(),
            timeout: from_proto_duration(info.workflow_task_timeout.as_ref()),
            attempt: info.workflow_task_attempt,
            attempts_since_last_success: info.workflow_task_attempts_since_last_success,
            scheduled_time: from_proto_timestamp(info.workflow_task_scheduled_time.as_ref()),
            started_time: from_proto_timestamp(info.workflow_task_started_time.as_ref()),
            started_clock: info.workflow_task_started_clock,
            worker_control_queue: info.workflow_task_worker_control_queue.clone(),
            task_queue,
            original_scheduled_time: from_proto_timestamp(
                info.workflow_task_original_scheduled_time.as_ref(),
            ),
            kind: info.workflow_task_type(),
            suggest_continue_as_new: info.workflow_task_suggest_continue_as_new,
            suggest_continue_as_new_reasons: info
                .workflow_task_suggest_continue_as_new_reasons
                .clone(),
            history_size_bytes: info.workflow_task_history_size_bytes,
            build_id: info.workflow_task_build_id.clone(),
            build_id_redirect_counter: info.workflow_task_build_id_redirect_counter,
            stamp: info.workflow_task_stamp,
        }
    }

    /// Stands for no workflow task.
    fn none() -> Self {
        Self {
            version: EMPTY_VERSION,
            scheduled_event_id: EMPTY_EVENT_ID,
            started_event_id: EMPTY_EVENT_ID,
            request_id: EMPTY_UUID.to_owned(),
            timeout: Duration::ZERO,
            attempt: 1,
            attempts_since_last_success: 0,
            scheduled_time: time::EPOCH,
            started_time: time::EPOCH,
            started_clock: None,
            worker_control_queue: String::new(),
            task_queue: None,
            original_scheduled_time: time::EPOCH,
            kind: WorkflowTaskType::Unspecified,
            suggest_continue_as_new: false,
            suggest_continue_as_new_reasons: Vec::new(),
            history_size_bytes: 0,
            build_id: String::new(),
            build_id_redirect_counter: 0,
            stamp: 0,
        }
    }
}

/// What a scheduled event says about the workflow task.
#[derive(Clone, Debug, PartialEq)]
pub struct ScheduledWorkflowTask {
    pub version: i64,
    pub scheduled_event_id: i64,
    pub task_queue: Option<TaskQueue>,
    pub start_to_close_timeout: Duration,
    pub attempt: i32,
    pub scheduled_time: Time,
    pub original_scheduled_time: Time,
    pub kind: WorkflowTaskType,
}

/// What a started event says about the workflow task.
#[derive(Clone, Debug, PartialEq)]
pub struct StartedWorkflowTask {
    pub version: i64,
    pub scheduled_event_id: i64,
    pub started_event_id: i64,
    pub request_id: String,
    pub started_time: Time,
    pub suggest_continue_as_new: bool,
    pub suggest_continue_as_new_reasons: Vec<i32>,
    pub history_size_bytes: i64,
    pub version_stamp: Option<WorkerVersionStamp>,
    pub redirect_counter: i64,
}

/// A worker that polled the workflow task.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct WorkflowTaskStart {
    pub scheduled_event_id: i64,
    pub request_id: String,
    pub task_queue: Option<TaskQueue>,
    pub identity: String,
    pub version_stamp: Option<WorkerVersionStamp>,
    pub redirect_info: Option<BuildIdRedirectInfo>,
    /// For a reset, which adds started events without a stamp.
    pub skip_versioning_check: bool,
    /// The run has so many updates that it should continue as new.
    pub too_many_updates: bool,
    /// The version that a new run would use now.
    pub target_deployment_version: Option<WorkerDeploymentVersion>,
    pub target_revision_number: i64,
    pub worker_control_queue: String,
    pub session_info: Option<SessionInfo>,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct WorkflowTaskFailure {
    pub cause: WorkflowTaskFailedCause,
    pub failure: Option<Failure>,
    pub identity: String,
    pub version_stamp: Option<WorkerVersionStamp>,
    pub binary_checksum: String,
    pub base_run_id: String,
    pub new_run_id: String,
    pub fork_event_version: i64,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct WorkflowTaskCompletionLimits {
    pub max_reset_points: usize,
    pub max_search_attribute_value_size: usize,
}

impl WorkflowTaskCompletionLimits {
    /// For events that exist already.
    pub const NONE: Self = Self {
        max_reset_points: usize::MAX,
        max_search_attribute_value_size: usize::MAX,
    };
}

impl MutableState {
    // State

    pub fn has_pending_workflow_task(&self) -> bool {
        self.execution_info.workflow_task_scheduled_event_id != EMPTY_EVENT_ID
    }

    pub fn has_started_workflow_task(&self) -> bool {
        self.has_pending_workflow_task()
            && self.execution_info.workflow_task_started_event_id != EMPTY_EVENT_ID
    }

    pub fn has_completed_any_workflow_task(&self) -> bool {
        let info = &self.execution_info;
        info.last_completed_workflow_task_started_event_id != EMPTY_EVENT_ID
    }

    pub fn had_or_has_workflow_task(&self) -> bool {
        self.has_pending_workflow_task() || self.has_completed_any_workflow_task()
    }

    /// Whether the workflow task is, or the next one will be, a retry without events.
    pub fn is_transient_workflow_task(&self) -> bool {
        self.execution_info.workflow_task_attempt > 1
    }

    pub fn pending_workflow_task(&self) -> Option<WorkflowTask> {
        self.has_pending_workflow_task()
            .then(|| self.workflow_task())
    }

    pub fn started_workflow_task(&self) -> Option<WorkflowTask> {
        self.has_started_workflow_task()
            .then(|| self.workflow_task())
    }

    pub fn workflow_task_by_id(&self, scheduled_event_id: i64) -> Option<WorkflowTask> {
        (self.execution_info.workflow_task_scheduled_event_id == scheduled_event_id)
            .then(|| self.workflow_task())
    }

    fn workflow_task(&self) -> WorkflowTask {
        WorkflowTask::from_info(&self.execution_info, Some(self.current_task_queue()))
    }

    /// Does not write the stamp, which only changes together with new tasks. Times that are
    /// [`time::ZERO`] keep the old value, except the original scheduled time.
    pub(super) fn set_workflow_task(&mut self, task: &WorkflowTask) {
        if self.has_started_workflow_task() && task.started_event_id == EMPTY_EVENT_ID {
            self.workflow_close_attempted = false;
        }
        let info = &mut *self.execution_info;
        info.workflow_task_version = task.version;
        info.workflow_task_scheduled_event_id = task.scheduled_event_id;
        info.workflow_task_started_event_id = task.started_event_id;
        info.workflow_task_request_id = task.request_id.clone();
        info.workflow_task_timeout = Some(to_proto_duration(task.timeout));
        info.workflow_task_attempt = task.attempt;
        info.workflow_task_attempts_since_last_success = task.attempts_since_last_success;
        if !time::is_zero(task.started_time) {
            info.workflow_task_started_time = Some(to_proto_timestamp(task.started_time));
        }
        info.workflow_task_started_clock = task.started_clock;
        info.workflow_task_worker_control_queue = task.worker_control_queue.clone();
        if !time::is_zero(task.scheduled_time) {
            info.workflow_task_scheduled_time = Some(to_proto_timestamp(task.scheduled_time));
        }
        info.workflow_task_original_scheduled_time =
            Some(to_proto_timestamp(task.original_scheduled_time));
        info.set_workflow_task_type(task.kind);
        info.workflow_task_suggest_continue_as_new = task.suggest_continue_as_new;
        info.workflow_task_suggest_continue_as_new_reasons =
            task.suggest_continue_as_new_reasons.clone();
        info.workflow_task_history_size_bytes = task.history_size_bytes;
        info.workflow_task_build_id = task.build_id.clone();
        info.workflow_task_build_id_redirect_counter = task.build_id_redirect_counter;
        self.workflow_task_updated = true;
    }

    /// A retry goes to a worker with the same build ID as the last attempt.
    fn retain_build_id(&self, task: &mut WorkflowTask) {
        if task.attempt > 1 {
            task.build_id = self.execution_info.workflow_task_build_id.clone();
            task.build_id_redirect_counter = self.execution_info.build_id_redirect_counter;
        }
    }

    // Events

    fn record_scheduled(
        &mut self,
        task_queue: Option<TaskQueue>,
        timeout: Duration,
        attempt: i32,
        scheduled_time: Time,
    ) -> i64 {
        let attributes = WorkflowTaskScheduledEventAttributes {
            task_queue,
            start_to_close_timeout: Some(to_proto_duration(timeout)),
            attempt,
        };
        let event = self.history.create(attributes, scheduled_time);
        self.history.add(event).0.event_id
    }

    /// Also starts a new batch, because the history up to here is sent to the worker.
    fn record_started(
        &mut self,
        task: &WorkflowTask,
        identity: &str,
        version_stamp: Option<WorkerVersionStamp>,
        session_info: Option<SessionInfo>,
    ) -> HistoryEvent {
        let mut attributes = self.started_attributes(task, identity, version_stamp);
        attributes.build_id_redirect_counter = task.build_id_redirect_counter;
        attributes.session_info = session_info;
        let event = self.history.create(attributes, task.started_time);
        let (event, _) = self.history.add(event);
        self.history.flush_and_create_new_batch();
        event
    }

    fn started_attributes(
        &self,
        task: &WorkflowTask,
        identity: &str,
        version_stamp: Option<WorkerVersionStamp>,
    ) -> WorkflowTaskStartedEventAttributes {
        WorkflowTaskStartedEventAttributes {
            scheduled_event_id: task.scheduled_event_id,
            identity: identity.to_owned(),
            request_id: task.request_id.clone(),
            suggest_continue_as_new: task.suggest_continue_as_new,
            suggest_continue_as_new_reasons: task.suggest_continue_as_new_reasons.clone(),
            history_size_bytes: task.history_size_bytes,
            worker_version: version_stamp,
            target_worker_deployment_version_changed: self.target_deployment_version_changed(),
            ..Default::default()
        }
    }

    /// Writes the scheduled and started event of a transient or speculative task.
    fn record_scheduled_and_started(
        &mut self,
        task: &mut WorkflowTask,
        identity: &str,
        version_stamp: Option<WorkerVersionStamp>,
    ) {
        let queue = Some(self.current_task_queue());
        task.scheduled_event_id =
            self.record_scheduled(queue, task.timeout, task.attempt, task.scheduled_time);
        let session_info = self.session_info();
        let event = self.record_started(task, identity, version_stamp, session_info);
        task.started_event_id = event.event_id;
    }

    /// The events of a transient or speculative task for the worker. They are not in the history.
    pub fn transient_workflow_task_info(
        &self,
        task: &WorkflowTask,
        identity: &str,
    ) -> TransientWorkflowTaskInfo {
        let attributes = WorkflowTaskScheduledEventAttributes {
            task_queue: Some(self.current_task_queue()),
            start_to_close_timeout: Some(to_proto_duration(task.timeout)),
            attempt: task.attempt,
        };
        let mut scheduled = self.history.create(attributes, task.scheduled_time);
        scheduled.event_id = task.scheduled_event_id;
        let mut history_suffix = vec![scheduled];
        if task.started_event_id != EMPTY_EVENT_ID {
            let attributes = self.started_attributes(task, identity, version_stamp_of(task));
            let mut started = self.history.create(attributes, task.started_time);
            started.event_id = task.started_event_id;
            history_suffix.push(started);
        }
        TransientWorkflowTaskInfo { history_suffix }
    }

    // Scheduling

    pub fn add_workflow_task_scheduled(
        &mut self,
        bypass_task_generation: bool,
        kind: WorkflowTaskType,
    ) -> Result<WorkflowTask> {
        let now = self.now();
        self.add_workflow_task_scheduled_as_heartbeat(bypass_task_generation, now, kind)
    }

    /// `original_scheduled_time` is when the first task of a series of heartbeats was scheduled.
    pub fn add_workflow_task_scheduled_as_heartbeat(
        &mut self,
        bypass_task_generation: bool,
        original_scheduled_time: Time,
        mut kind: WorkflowTaskType,
    ) -> Result<WorkflowTask> {
        self.check_mutability(SCHEDULED)?;
        if self.has_pending_workflow_task() {
            return Err(invalid_action(SCHEDULED));
        }
        let mut writes_event =
            !self.is_transient_workflow_task() && kind != WorkflowTaskType::Speculative;
        // New events, or a failover, turn a transient or speculative task into a normal one.
        if self.has_buffered_events() {
            self.execution_info.workflow_task_attempt = 1;
            kind = WorkflowTaskType::Normal;
            writes_event = true;
            self.flush_buffer_to_current_batch();
        }
        if self.is_transient_workflow_task()
            && self.current_version() != self.last_event_version()?
        {
            self.execution_info.workflow_task_attempt = 1;
            kind = WorkflowTaskType::Normal;
            writes_event = true;
        }

        let scheduled_time = self.now();
        let attempt = self.execution_info.workflow_task_attempt;
        let task_queue = Some(self.current_task_queue());
        let timeout = self.start_to_close_timeout(attempt);
        let scheduled_event_id = if writes_event {
            self.record_scheduled(task_queue.clone(), timeout, attempt, scheduled_time)
        } else {
            self.next_event_id()
        };
        let task = self.apply_workflow_task_scheduled(ScheduledWorkflowTask {
            version: self.current_version(),
            scheduled_event_id,
            task_queue,
            start_to_close_timeout: timeout,
            attempt,
            scheduled_time,
            original_scheduled_time,
            kind,
        })?;
        if !bypass_task_generation {
            if kind == WorkflowTaskType::Speculative {
                self.generate_schedule_speculative_workflow_task_tasks(&task)?;
            } else {
                self.generate_schedule_workflow_task_tasks(scheduled_event_id)?;
            }
        }
        Ok(task)
    }

    /// Schedules the first workflow task, or a timer for it if it has a delay. Returns the
    /// scheduled event ID, which is 0 with a delay.
    pub fn add_first_workflow_task_scheduled(
        &mut self,
        parent_clock: Option<VectorClock>,
        start_event: &HistoryEvent,
        bypass_task_generation: bool,
    ) -> Result<i64> {
        self.check_mutability(SCHEDULED)?;
        let attributes = WorkflowExecutionStartedEventAttributes::of(start_event)?;
        let backoff = from_proto_duration(attributes.first_workflow_task_backoff.as_ref());
        let scheduled_event_id = if backoff.is_zero() {
            let kind = WorkflowTaskType::Normal;
            let task = self.add_workflow_task_scheduled(bypass_task_generation, kind)?;
            task.scheduled_event_id
        } else {
            self.generate_delayed_workflow_tasks(start_event)?;
            EMPTY_EVENT_ID
        };
        if parent_clock.is_some() {
            self.execution_info.parent_clock = parent_clock;
        }
        Ok(scheduled_event_id)
    }

    pub fn apply_workflow_task_scheduled(
        &mut self,
        scheduled: ScheduledWorkflowTask,
    ) -> Result<WorkflowTask> {
        if self.execution_state.state() != State::Zombie {
            self.update_state_status(State::Running, Status::Running)?;
        }
        let info = &self.execution_info;
        let mut task = WorkflowTask {
            version: scheduled.version,
            scheduled_event_id: scheduled.scheduled_event_id,
            timeout: scheduled.start_to_close_timeout,
            task_queue: scheduled.task_queue,
            attempt: scheduled.attempt,
            attempts_since_last_success: info.workflow_task_attempts_since_last_success,
            scheduled_time: scheduled.scheduled_time,
            started_time: time::ZERO,
            original_scheduled_time: scheduled.original_scheduled_time,
            kind: scheduled.kind,
            stamp: info.workflow_task_stamp,
            ..WorkflowTask::none()
        };
        self.retain_build_id(&mut task);
        self.set_workflow_task(&task);
        Ok(task)
    }

    /// Schedules the retry that must follow the last applied event, which has no event itself.
    pub fn apply_transient_workflow_task_scheduled(&mut self) -> Option<WorkflowTask> {
        if self.has_pending_workflow_task() || !self.is_transient_workflow_task() {
            return None;
        }
        let info = &self.execution_info;
        let mut task = WorkflowTask {
            version: self.current_version(),
            scheduled_event_id: self.next_event_id(),
            // Like Go, not longer for later attempts, because only the active cluster knows them.
            timeout: from_proto_duration(info.default_workflow_task_timeout.as_ref()),
            task_queue: Some(self.current_task_queue()),
            attempt: info.workflow_task_attempt,
            attempts_since_last_success: info.workflow_task_attempts_since_last_success,
            scheduled_time: self.now(),
            original_scheduled_time: time::ZERO,
            kind: WorkflowTaskType::Normal,
            stamp: info.workflow_task_stamp,
            ..WorkflowTask::none()
        };
        self.retain_build_id(&mut task);
        self.set_workflow_task(&task);
        Some(task)
    }

    fn start_to_close_timeout(&self, attempt: i32) -> Duration {
        let default = self.execution_info.default_workflow_task_timeout.as_ref();
        let default = from_proto_duration(default);
        let retries = attempt - RETRY_BACKOFF_MIN_ATTEMPTS;
        if retries <= 0 {
            return default;
        }
        let policy = Exponential::new(RETRY_INITIAL_INTERVAL)
            .maximum(self.settings.workflow_task_retry_max_interval)
            .expiration(Duration::ZERO);
        // Go adds its "no backoff" value of -1 as well.
        let delay = match policy.base_delay(Duration::ZERO, retries as u32) {
            Some(Duration(base)) => {
                let jitter = ((base as f64 * 0.2) as i64).max(1) as f64;
                (base as f64 * 0.8 + (self.shard.random() * jitter).trunc()) as i64
            }
            None => -1,
        };
        Duration(default.0 + delay)
    }

    // Start

    /// Returns no event for a transient or speculative task.
    pub fn add_workflow_task_started(
        &mut self,
        start: WorkflowTaskStart,
    ) -> Result<(Option<HistoryEvent>, WorkflowTask)> {
        self.check_mutability(STARTED)?;
        let mut task = self
            .workflow_task_by_id(start.scheduled_event_id)
            .filter(|task| task.started_event_id == EMPTY_EVENT_ID)
            .ok_or_else(|| invalid_action(STARTED))?;
        self.remove_speculative_timeout_task();

        let mut scheduled_event_id = task.scheduled_event_id;
        // The ID that a transient task will have if its events are written.
        let mut started_event_id = scheduled_event_id + 1;
        let started_time = self.now();
        let (history_size_bytes, mut reasons) = self.history_size_info();
        if start.too_many_updates {
            reasons.push(SuggestContinueAsNewReason::TooManyUpdates as i32);
        }
        let target = start.target_deployment_version.as_ref();
        self.update_notified_target_version(target, start.target_revision_number);

        let (converted, redirect_counter) = self.process_build_id_redirect(&start, &mut task)?;
        // After a conversion, Go uses the scheduled event ID from before it below.
        let mut writes_event = converted
            || !self.is_transient_workflow_task() && task.kind != WorkflowTaskType::Speculative;
        if !writes_event
            && (task.scheduled_event_id != self.next_event_id()
                || task.version != self.current_version())
        {
            // Events arrived after the task was scheduled, or there was a failover.
            task.attempt = 1;
            task.kind = WorkflowTaskType::Normal;
            writes_event = true;
            let queue = start.task_queue.as_ref().map(clean_task_queue);
            scheduled_event_id = self.record_scheduled(queue, task.timeout, 1, started_time);
        }

        let started = StartedWorkflowTask {
            version: self.current_version(),
            scheduled_event_id,
            started_event_id,
            request_id: start.request_id,
            started_time,
            suggest_continue_as_new: !reasons.is_empty(),
            suggest_continue_as_new_reasons: reasons,
            history_size_bytes,
            version_stamp: start.version_stamp,
            redirect_counter,
        };
        let mut event = None;
        if writes_event {
            let written = WorkflowTask {
                scheduled_event_id,
                request_id: started.request_id.clone(),
                started_time,
                suggest_continue_as_new: started.suggest_continue_as_new,
                suggest_continue_as_new_reasons: started.suggest_continue_as_new_reasons.clone(),
                history_size_bytes,
                build_id_redirect_counter: redirect_counter,
                ..WorkflowTask::none()
            };
            let stamp = started.version_stamp.clone();
            let recorded =
                self.record_started(&written, &start.identity, stamp, start.session_info);
            started_event_id = recorded.event_id;
            event = Some(recorded);
        }
        task.worker_control_queue = start.worker_control_queue;
        task.started_clock = Some(self.shard.new_vector_clock()?);
        let started = StartedWorkflowTask {
            started_event_id,
            ..started
        };
        let task = self.apply_workflow_task_started(Some(task), started)?;
        self.generate_start_workflow_task_tasks(scheduled_event_id)?;
        Ok((event, task))
    }

    /// `task` is the scheduled workflow task if the caller has it.
    pub fn apply_workflow_task_started(
        &mut self,
        task: Option<WorkflowTask>,
        started: StartedWorkflowTask,
    ) -> Result<WorkflowTask> {
        let id = started.scheduled_event_id;
        let scheduled = match task {
            Some(task) => task,
            None => {
                let task = self.workflow_task_by_id(id).ok_or_else(|| {
                    Error::internal(format!("unable to find workflow task: {id}"))
                })?;
                // Only a first attempt has a started event.
                WorkflowTask { attempt: 1, ..task }
            }
        };
        let mut task = WorkflowTask {
            version: started.version,
            scheduled_event_id: id,
            started_event_id: started.started_event_id,
            request_id: started.request_id,
            started_time: started.started_time,
            suggest_continue_as_new: started.suggest_continue_as_new,
            suggest_continue_as_new_reasons: started.suggest_continue_as_new_reasons,
            history_size_bytes: started.history_size_bytes,
            build_id: String::new(),
            build_id_redirect_counter: started.redirect_counter,
            stamp: self.execution_info.workflow_task_stamp,
            ..scheduled
        };
        let build_id = capabilities::build_id_if_using_versioning(started.version_stamp.as_ref());
        if !build_id.is_empty() {
            if started.redirect_counter == 0 {
                self.update_build_id_assignment(build_id)?;
            } else {
                self.apply_build_id_redirect(id, build_id, started.redirect_counter)?;
            }
            task.build_id = build_id.to_owned();
            task.build_id_redirect_counter = self.execution_info.build_id_redirect_counter;
        }
        self.set_workflow_task(&task);
        Ok(task)
    }

    fn history_size_info(&self) -> (i64, Vec<i32>) {
        let mut reasons = Vec::new();
        let Some(stats) = &self.execution_info.execution_stats else {
            return (0, reasons);
        };
        if stats.history_size >= self.settings.history_size_suggest_continue_as_new {
            reasons.push(SuggestContinueAsNewReason::HistorySizeTooLarge as i32);
        }
        if self.next_event_id() >= self.settings.history_count_suggest_continue_as_new {
            reasons.push(SuggestContinueAsNewReason::TooManyHistoryEvents as i32);
        }
        (stats.history_size, reasons)
    }

    /// Remembers which newer version a pinned workflow is told about, so that it can continue as
    /// new there.
    fn update_notified_target_version(
        &mut self,
        target: Option<&WorkerDeploymentVersion>,
        revision: i64,
    ) {
        let behavior = self.effective_versioning_behavior();
        if !self.settings.enable_send_target_version_changed
            || behavior == VersioningBehavior::Unspecified
        {
            return;
        }
        let effective = self.effective_deployment();
        let effective = effective.as_ref().map(version::external_from_deployment);
        let info = &mut *self.execution_info;
        let notified = info.last_notified_target_version.as_ref();
        let declined = info.declined_target_version_upgrade.as_ref();
        let notified = notified.map_or(0, |v| v.revision_number);
        let highest = notified.max(declined.map_or(0, |v| v.revision_number));
        let versioning = info.versioning_info.as_ref();
        if versioning.is_some_and(|v| v.versioning_override.is_some()) {
            info.declined_target_version_upgrade = None;
            info.last_notified_target_version = None;
        } else if behavior == VersioningBehavior::AutoUpgrade {
            // It moves to the target without being told.
        } else if effective.unwrap_or_default() == target.cloned().unwrap_or_default()
            && revision >= highest
        {
            info.declined_target_version_upgrade = None;
            info.last_notified_target_version = None;
        } else if declined.is_none_or(|v| revision > v.revision_number) && revision >= highest {
            info.last_notified_target_version = Some(LastNotifiedTargetVersion {
                deployment_version: target.cloned(),
                revision_number: revision,
            });
            info.declined_target_version_upgrade = None;
        }
    }

    fn target_deployment_version_changed(&self) -> bool {
        self.settings.enable_send_target_version_changed
            && self.effective_versioning_behavior() == VersioningBehavior::Pinned
            && self.execution_info.last_notified_target_version.is_some()
    }

    /// Returns whether `task` was transient and became a normal task because the build ID
    /// changed, and the redirect counter for the started event.
    fn process_build_id_redirect(
        &mut self,
        start: &WorkflowTaskStart,
        task: &mut WorkflowTask,
    ) -> Result<(bool, i64)> {
        let build_id = capabilities::build_id_if_using_versioning(start.version_stamp.as_ref());
        let is_own_sticky_queue = start.task_queue.as_ref().is_some_and(|queue| {
            queue.kind() == TaskQueueKind::Sticky
                && queue.name == self.execution_info.sticky_task_queue
        });
        if build_id.is_empty()
            && (self.execution_info.assigned_build_id.is_empty()
                || start.skip_versioning_check
                || is_own_sticky_queue)
        {
            return Ok((false, 0));
        }
        let redirect = start.redirect_info.as_ref();
        let counter = self.validate_build_id_redirect(start.version_stamp.as_ref(), redirect)?;
        if !self.is_transient_workflow_task()
            || self.execution_info.workflow_task_build_id == build_id
        {
            return Ok((false, counter));
        }
        let queue = Some(self.current_task_queue());
        let scheduled_event_id =
            self.record_scheduled(queue, task.timeout, task.attempt, task.scheduled_time);
        *task = WorkflowTask {
            scheduled_event_id,
            attempt: 1,
            ..self.workflow_task()
        };
        self.set_workflow_task(task);
        Ok((true, counter))
    }

    // Completion

    /// Returns no event if the speculative task is dropped because it changed nothing. `task` gets
    /// the IDs of the events that were written.
    pub fn add_workflow_task_completed(
        &mut self,
        task: &mut WorkflowTask,
        request: &RespondWorkflowTaskCompletedRequest,
        limits: WorkflowTaskCompletionLimits,
    ) -> Result<Option<HistoryEvent>> {
        self.check_mutability(COMPLETED)?;
        self.remove_speculative_timeout_task();
        // Ask before the attempt is reset.
        let has_events =
            !self.is_transient_workflow_task() && task.kind != WorkflowTaskType::Speculative;
        self.delete_workflow_task();
        if task.kind == WorkflowTaskType::Speculative && self.can_drop_speculative_task(request) {
            return Ok(None);
        }
        let stamp = request.worker_version_stamp.as_ref();
        if !has_events {
            let has_build_id = !self.execution_info.assigned_build_id.is_empty();
            let stamp = stamp.filter(|stamp| !stamp.use_versioning || has_build_id);
            self.record_scheduled_and_started(task, &request.identity, stamp.cloned());
        }

        let options = request.deployment_options.as_ref();
        let deployment = version::deployment_or_version(
            request.deployment.as_ref(),
            capabilities::deployment_version(options).as_ref(),
        );
        let name = options.map(|options| &options.deployment_name);
        let series = request.deployment.as_ref().map(|d| &d.series_name);
        let name = name.filter(|name| !name.is_empty()).or(series);
        let (event, _) = self.history.record(WorkflowTaskCompletedEventAttributes {
            scheduled_event_id: task.scheduled_event_id,
            started_event_id: task.started_event_id,
            identity: request.identity.clone(),
            binary_checksum: request.binary_checksum.clone(),
            worker_version: stamp.cloned(),
            sdk_metadata: request.sdk_metadata.clone(),
            metering_metadata: request.metering_metadata,
            worker_deployment_name: name.cloned().unwrap_or_default(),
            deployment_version: deployment.as_ref().map(version::external_from_deployment),
            versioning_behavior: request.versioning_behavior,
            ..Default::default()
        });
        let completed_time = from_proto_timestamp(event.event_time.as_ref());
        let schedule_to_close = time::sub(completed_time, task.scheduled_time);
        self.after_workflow_task_completed(&event, limits, schedule_to_close)?;
        let threshold = self
            .settings
            .consecutive_workflow_task_problems_to_trigger_search_attribute;
        if threshold > 0 {
            self.remove_reported_problems();
        }
        Ok(Some(event))
    }

    pub fn apply_workflow_task_completed(&mut self, event: &HistoryEvent) -> Result<()> {
        self.delete_workflow_task();
        let limits = WorkflowTaskCompletionLimits::NONE;
        self.after_workflow_task_completed(event, limits, Duration::ZERO)
    }

    /// Whether the worker only rejected updates, so that the history does not need the task.
    fn can_drop_speculative_task(&self, request: &RespondWorkflowTaskCompletedRequest) -> bool {
        let capabilities = request.capabilities.as_ref();
        let can_skip_events =
            capabilities.is_some_and(|c| c.discard_speculative_workflow_task_with_events);
        let max_events = if can_skip_events {
            self.settings
                .discard_speculative_workflow_task_maximum_events_count
        } else {
            0
        };
        let last_started = self
            .execution_info
            .last_completed_workflow_task_started_event_id;
        request.commands.is_empty()
            && !request.force_create_new_workflow_task
            // The last started event is followed by its completed event.
            && self.next_event_id() <= last_started + 2 + max_events
            && request.messages.iter().all(|message| {
                let type_url = message.body.as_ref().map_or("", |body| &body.type_url);
                type_url.rsplit('/').next() == Some("temporal.api.update.v1.Rejection")
            })
    }

    fn after_workflow_task_completed(
        &mut self,
        event: &HistoryEvent,
        limits: WorkflowTaskCompletionLimits,
        schedule_to_close: Duration,
    ) -> Result<()> {
        let attributes = WorkflowTaskCompletedEventAttributes::of(event)?;
        let info = &mut *self.execution_info;
        info.last_completed_workflow_task_started_event_id = attributes.started_event_id;
        info.most_recent_worker_version_stamp = attributes.worker_version.clone();
        info.worker_deployment_name = attributes.worker_deployment_name.clone();

        // Older servers wrote the deployment in other fields.
        let deployment = if let Some(version) = &attributes.deployment_version {
            Some(version::deployment_from_external(version))
        } else if !attributes.worker_deployment_version.is_empty() {
            let version = version::external_from_string_v31(&attributes.worker_deployment_version);
            version.as_ref().map(version::deployment_from_external)
        } else {
            attributes.deployment.clone()
        };
        let moved =
            self.update_versioning_info(deployment.as_ref(), attributes.versioning_behavior);
        if moved {
            let reason = RescheduleReason::DeploymentTransition(schedule_to_close);
            self.reschedule_pending_activities(reason)?;
        }

        let stamp = attributes.worker_version.as_ref();
        let build_id = match &deployment {
            Some(deployment) => &deployment.build_id,
            None => stamp.map_or("", |stamp| &stamp.build_id),
        };
        let checksum = &attributes.binary_checksum;
        let max_points = limits.max_reset_points;
        let is_new_point = self.add_reset_point(checksum, build_id, event.event_id, max_points);
        self.update_versioning_search_attributes(
            stamp,
            deployment
                .as_ref()
                .map(version::external_from_deployment)
                .as_ref(),
            limits.max_search_attribute_value_size,
        )?;
        if is_new_point && !checksum.is_empty() {
            self.update_binary_checksums()?;
        }
        Ok(())
    }

    /// Takes over the deployment and behavior of the worker that completed a workflow task.
    /// Returns whether activities now go to another deployment.
    fn update_versioning_info(&mut self, deployment: Option<&Deployment>, behavior: i32) -> bool {
        let transition = self.deployment_transition();
        let completes_transition = transition.is_some_and(|t| t.deployment.as_ref() == deployment);
        if completes_transition && let Some(info) = &mut self.execution_info.versioning_info {
            info.deployment_transition = None;
            info.version_transition = None;
        }
        let before = (
            self.effective_deployment(),
            self.effective_versioning_behavior(),
        );

        let versioning_info = &mut self.execution_info.versioning_info;
        if behavior == VersioningBehavior::Unspecified as i32 {
            if let Some(info) = versioning_info {
                info.behavior = behavior;
                info.deployment_version = None;
                info.version.clear();
                info.deployment = None;
            }
        } else {
            let info = versioning_info.get_or_insert_default();
            let version = deployment.map(version::external_from_deployment);
            info.behavior = behavior;
            info.deployment = None;
            // For older servers.
            info.version = version::external_to_string_v31(version.as_ref());
            info.deployment_version = version;
        }
        if let Some(info) = versioning_info
            && let Some(versioning_override) = &info.versioning_override
            && let Some(Override::OneTime(one_time)) = &versioning_override.r#override
            && one_time.target_deployment_version.is_some()
            && one_time.target_deployment_version
                == deployment.map(version::external_from_deployment)
        {
            info.versioning_override = None;
        }

        let after = (
            self.effective_deployment(),
            self.effective_versioning_behavior(),
        );
        completes_transition || before != after
    }

    // Failure and timeout

    /// Returns no event for a transient task.
    pub fn add_workflow_task_failed(
        &mut self,
        task: &mut WorkflowTask,
        failure: WorkflowTaskFailure,
    ) -> Result<Option<HistoryEvent>> {
        self.check_mutability(FAILED)?;
        if task.kind == WorkflowTaskType::Speculative {
            self.remove_speculative_timeout_task();
            self.record_scheduled_and_started(task, &failure.identity, failure.version_stamp);
        }
        let cause = failure.cause;
        let mut event = None;
        if !self.is_transient_workflow_task() {
            let attributes = WorkflowTaskFailedEventAttributes {
                scheduled_event_id: task.scheduled_event_id,
                started_event_id: task.started_event_id,
                cause: cause as i32,
                failure: failure.failure,
                identity: failure.identity,
                base_run_id: failure.base_run_id,
                new_run_id: failure.new_run_id,
                fork_event_version: failure.fork_event_version,
                binary_checksum: failure.binary_checksum,
                ..Default::default()
            };
            event = Some(self.history.record(attributes).0);
            self.execution_info.last_workflow_task_failure = Some(
                LastWorkflowTaskFailure::LastWorkflowTaskFailureCause(cause as i32),
            );
        }
        self.apply_workflow_task_failed()?;
        match cause {
            // Not the fault of the worker, so the next task is a normal one.
            WorkflowTaskFailedCause::ResetWorkflow
            | WorkflowTaskFailedCause::FailoverCloseCommand => {
                self.execution_info.workflow_task_attempt = 1;
            }
            WorkflowTaskFailedCause::UnhandledCommand => self.workflow_close_attempted = true,
            _ => {}
        }
        task.attempt = self.execution_info.workflow_task_attempt;
        Ok(event)
    }

    pub fn apply_workflow_task_failed(&mut self) -> Result<()> {
        self.fail_workflow_task(true)
    }

    /// The start-to-close timeout. Returns no event for a transient task.
    pub fn add_workflow_task_timed_out(
        &mut self,
        task: &mut WorkflowTask,
    ) -> Result<Option<HistoryEvent>> {
        self.check_mutability(TIMED_OUT)?;
        if task.kind == WorkflowTaskType::Speculative {
            self.remove_speculative_timeout_task();
            self.record_scheduled_and_started(task, "", None);
        }
        let timeout_type = TimeoutType::StartToClose;
        let mut event = None;
        if !self.is_transient_workflow_task() {
            event = Some(self.record_timed_out(task, timeout_type));
            self.execution_info.last_workflow_task_failure = Some(
                LastWorkflowTaskFailure::LastWorkflowTaskTimedOutType(timeout_type as i32),
            );
        }
        self.apply_workflow_task_timed_out(timeout_type)?;
        Ok(event)
    }

    /// No worker polled the sticky queue in time.
    pub fn add_workflow_task_schedule_to_start_timeout(
        &mut self,
        task: &mut WorkflowTask,
    ) -> Result<HistoryEvent> {
        self.check_mutability(TIMED_OUT)?;
        let info = &self.execution_info;
        if info.workflow_task_scheduled_event_id != task.scheduled_event_id
            || info.workflow_task_started_event_id > 0
        {
            return Err(invalid_action(TIMED_OUT));
        }
        if task.kind == WorkflowTaskType::Speculative {
            self.remove_speculative_timeout_task();
            let queue = Some(self.current_task_queue());
            task.scheduled_event_id =
                self.record_scheduled(queue, task.timeout, task.attempt, task.scheduled_time);
        }
        let timeout_type = TimeoutType::ScheduleToStart;
        let never_started = WorkflowTask {
            started_event_id: EMPTY_EVENT_ID,
            ..task.clone()
        };
        let event = self.record_timed_out(&never_started, timeout_type);
        self.apply_workflow_task_timed_out(timeout_type)?;
        Ok(event)
    }

    fn record_timed_out(&mut self, task: &WorkflowTask, timeout_type: TimeoutType) -> HistoryEvent {
        let attributes = WorkflowTaskTimedOutEventAttributes {
            scheduled_event_id: task.scheduled_event_id,
            started_event_id: task.started_event_id,
            timeout_type: timeout_type as i32,
        };
        self.history.record(attributes).0
    }

    pub fn apply_workflow_task_timed_out(&mut self, timeout_type: TimeoutType) -> Result<()> {
        // A task that no worker got is not a failed attempt.
        self.fail_workflow_task(timeout_type != TimeoutType::ScheduleToStart)
    }

    fn fail_workflow_task(&mut self, mut increment_attempt: bool) -> Result<()> {
        self.record_timeout_tasks_for_deletion();
        // The next attempt goes to any worker and gets the full history. If it was the sticky
        // worker that failed, that may be enough, so the new task is a normal one.
        if self.clear_sticky_task_queue(StickyClearReason::WorkflowTaskFailure) {
            increment_attempt = false;
        }
        let info = &mut *self.execution_info;
        let mut task = WorkflowTask {
            attempts_since_last_success: info.workflow_task_attempts_since_last_success,
            scheduled_time: time::ZERO,
            build_id: info.workflow_task_build_id.clone(),
            ..WorkflowTask::none()
        };
        if increment_attempt {
            task.attempts_since_last_success += 1;
            task.attempt = info.workflow_task_attempt + 1;
            if self
                .settings
                .enable_workflow_task_stamp_increment_on_failure
            {
                info.workflow_task_stamp += 1;
            }
        }
        self.retain_build_id(&mut task);
        self.set_workflow_task(&task);
        let threshold = self
            .settings
            .consecutive_workflow_task_problems_to_trigger_search_attribute;
        if threshold > 0 && task.attempts_since_last_success >= threshold {
            self.update_reported_problems()?;
        }
        Ok(())
    }

    pub(super) fn delete_workflow_task(&mut self) {
        self.record_timeout_tasks_for_deletion();
        self.schedule_to_start_timeout_task = None;
        self.start_to_close_timeout_task = None;
        let original = &self.execution_info.workflow_task_original_scheduled_time;
        let task = WorkflowTask {
            // The next heartbeat needs it.
            original_scheduled_time: from_proto_timestamp(original.as_ref()),
            ..WorkflowTask::none()
        };
        self.set_workflow_task(&task);
    }

    fn record_timeout_tasks_for_deletion(&mut self) {
        let info = &self.execution_info;
        let timeouts = [
            (
                &self.schedule_to_start_timeout_task,
                &info.workflow_task_scheduled_time,
            ),
            (
                &self.start_to_close_timeout_task,
                &info.workflow_task_started_time,
            ),
        ];
        for (task, start) in timeouts {
            let Some(task) = task else {
                continue;
            };
            let timeout = time::sub(task.visibility_time, from_proto_timestamp(start.as_ref()));
            if timeout < MAX_TIMEOUT_TO_DELETE {
                let keys = self.best_effort_delete_tasks.entry(Category::TIMER);
                keys.or_default().push(task.key());
            }
        }
    }

    /// Forgets a started transient task, which has no events, so that the caller can replace it.
    pub fn clear_transient_workflow_task(&mut self) -> Result<()> {
        let problem = if !self.has_started_workflow_task() {
            "when task is missing"
        } else if !self.is_transient_workflow_task() {
            "when task is not transient"
        } else if self.has_buffered_events() {
            "when there are buffered events"
        } else {
            self.set_workflow_task(&WorkflowTask::none());
            return Ok(());
        };
        Err(Error::internal(format!(
            "cannot clear transient workflow task {problem}"
        )))
    }

    // Speculative tasks

    /// Writes the events of a speculative task because the run is written to the database, where
    /// only normal tasks can be stored.
    pub fn convert_speculative_workflow_task_to_normal(&mut self) -> Result<()> {
        if self.execution_info.workflow_task_type() != WorkflowTaskType::Speculative {
            return Ok(());
        }
        self.remove_speculative_timeout_task();
        self.workflow_task_updated = true;
        self.execution_info
            .set_workflow_task_type(WorkflowTaskType::Normal);
        let task = self.workflow_task();
        let queue = task.task_queue.clone();
        let event_id =
            self.record_scheduled(queue, task.timeout, task.attempt, task.scheduled_time);
        if event_id != task.scheduled_event_id {
            return Err(Error::internal(format!(
                "it could be a bug, scheduled event Id: {event_id} for normal workflow task \
                 doesn't match the one from speculative workflow task: {}",
                task.scheduled_event_id
            )));
        }
        if task.started_event_id == EMPTY_EVENT_ID {
            return self.generate_schedule_speculative_workflow_task_tasks(&task);
        }
        let session_info = self.session_info();
        self.record_started(&task, "", version_stamp_of(&task), session_info);
        self.generate_start_workflow_task_tasks(event_id)
    }
}

fn version_stamp_of(task: &WorkflowTask) -> Option<WorkerVersionStamp> {
    (!task.build_id.is_empty()).then(|| WorkerVersionStamp {
        build_id: task.build_id.clone(),
        use_versioning: true,
    })
}

/// Replaces the name of a partition by that of its task queue.
fn clean_task_queue(proto: &TaskQueue) -> TaskQueue {
    let mut clean = proto.clone();
    if let Ok(partition) = Partition::from_proto(proto, "", TaskQueueType::Workflow as i32) {
        clean.name = partition.task_queue().name().to_owned();
    }
    clean
}
