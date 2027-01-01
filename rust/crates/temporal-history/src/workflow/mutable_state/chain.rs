//! The next run of a workflow: continue-as-new, cron and retry.

use temporal_common::backoff::cron;
use temporal_proto::temporal::api::command::v1::ContinueAsNewWorkflowExecutionCommandAttributes;
use temporal_proto::temporal::api::common::v1::{
    Link, Payloads, RetryPolicy, TimeSkippingStatePropagation, WorkerVersionStamp,
    WorkflowExecution, WorkflowType,
};
use temporal_proto::temporal::api::deployment::v1::{
    InheritedAutoUpgradeInfo, WorkerDeploymentVersion,
};
use temporal_proto::temporal::api::enums::v1::{
    ContinueAsNewInitiator, ContinueAsNewVersioningBehavior, RetryState, TaskQueueKind,
    VersioningBehavior, WorkflowExecutionStatus as Status,
};
use temporal_proto::temporal::api::failure::v1::Failure;
use temporal_proto::temporal::api::history::v1::{
    DeclinedTargetVersionUpgrade, HistoryEvent, WorkflowExecutionStartedEventAttributes,
};
use temporal_proto::temporal::api::session::v1::SessionInfo;
use temporal_proto::temporal::api::taskqueue::v1::TaskQueue;
use temporal_proto::temporal::api::workflow::v1::VersioningOverride;
use temporal_proto::temporal::api::workflowservice::v1::StartWorkflowExecutionRequest as FrontendStartRequest;
use temporal_proto::temporal::server::api::historyservice::v1::StartWorkflowExecutionRequest;
use temporal_proto::temporal::server::api::workflow::v1::{ParentExecutionInfo, RootExecutionInfo};
use temporal_worker_versioning::{capabilities, overrides, version};

use super::{MutableState, version_history};
use crate::error::{Error, Result};
use crate::history_builder::{EventAttributes, factory};
use crate::time::{
    self, Duration, Time, from_proto_duration, from_proto_timestamp, time_value, to_proto_duration,
};
use crate::workflow::retry;

const CONTINUE_AS_NEW: &str = "add-continue-as-new-event";

/// Input of [`MutableState::add_continued_as_new`].
#[derive(Clone, Debug)]
pub struct ContinueAsNew {
    pub workflow_task_completed_event_id: i64,
    pub command: ContinueAsNewWorkflowExecutionCommandAttributes,
    /// A new UUID.
    pub new_run_id: String,
    /// A new UUID, for the start of the new run.
    pub request_id: String,
    /// Name of the namespace of the parent, empty without a parent.
    pub parent_namespace: String,
    /// The start event of this run.
    pub start_event: HistoryEvent,
    /// Whether the new task queue belongs to the version, if
    /// [`MutableState::version_to_check_for_continue_as_new`] asks for it.
    pub is_task_queue_in_version: Option<bool>,
}

/// Input of [`MutableState::add_retry_or_cron_start`].
#[derive(Clone, Debug)]
pub struct RetryOrCron {
    pub request_id: String,
    /// The start event of the previous run.
    pub start_event: HistoryEvent,
    /// [`MutableState::session_info`] from before the previous run closed.
    pub previous_session_info: Option<SessionInfo>,
    pub last_completion_result: Option<Payloads>,
    pub failure: Option<Failure>,
    pub backoff_interval: Duration,
    pub initiator: ContinueAsNewInitiator,
}

impl MutableState {
    pub fn has_parent(&self) -> bool {
        let info = &self.execution_info;
        !info.parent_namespace_id.is_empty() && !info.parent_workflow_id.is_empty()
    }

    /// An empty run that follows `self` (`NewMutableStateInChain`).
    pub fn next_run_in_chain(&self, run_id: &str, start_time: Time) -> Self {
        let mut next = Self::new(
            self.shard.clone(),
            self.settings.clone(),
            self.namespace.clone(),
            &self.execution_info.workflow_id,
            run_id,
            start_time,
        );
        let (from, to) = (&self.execution_info, &mut next.execution_info);
        // The timer for the execution timeout belongs to the whole chain.
        to.workflow_execution_timer_task_status = from.workflow_execution_timer_task_status;
        to.children_initialized_post_reset_point =
            from.children_initialized_post_reset_point.clone();
        // Inherited auto-reset points need the namespace when the first transaction of the new run
        // closes, which happens without `start_transaction`.
        next.namespaces = self.namespaces.clone();
        next
    }

    /// Creates the history branch of a started run (`SetHistoryTree`).
    pub fn create_history_branch(&mut self) -> Result<()> {
        let info = &self.execution_info;
        let token = self.shard.new_history_branch(
            &self.workflow_key(),
            from_proto_duration(info.workflow_run_timeout.as_ref()),
            from_proto_duration(info.workflow_execution_timeout.as_ref()),
            self.namespace.retention(),
        )?;
        self.set_current_branch_token(token)
    }

    pub(crate) fn set_current_branch_token(&mut self, token: bytes::Bytes) -> Result<()> {
        let histories = self.execution_info.version_histories.as_mut();
        let histories =
            histories.ok_or_else(|| Error::internal("version histories index is out of range."))?;
        version_history::current_mut(histories)?.branch_token = token;
        Ok(())
    }

    pub(crate) fn first_run_id(&self, start_event: &HistoryEvent) -> Result<String> {
        let known = [
            &self.execution_state.first_execution_run_id,
            &self.execution_info.first_execution_run_id,
        ];
        if let Some(id) = known.into_iter().find(|id| !id.is_empty()) {
            return Ok(id.clone());
        }
        // Runs of very old servers.
        let start = WorkflowExecutionStartedEventAttributes::of(start_event)?;
        Ok(start.first_execution_run_id.clone())
    }

    /// Time until the next run if this one ends with `failure`, or why there is none.
    pub fn retry_backoff(&self, failure: &Failure) -> Result<Duration, RetryState> {
        let info = &self.execution_info;
        if !info.has_retry_policy {
            return Err(RetryState::RetryPolicyNotSet);
        }
        if !retry::is_retryable(Some(failure), &info.retry_non_retryable_error_types) {
            return Err(RetryState::NonRetryableFailure);
        }
        let policy = RetryPolicy {
            initial_interval: info.retry_initial_interval,
            backoff_coefficient: info.retry_backoff_coefficient,
            maximum_interval: info.retry_maximum_interval,
            maximum_attempts: info.retry_maximum_attempts,
            ..Default::default()
        };
        let expiration = info.workflow_execution_expiration_time.as_ref();
        retry::next_backoff(
            self.now(),
            info.attempt,
            &policy,
            expiration.map(|time| from_proto_timestamp(Some(time))),
            retry::requested_delay(Some(failure)),
        )
    }

    /// Time until the next run of the cron schedule.
    pub fn cron_backoff(&self) -> Option<Duration> {
        let info = &self.execution_info;
        if info.cron_schedule.is_empty() {
            return None;
        }
        let execution_time = time_value(info.execution_time.as_ref());
        cron::next_backoff(&info.cron_schedule, execution_time, self.now())
    }

    /// The version whose task queues matter for continue-as-new, because the new run may stay on
    /// it. If there is one, the caller must first ask matching whether the task queue of the
    /// command belongs to it.
    pub fn version_to_check_for_continue_as_new(
        &self,
        command: &ContinueAsNewWorkflowExecutionCommandAttributes,
    ) -> Option<WorkerDeploymentVersion> {
        let is_versioned = matches!(
            self.effective_versioning_behavior(),
            VersioningBehavior::Pinned | VersioningBehavior::AutoUpgrade
        );
        if !is_versioned || !self.changes_task_queue(command) {
            return None;
        }
        self.effective_external_version()
    }

    fn changes_task_queue(&self, c: &ContinueAsNewWorkflowExecutionCommandAttributes) -> bool {
        let name = c.task_queue.as_ref().map_or("", |queue| &queue.name);
        name != self.execution_info.task_queue
    }

    fn effective_external_version(&self) -> Option<WorkerDeploymentVersion> {
        let deployment = self.effective_deployment()?;
        Some(version::external_from_deployment(&deployment))
    }

    /// Closes this run and starts the next one, which is returned. Like every close, this needs the
    /// entry of the run's own namespace.
    pub fn add_continued_as_new(&mut self, input: ContinueAsNew) -> Result<(HistoryEvent, Self)> {
        self.check_mutability(CONTINUE_AS_NEW)?;
        let attributes = factory::workflow_execution_continued_as_new(
            input.workflow_task_completed_event_id,
            input.new_run_id.clone(),
            input.command.clone(),
        );
        let event = self.history.create(attributes, self.now());
        let (event, batch_id) = self.history.add(event);
        let time = time_value(event.event_time.as_ref());

        let mut next = self.next_run_in_chain(&input.new_run_id, time);
        next.start_after_continue_as_new(self, input)?;
        next.create_history_branch()?;

        self.apply_workflow_execution_closed(batch_id, &event)?;
        self.generate_workflow_close_tasks(time, false, false)?;
        Ok((event, next))
    }

    fn start_after_continue_as_new(&mut self, previous: &Self, input: ContinueAsNew) -> Result<()> {
        let first_run_id = previous.first_run_id(&input.start_event)?;
        let info = &previous.execution_info;
        let behavior = previous.effective_versioning_behavior();
        let is_pinned = behavior == VersioningBehavior::Pinned;
        let command = input.command;
        let has_initial_behavior = command.initial_versioning_behavior
            != ContinueAsNewVersioningBehavior::Unspecified as i32;

        // The new run stays on the version if its task queue belongs to it.
        let changes_queue = previous.changes_task_queue(&command);
        let version_to_check = previous.version_to_check_for_continue_as_new(&command);
        if version_to_check.is_some() && input.is_task_queue_in_version.is_none() {
            return Err(Error::internal(
                "continue-as-new needs to know whether the task queue belongs to the version",
            ));
        }
        let is_queue_in_version = input.is_task_queue_in_version == Some(true);
        let version = previous
            .effective_external_version()
            .filter(|_| !changes_queue || is_queue_in_version);
        let inherits_pinned = is_pinned && !has_initial_behavior;
        let inherited_pinned_version = version.clone().filter(|_| inherits_pinned);
        let inherits_source =
            behavior == VersioningBehavior::AutoUpgrade || (is_pinned && has_initial_behavior);
        let revision_number = previous.versioning_revision_number();
        let inherited_auto_upgrade_info = version
            .filter(|_| inherits_source && revision_number != 0)
            .map(|version| InheritedAutoUpgradeInfo {
                source_deployment_version: Some(version),
                source_deployment_revision_number: revision_number,
                continue_as_new_initial_versioning_behavior: command.initial_versioning_behavior,
            });
        let is_queue_in_pinned_version = inherits_pinned && is_queue_in_version;
        let pinned_override = previous
            .pinned_override()
            .filter(|_| !changes_queue || is_queue_in_pinned_version);
        let declined_target_version_upgrade = inherited_pinned_version
            .is_some()
            .then(|| previous.declined_target_version_upgrade())
            .flatten();

        let mut source_version_stamp = None;
        let mut inherited_build_id = String::new();
        if command.inherit_build_id && behavior == VersioningBehavior::Unspecified {
            inherited_build_id.clone_from(&info.assigned_build_id);
            if inherited_build_id.is_empty() {
                source_version_stamp = previous.versioned_stamp();
            }
        }

        let initiator = match command.initiator() {
            ContinueAsNewInitiator::Unspecified => ContinueAsNewInitiator::Workflow,
            initiator => initiator,
        };
        let queue = command.task_queue.map(|queue| queue.name);
        let stays_on_queue = queue.as_ref().is_none_or(|queue| *queue == info.task_queue);
        let keeps_session = stays_on_queue
            && initiator != ContinueAsNewInitiator::CronSchedule
            && !has_initial_behavior;
        let start_request = FrontendStartRequest {
            completion_callbacks: if previous.scheduler_grant_chain()
                && initiator == ContinueAsNewInitiator::Workflow
            {
                previous.inherited_scheduler_callbacks()?
            } else {
                Vec::new()
            },
            input: command.input,
            header: command.header,
            retry_policy: command.retry_policy,
            cron_schedule: command.cron_schedule,
            memo: command.memo,
            search_attributes: command.search_attributes,
            workflow_run_timeout: command.workflow_run_timeout,
            priority: info.priority.clone(),
            propagated_nexus_serialization_context: info
                .propagated_nexus_serialization_context
                .clone(),
            ..previous.next_start_request(
                input.request_id,
                queue,
                command.workflow_type,
                command.workflow_task_timeout,
                input.start_event.links,
            )
        };
        let request = StartWorkflowExecutionRequest {
            start_request: Some(start_request),
            last_completion_result: command.last_completion_result,
            continued_failure: command.failure,
            first_workflow_task_backoff: previous
                .continue_as_new_min_backoff(command.backoff_start_interval),
            source_version_stamp,
            inherited_build_id,
            inherited_pinned_version,
            versioning_override: pinned_override,
            declined_target_version_upgrade,
            inherited_auto_upgrade_info,
            inherited_session_info: previous.session_info().filter(|_| keeps_session),
            ..previous.next_history_start_request(input.parent_namespace, initiator)
        };
        self.start_in_chain(previous, &request, &first_run_id)
    }

    /// Starts `self`, which was created with [`Self::next_run_in_chain`], after `previous` failed or
    /// completed (`SetupNewWorkflowForRetryOrCron`).
    pub fn add_retry_or_cron_start(&mut self, previous: &Self, input: RetryOrCron) -> Result<()> {
        let first_run_id = previous.first_run_id(&input.start_event)?;
        let links = input.start_event.links.clone();
        let start = WorkflowExecutionStartedEventAttributes::of(&input.start_event)?.clone();
        let info = &previous.execution_info;
        let behavior = previous.effective_versioning_behavior();
        let is_retry = input.initiator == ContinueAsNewInitiator::Retry;

        let inherited_pinned_version = if is_retry
            && behavior == VersioningBehavior::Pinned
            && start.inherited_pinned_version.is_some()
        {
            previous.effective_external_version()
        } else {
            None
        };
        let revision_number = previous.versioning_revision_number();
        let inherits_source =
            is_retry && behavior == VersioningBehavior::AutoUpgrade && revision_number != 0;
        let source_version = previous
            .effective_external_version()
            .filter(|_| inherits_source);
        let inherited_auto_upgrade_info = source_version.map(|version| {
            let versioning_info = info.versioning_info.as_ref();
            InheritedAutoUpgradeInfo {
                source_deployment_version: Some(version),
                source_deployment_revision_number: revision_number,
                // It also holds for the first task of each retry.
                continue_as_new_initial_versioning_behavior: versioning_info
                    .map_or(0, |i| i.continue_as_new_initial_versioning_behavior),
            }
        });
        let inherits_stamp = is_retry
            && info.assigned_build_id.is_empty()
            && behavior == VersioningBehavior::Unspecified;

        let queue = start.task_queue.map(|queue| queue.name);
        let stays_on_queue = queue.as_ref().is_none_or(|queue| *queue == info.task_queue);
        let keeps_session =
            stays_on_queue && input.initiator != ContinueAsNewInitiator::CronSchedule;
        let timed_out = previous.execution_state().status() == Status::TimedOut;
        let failed_grant = previous.execution_state().status() == Status::Failed
            && previous.scheduler_grant_chain();
        let completion_callbacks = if is_retry && (timed_out || failed_grant) {
            previous.inherited_scheduler_callbacks()?
        } else {
            Vec::new()
        };
        let start_request = FrontendStartRequest {
            completion_callbacks,
            input: start.input,
            header: start.header,
            retry_policy: start.retry_policy,
            cron_schedule: start.cron_schedule,
            memo: start.memo,
            search_attributes: start.search_attributes,
            workflow_run_timeout: start.workflow_run_timeout,
            priority: start.priority,
            versioning_override: previous.pinned_override(),
            propagated_nexus_serialization_context: start.propagated_nexus_serialization_context,
            ..previous.next_start_request(
                input.request_id,
                queue,
                start.workflow_type,
                start.workflow_task_timeout,
                links,
            )
        };
        let backoff = to_proto_duration(input.backoff_interval);
        let request = StartWorkflowExecutionRequest {
            start_request: Some(start_request),
            last_completion_result: input.last_completion_result,
            continued_failure: input.failure,
            first_workflow_task_backoff: previous.continue_as_new_min_backoff(Some(backoff)),
            source_version_stamp: previous.versioned_stamp().filter(|_| inherits_stamp),
            inherited_build_id: start.inherited_build_id,
            inherited_pinned_version,
            inherited_auto_upgrade_info,
            declined_target_version_upgrade: start.declined_target_version_upgrade,
            inherited_session_info: input.previous_session_info.filter(|_| keeps_session),
            ..previous.next_history_start_request(start.parent_workflow_namespace, input.initiator)
        };
        self.start_in_chain(previous, &request, &first_run_id)
    }

    fn start_in_chain(
        &mut self,
        previous: &Self,
        request: &StartWorkflowExecutionRequest,
        first_run_id: &str,
    ) -> Result<()> {
        let execution = WorkflowExecution {
            workflow_id: self.execution_info.workflow_id.clone(),
            run_id: self.execution_state.run_id.clone(),
        };
        let event = self.add_workflow_execution_started_with(
            &execution,
            request,
            previous.execution_info.auto_reset_points.clone(),
            &previous.execution_state.run_id,
            first_run_id,
        )?;
        let parent = request.parent_execution_info.as_ref();
        let parent_clock = parent.and_then(|parent| parent.clock);
        self.add_first_workflow_task_scheduled(parent_clock, &event, false)?;
        Ok(())
    }

    /// Carry the effective configuration even if the prior run exhausted its skip budget.
    fn next_start_request(
        &self,
        request_id: String,
        task_queue: Option<String>,
        workflow_type: Option<WorkflowType>,
        workflow_task_timeout: Option<prost_types::Duration>,
        links: Vec<Link>,
    ) -> FrontendStartRequest {
        let info = &self.execution_info;
        let has_timeout = from_proto_duration(workflow_task_timeout.as_ref()) != Duration::ZERO;
        FrontendStartRequest {
            time_skipping_config: info
                .time_skipping_info
                .as_ref()
                .and_then(|ts| ts.config.clone()),
            request_id,
            namespace: self.namespace.name().to_owned(),
            workflow_id: info.workflow_id.clone(),
            task_queue: Some(TaskQueue {
                name: task_queue.unwrap_or_else(|| info.task_queue.clone()),
                kind: TaskQueueKind::Normal as i32,
                ..Default::default()
            }),
            workflow_type: Some(workflow_type.unwrap_or_else(|| WorkflowType {
                name: info.workflow_type_name.clone(),
            })),
            workflow_execution_timeout: info.workflow_execution_timeout,
            workflow_task_timeout: if has_timeout {
                workflow_task_timeout
            } else {
                info.default_workflow_task_timeout
            },
            links,
            ..Default::default()
        }
    }

    fn next_history_start_request(
        &self,
        parent_namespace: String,
        initiator: ContinueAsNewInitiator,
    ) -> StartWorkflowExecutionRequest {
        let info = &self.execution_info;
        let execution = |workflow_id: &str, run_id: &str| {
            Some(WorkflowExecution {
                workflow_id: workflow_id.to_owned(),
                run_id: run_id.to_owned(),
            })
        };
        let parent = self.has_parent().then(|| ParentExecutionInfo {
            namespace_id: info.parent_namespace_id.clone(),
            namespace: parent_namespace,
            execution: execution(&info.parent_workflow_id, &info.parent_run_id),
            initiated_id: info.parent_initiated_id,
            initiated_version: info.parent_initiated_version,
            clock: info.parent_clock,
            ..Default::default()
        });
        let root = self.has_parent().then(|| RootExecutionInfo {
            execution: execution(&info.root_workflow_id, &info.root_run_id),
        });
        let expiration_time = info.workflow_execution_expiration_time;
        let is_retry = initiator == ContinueAsNewInitiator::Retry;
        StartWorkflowExecutionRequest {
            namespace_id: self.namespace.id().to_owned(),
            parent_execution_info: parent,
            root_execution_info: root,
            time_skipping_state_propagation: info.time_skipping_info.as_ref().map(|ts| {
                TimeSkippingStatePropagation {
                    initial_skipped_duration: Some(to_proto_duration(self.skipped())),
                    initial_skip_count: ts.session_skip_count,
                    fast_forward_target_time: ts
                        .fast_forward_info
                        .as_ref()
                        .and_then(|ff| ff.target_time),
                }
            }),
            continue_as_new_initiator: initiator as i32,
            attempt: if is_retry { info.attempt + 1 } else { 1 },
            workflow_execution_expiration_time: expiration_time
                .filter(|time| !time::is_zero(time_value(Some(time)))),
            ..Default::default()
        }
    }

    fn pinned_override(&self) -> Option<VersioningOverride> {
        let info = self.execution_info.versioning_info.as_ref()?;
        let current = info.versioning_override.as_ref()?;
        if overrides::is_pinned(current) {
            return Some(current.clone());
        }
        if let Some(target) = overrides::one_time_target_version(current) {
            tracing::warn!(
                workflow = %self.workflow_key(),
                version = version::external_to_string(Some(target)),
                "Unexpected one-time versioning override found during continue-as-new inheritance"
            );
        }
        None
    }

    fn versioned_stamp(&self) -> Option<WorkerVersionStamp> {
        let stamp = self
            .execution_info
            .most_recent_worker_version_stamp
            .as_ref();
        capabilities::stamp_if_using_versioning(stamp).cloned()
    }

    /// The newer version that the pinned run was told about and did not move to.
    fn declined_target_version_upgrade(&self) -> Option<DeclinedTargetVersionUpgrade> {
        let info = &self.execution_info;
        match &info.last_notified_target_version {
            Some(notified) => Some(DeclinedTargetVersionUpgrade {
                deployment_version: notified.deployment_version.clone(),
                revision_number: notified.revision_number,
            }),
            None => info.declined_target_version_upgrade.clone(),
        }
    }

    /// The backoff of the next run, long enough that a workflow cannot start runs in a tight loop.
    pub fn continue_as_new_min_backoff(
        &self,
        backoff: Option<prost_types::Duration>,
    ) -> Option<prost_types::Duration> {
        let now = self.now();
        let since = |time| time::sub(now, from_proto_timestamp(time));
        let mut lifetime = since(self.execution_state.start_time.as_ref()).max(Duration::ZERO);
        if let Some(execution_time) = &self.execution_info.execution_time {
            let since_execution = since(Some(execution_time));
            if since_execution >= Duration::ZERO {
                lifetime = since_execution;
            }
        }
        let interval = lifetime + from_proto_duration(backoff.as_ref());
        let minimum = self.settings.workflow_id_reuse_minimal_interval;
        if interval < minimum {
            return Some(to_proto_duration(minimum - lifetime));
        }
        backoff
    }
}
