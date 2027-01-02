//! Start of a run.

use temporal_proto::temporal::api::common::v1::WorkflowExecution;
use temporal_proto::temporal::api::enums::v1::{
    ContinueAsNewInitiator, VersioningBehavior, WorkflowExecutionStatus as Status,
};
use temporal_proto::temporal::api::history::v1::{
    HistoryEvent, WorkflowExecutionStartedEventAttributes,
};
use temporal_proto::temporal::api::workflow::v1::versioning_override::{
    Override, PinnedOverride, PinnedOverrideBehavior,
};
use temporal_proto::temporal::api::workflow::v1::{ResetPoints, VersioningOverride};
use temporal_proto::temporal::server::api::clock::v1::VectorClock;
use temporal_proto::temporal::server::api::enums::v1::WorkflowExecutionState as State;
use temporal_proto::temporal::server::api::historyservice::v1::StartWorkflowExecutionRequest;
use temporal_worker_versioning::version;

use super::{EMPTY_UUID, MutableState, VersionedTransition, invalid_action};
use crate::constants::{EMPTY_EVENT_ID, EMPTY_VERSION, FIRST_EVENT_ID};
use crate::error::{Error, Result};
use crate::history_builder::EventAttributes;
use crate::time::{
    self, Duration, Time, from_proto_duration, from_proto_timestamp, time_value, to_proto_duration,
    to_proto_timestamp,
};

const STARTED: &str = "add-workflow-started-event";

impl MutableState {
    /// Starts the first run of a workflow.
    pub fn add_workflow_execution_started(
        &mut self,
        execution: &WorkflowExecution,
        request: &StartWorkflowExecutionRequest,
    ) -> Result<HistoryEvent> {
        self.add_workflow_execution_started_with(execution, request, None, "", &execution.run_id)
    }

    /// `reset_points` and `prev_run_id` are those of the previous run, `first_run_id` is the first
    /// run of the chain.
    pub fn add_workflow_execution_started_with(
        &mut self,
        execution: &WorkflowExecution,
        request: &StartWorkflowExecutionRequest,
        mut reset_points: Option<ResetPoints>,
        prev_run_id: &str,
        first_run_id: &str,
    ) -> Result<HistoryEvent> {
        self.check_mutability(STARTED)?;
        if self.next_event_id() != FIRST_EVENT_ID {
            return Err(invalid_action(STARTED));
        }
        let start_time = from_proto_timestamp(self.execution_state.start_time.as_ref());
        // Go changes the reset points inside the event when it applies the event.
        if let Some(points) = &mut reset_points {
            let expire_time = time::add(start_time, self.namespace.retention());
            set_expire_time(points, prev_run_id, start_time, expire_time);
        }
        let event = self.history.add_workflow_execution_started(
            start_time,
            request,
            reset_points,
            prev_run_id.to_owned(),
            first_run_id.to_owned(),
            execution.run_id.clone(),
        );
        let parent = request.parent_execution_info.as_ref();
        let start_request = request.start_request.as_ref();
        self.apply_workflow_execution_started(
            parent.and_then(|parent| parent.clock),
            execution,
            start_request.map_or("", |request| &request.request_id),
            &event,
        )?;
        let status = self.generate_workflow_start_tasks(event.version);
        self.execution_info.workflow_execution_timer_task_status = status;
        self.generate_record_workflow_started_tasks(event.version);
        Ok(event)
    }

    pub fn apply_workflow_execution_started(
        &mut self,
        parent_clock: Option<VectorClock>,
        execution: &WorkflowExecution,
        request_id: &str,
        start_event: &HistoryEvent,
    ) -> Result<()> {
        let identity = [
            (
                "namespace",
                &self.execution_info.namespace_id,
                self.namespace.id(),
            ),
            (
                "workflow",
                &self.execution_info.workflow_id,
                &execution.workflow_id,
            ),
            ("run", &self.execution_state.run_id, &execution.run_id),
        ];
        for (kind, ours, theirs) in identity {
            if ours != theirs {
                return Err(Error::internal(format!(
                    "applying conflicting {kind} ID: {ours} != {theirs}"
                )));
            }
        }
        let event = WorkflowExecutionStartedEventAttributes::of(start_event)?;
        if !event.completion_callbacks.is_empty() {
            if !self.settings.chasm_callbacks
                || !self.settings.chasm_workflow_root_on_start
                || !self.chasm_nodes.is_empty()
            {
                return Err(Error::NotPorted("legacy callback registration"));
            }
            let retry = event.initiator() == ContinueAsNewInitiator::Retry
                && event.attempt > 1
                && !event.continued_execution_run_id.is_empty();
            let continuation = event.initiator() == ContinueAsNewInitiator::Workflow
                && event.attempt == 1
                && !event.continued_execution_run_id.is_empty()
                && !event.first_execution_run_id.is_empty()
                && event.first_execution_run_id != execution.run_id;
            let grant_action = if (retry || continuation) && self.scheduler_grant_chain() {
                let Some(temporal_proto::temporal::api::common::v1::callback::Variant::Nexus(
                    nexus,
                )) = event.completion_callbacks[0].variant.as_ref()
                else {
                    return Err(Error::invalid_argument("invalid scheduler chain callback"));
                };
                let action = nexus
                    .header
                    .get("temporal-callback-token")
                    .and_then(|token| temporal_chasm::nexus::unpack_callback_token(token).ok())
                    .map(|(_, action)| action)
                    .filter(|action| action.starts_with("sched-auto-"))
                    .ok_or_else(|| Error::invalid_argument("invalid scheduler chain token"))?;
                Some(action)
            } else {
                None
            };
            self.start_callbacks = Some(super::chasm::StartCallbacks::for_run(
                &self.execution_info.namespace_id,
                request_id,
                start_event.event_time,
                &event.completion_callbacks,
                grant_action
                    .as_deref()
                    .or_else(|| retry.then_some(execution.workflow_id.as_str())),
            )?);
        }
        let propagated = event.time_skipping_state_propagation.as_ref();
        let child_clock = event.parent_workflow_execution.is_some()
            && (event.time_skipping_config.is_some() || propagated.is_some());
        if child_clock {
            let parent = event.parent_workflow_execution.as_ref().unwrap();
            let backoff = from_proto_duration(event.first_workflow_task_backoff.as_ref());
            let cron = !event.cron_schedule.is_empty()
                && event.initiator() == ContinueAsNewInitiator::CronSchedule
                && event.attempt == 1
                && backoff > Duration::ZERO;
            let initial = event.first_execution_run_id == execution.run_id
                && event.continued_execution_run_id.is_empty()
                && propagated.is_some_and(|p| p.initial_skip_count == 0)
                && (cron || (event.cron_schedule.is_empty() && backoff == Duration::ZERO));
            // Both kinds of successor carry the child's own session.
            let retry = event.initiator() == ContinueAsNewInitiator::Retry
                && event.attempt > 1
                && event
                    .retry_policy
                    .as_ref()
                    .is_some_and(|p| event.attempt <= p.maximum_attempts);
            let successor = (retry || cron)
                && !event.first_execution_run_id.is_empty()
                && event.first_execution_run_id != execution.run_id
                && !event.continued_execution_run_id.is_empty()
                && event.continued_execution_run_id != execution.run_id
                && propagated.is_some_and(|p| p.initial_skipped_duration.is_some())
                && backoff >= Duration::ZERO;
            // A rebuilt predecessor has no shard-local parent clock. Its
            // successor still carries the original parent and initiation ID.
            if (initial && !self.administrative_rebuild && parent_clock.is_none())
                || self.namespace.is_global()
                || !self.settings.time_skipping_enabled
                || event.parent_workflow_namespace_id != self.execution_info.namespace_id
                || parent.workflow_id.is_empty()
                || parent.run_id.is_empty()
                || parent.run_id == execution.run_id
                || event.parent_initiated_event_id <= 0
                || (!initial && !successor)
                || event
                    .retry_policy
                    .as_ref()
                    .is_some_and(|p| p.maximum_attempts <= 0)
                || (!event.cron_schedule.is_empty()
                    && propagated.is_none_or(|p| p.fast_forward_target_time.is_none()))
                || !event.completion_callbacks.is_empty()
            {
                return Err(Error::NotPorted("unsupported child clock ancestry"));
            }
        } else if propagated.is_some()
            && (event.time_skipping_config.is_none() || event.continued_execution_run_id.is_empty())
        {
            return Err(Error::NotPorted("a run with time skipping"));
        }

        self.attach_request_id(request_id, start_event.event_type(), start_event.event_id);
        self.base_size -= super::size_of(&self.execution_info, &self.execution_state);
        self.set_start_fields(event, start_event, execution, parent_clock);
        if child_clock
            && event
                .time_skipping_config
                .as_ref()
                .is_none_or(super::time_skipping::inert_config)
        {
            self.restore_child_offset(event.time_skipping_config.as_ref(), propagated.unwrap())?;
        } else if let Some(config) = &event.time_skipping_config {
            if (!child_clock && !event.cron_schedule.is_empty())
                || event
                    .retry_policy
                    .as_ref()
                    .is_some_and(|p| p.maximum_attempts <= 0)
                || (propagated.is_none() && !event.continued_execution_run_id.is_empty())
                || !event.completion_callbacks.is_empty()
                || (propagated.is_none()
                    && from_proto_duration(event.first_workflow_task_backoff.as_ref())
                        > Duration::ZERO)
            {
                return Err(Error::NotPorted("chained or delayed time skipping"));
            }
            self.start_skipping(config, propagated)?;
        }
        self.execution_state.first_execution_run_id = event.first_execution_run_id.clone();
        self.update_state_status(State::Created, Status::Running)?;
        self.set_versioning_of_start(event)?;
        if self.settings.chasm_workflow_root_on_start && self.chasm_nodes.is_empty() {
            self.new_chasm_root = Some(VersionedTransition {
                namespace_failover_version: self.namespace.failover_version(),
                transition_count: i64::from(self.transition_history_enabled),
            });
        }
        self.base_size += super::size_of(&self.execution_info, &self.execution_state);
        self.cache_event(start_event);
        Ok(())
    }

    fn set_start_fields(
        &mut self,
        event: &WorkflowExecutionStartedEventAttributes,
        start_event: &HistoryEvent,
        execution: &WorkflowExecution,
        parent_clock: Option<VectorClock>,
    ) {
        let start_time = from_proto_timestamp(self.execution_state.start_time.as_ref());
        let retention = self.namespace.retention();
        let info = &mut *self.execution_info;
        let task_queue = event.task_queue.as_ref();
        info.task_queue = task_queue.map_or_else(String::new, |queue| queue.name.clone());
        let workflow_type = event.workflow_type.as_ref();
        info.workflow_type_name = workflow_type.map_or_else(String::new, |t| t.name.clone());
        info.first_execution_run_id = event.first_execution_run_id.clone();
        info.original_execution_run_id = event.original_execution_run_id.clone();
        info.workflow_run_timeout = event.workflow_run_timeout;
        info.workflow_execution_timeout = event.workflow_execution_timeout;
        info.default_workflow_task_timeout = event.workflow_task_timeout;
        info.propagated_nexus_serialization_context =
            event.propagated_nexus_serialization_context.clone();
        info.cron_schedule = event.cron_schedule.clone();
        info.attempt = event.attempt;
        info.priority = event.priority.clone();

        info.last_completed_workflow_task_started_event_id = EMPTY_EVENT_ID;
        info.last_first_event_id = start_event.event_id;
        info.workflow_task_version = EMPTY_VERSION;
        info.workflow_task_scheduled_event_id = EMPTY_EVENT_ID;
        info.workflow_task_started_event_id = EMPTY_EVENT_ID;
        info.workflow_task_request_id = EMPTY_UUID.to_owned();
        info.workflow_task_timeout = Some(to_proto_duration(Duration::ZERO));

        if let Some(parent) = &event.parent_workflow_execution {
            info.parent_namespace_id = event.parent_workflow_namespace_id.clone();
            info.parent_workflow_id = parent.workflow_id.clone();
            info.parent_run_id = parent.run_id.clone();
            info.parent_clock = parent_clock;
        }
        info.parent_initiated_id = event.parent_initiated_event_id;
        info.parent_initiated_version = event.parent_initiated_event_version;
        let root = event.root_workflow_execution.as_ref().unwrap_or(execution);
        info.root_workflow_id = root.workflow_id.clone();
        info.root_run_id = root.run_id.clone();

        let backoff = from_proto_duration(event.first_workflow_task_backoff.as_ref());
        info.execution_time = Some(to_proto_timestamp(time::add(start_time, backoff)));
        let event_expiration = event.workflow_execution_expiration_time;
        if !time::is_zero(time_value(event_expiration.as_ref())) {
            info.workflow_execution_expiration_time = event_expiration;
        }
        let run_timeout = from_proto_duration(info.workflow_run_timeout.as_ref());
        let mut run_expiration = time::ZERO;
        if !run_timeout.is_zero() {
            run_expiration = time::add(start_time, Duration(run_timeout.0 + backoff.0));
            let expiration = time_value(info.workflow_execution_expiration_time.as_ref());
            if !time::is_zero(expiration) {
                run_expiration = run_expiration.min(expiration);
            }
        }
        info.workflow_run_expiration_time = Some(to_proto_timestamp(run_expiration));

        if let Some(policy) = &event.retry_policy {
            info.has_retry_policy = true;
            info.retry_backoff_coefficient = policy.backoff_coefficient;
            info.retry_initial_interval = policy.initial_interval;
            info.retry_maximum_attempts = policy.maximum_attempts;
            info.retry_maximum_interval = policy.maximum_interval;
            info.retry_non_retryable_error_types = policy.non_retryable_error_types.clone();
        }
        info.auto_reset_points = event.prev_auto_reset_points.clone();
        if let Some(points) = &mut info.auto_reset_points {
            let event_time = time_value(start_event.event_time.as_ref());
            let expire_time = time::add(event_time, retention);
            let prev_run_id = &event.continued_execution_run_id;
            points
                .points
                .retain(|point| !is_expired(point.expire_time.as_ref(), event_time));
            set_expire_time(points, prev_run_id, event_time, expire_time);
        }
        if let Some(memo) = &event.memo {
            info.memo = memo.fields.clone();
        }
        if let Some(search_attributes) = &event.search_attributes {
            info.search_attributes = search_attributes.indexed_fields.clone();
        }
    }

    fn set_versioning_of_start(
        &mut self,
        event: &WorkflowExecutionStartedEventAttributes,
    ) -> Result<()> {
        let info = &mut *self.execution_info;
        if let Some(versioning_override) = &event.versioning_override {
            let mut versioning_override = versioning_override.clone();
            convert_old_override(&mut versioning_override);
            info.versioning_info
                .get_or_insert_default()
                .versioning_override = Some(versioning_override);
        }
        if let Some(version) = &event.inherited_pinned_version {
            let versioning_info = info.versioning_info.get_or_insert_default();
            versioning_info.deployment_version = Some(version.clone());
            versioning_info.set_behavior(VersioningBehavior::Pinned);
            if !event.continued_execution_run_id.is_empty() {
                info.declined_target_version_upgrade =
                    event.declined_target_version_upgrade.clone();
            }
        }
        if let Some(inherited) = &event.inherited_auto_upgrade_info {
            let versioning_info = info.versioning_info.get_or_insert_default();
            versioning_info.revision_number = inherited.source_deployment_revision_number;
            versioning_info.deployment_version = inherited.source_deployment_version.clone();
            versioning_info.set_behavior(VersioningBehavior::AutoUpgrade);
            versioning_info.continue_as_new_initial_versioning_behavior =
                inherited.continue_as_new_initial_versioning_behavior;
        }
        if event.inherited_session_info.is_some() {
            self.apply_session_info(event.inherited_session_info.as_ref());
        }

        let stamp = event.source_version_stamp.as_ref();
        if !event.inherited_build_id.is_empty() {
            self.execution_info.inherited_build_id = event.inherited_build_id.clone();
            self.update_build_id_assignment(&event.inherited_build_id)?;
        } else if stamp.is_some_and(|stamp| stamp.use_versioning && !stamp.build_id.is_empty())
            || self.effective_versioning_behavior() != VersioningBehavior::Unspecified
        {
            // The start itself creates a visibility record.
            let limit = self.settings.search_attributes_size_of_value_limit;
            self.set_versioning_search_attributes(stamp, None, limit)?;
        }
        let deployment = self.effective_deployment();
        self.execution_info.worker_deployment_name =
            deployment.map_or_else(String::new, |deployment| deployment.series_name);
        self.execution_info.most_recent_worker_version_stamp = stamp.cloned();
        Ok(())
    }
}

fn is_expired(expire_time: Option<&prost_types::Timestamp>, now: Time) -> bool {
    expire_time.is_some_and(|time| from_proto_timestamp(Some(time)) < now)
}

/// The history of the previous run can be deleted after the retention, which starts now.
fn set_expire_time(points: &mut ResetPoints, prev_run_id: &str, now: Time, expire_time: Time) {
    for point in &mut points.points {
        if point.run_id == prev_run_id && !is_expired(point.expire_time.as_ref(), now) {
            point.expire_time = Some(to_proto_timestamp(expire_time));
        }
    }
}

/// Moves the fields that older servers used into `override`.
fn convert_old_override(source: &mut VersioningOverride) {
    let pinned = |version| {
        Some(Override::Pinned(PinnedOverride {
            behavior: PinnedOverrideBehavior::Pinned as i32,
            version,
        }))
    };
    if let Some(deployment) = source.deployment.take() {
        source.r#override = pinned(Some(version::external_from_deployment(&deployment)));
        source.set_behavior(VersioningBehavior::Unspecified);
    }
    if !source.pinned_version.is_empty() {
        source.r#override = pinned(version::external_from_string_v31(&source.pinned_version));
        source.pinned_version.clear();
        source.set_behavior(VersioningBehavior::Unspecified);
    }
    if source.behavior() == VersioningBehavior::AutoUpgrade {
        source.r#override = Some(Override::AutoUpgrade(true));
        source.set_behavior(VersioningBehavior::Unspecified);
    }
}
