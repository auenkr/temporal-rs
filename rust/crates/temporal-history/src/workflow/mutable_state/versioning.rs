//! Worker versioning: deployments, build IDs, their search attributes and reset points.

use temporal_common::enums::GoEnum;
use temporal_proto::temporal::api::common::v1::{Payload, WorkerVersionStamp};
use temporal_proto::temporal::api::deployment::v1::{Deployment, WorkerDeploymentVersion};
use temporal_proto::temporal::api::enums::v1::{
    ContinueAsNewVersioningBehavior, IndexedValueType, TimeoutType, VersioningBehavior,
    WorkflowTaskFailedCause,
};
use temporal_proto::temporal::api::workflow::v1::versioning_override::Override;
use temporal_proto::temporal::api::workflow::v1::{
    DeploymentTransition, DeploymentVersionTransition, ResetPointInfo, ResetPoints,
};
use temporal_proto::temporal::server::api::enums::v1::WorkflowTaskType;
use temporal_proto::temporal::server::api::persistence::v1::activity_info::BuildIdInfo;
use temporal_proto::temporal::server::api::persistence::v1::workflow_execution_info::LastWorkflowTaskFailure;
use temporal_proto::temporal::server::api::taskqueue::v1::BuildIdRedirectInfo;
use temporal_searchattribute::{
    Value, decode_value, encode_keyword, encode_keyword_list, sadefs as attributes,
};
use temporal_worker_versioning::{overrides, search_attributes, version};

use super::sticky::is_session_activity;
use super::{MutableState, StickyClearReason};
use crate::constants::EMPTY_EVENT_ID;
use crate::error::{Error, Result};
use crate::time::{self, Duration, from_proto_timestamp, to_proto_timestamp};
use crate::workflow::activity::timer_task_status;
use crate::workflow::versioning_info;

const PINNED_PREFIX: &str = "pinned:";

/// Why activities that have not started are sent to matching again.
#[derive(Clone, Copy, Debug)]
pub(super) enum RescheduleReason {
    /// The workflow moved to another deployment. The activities waited for a workflow task that
    /// took this long.
    DeploymentTransition(Duration),
    /// The workflow was bound to another worker.
    SessionMove,
}

impl MutableState {
    // Deployments

    pub fn effective_deployment(&self) -> Option<Deployment> {
        versioning_info::effective_deployment(self.execution_info.versioning_info.as_ref())
    }

    pub fn effective_versioning_behavior(&self) -> VersioningBehavior {
        versioning_info::effective_behavior(self.execution_info.versioning_info.as_ref())
    }

    /// The version for the search attributes, without a transition in progress.
    fn search_attribute_version(&self) -> Option<WorkerDeploymentVersion> {
        let info = self.execution_info.versioning_info.as_ref()?;
        let target = info
            .versioning_override
            .as_ref()
            .and_then(overrides::target_version);
        target.or_else(|| info.deployment_version.clone())
    }

    pub fn worker_deployment_search_attribute(&self) -> String {
        match self.search_attribute_version() {
            Some(version) => version.deployment_name,
            None => self.execution_info.worker_deployment_name.clone(),
        }
    }

    pub fn worker_deployment_version_search_attribute(&self) -> String {
        let version = self.search_attribute_version().or_else(|| {
            let info = self.execution_info.versioning_info.as_ref()?;
            version::external_from_string_v31(&info.version)
        });
        version::external_to_string(version.as_ref())
    }

    pub fn versioning_behavior_search_attribute(&self) -> VersioningBehavior {
        let Some(info) = &self.execution_info.versioning_info else {
            return VersioningBehavior::Unspecified;
        };
        match &info.versioning_override {
            None => info.behavior(),
            Some(o) if o.r#override == Some(Override::AutoUpgrade(true)) => {
                VersioningBehavior::AutoUpgrade
            }
            Some(o) if overrides::target_version(o).is_some() => VersioningBehavior::Pinned,
            Some(o) => o.behavior(),
        }
    }

    /// The deployment that the workflow is moving to, if any.
    pub fn deployment_transition(&self) -> Option<DeploymentTransition> {
        let info = self.execution_info.versioning_info.as_ref()?;
        let Some(transition) = &info.version_transition else {
            return info.deployment_transition.clone();
        };
        let version = transition.deployment_version.clone();
        let version = version.or_else(|| version::external_from_string_v31(&transition.version));
        Some(DeploymentTransition {
            deployment: version.as_ref().map(version::deployment_from_external),
        })
    }

    /// Moves the workflow to another deployment, or to unversioned workers for `None`. The
    /// transition ends when a workflow task completes there.
    pub fn start_deployment_transition(
        &mut self,
        deployment: Option<&Deployment>,
        revision_number: i64,
    ) -> Result<()> {
        if self.effective_versioning_behavior() == VersioningBehavior::Pinned {
            // `ErrPinnedWorkflowCannotTransition`
            return Err(Error::internal(
                "unable to start transition on pinned workflows",
            ));
        }
        if self.effective_deployment().as_ref() == deployment {
            return Err(Error::internal(
                "start transition should receive a version different from effective version",
            ));
        }
        let info = self.execution_info.versioning_info.get_or_insert_default();
        info.deployment_transition = None;
        info.version_transition = Some(DeploymentVersionTransition {
            deployment_version: deployment.map(version::external_from_deployment),
            ..Default::default()
        });
        self.clear_sticky_task_queue(StickyClearReason::Versioning);
        self.reschedule_pending_workflow_task()?;
        self.set_versioning_revision_number(revision_number);
        Ok(())
    }

    pub fn versioning_revision_number(&self) -> i64 {
        let info = self.execution_info.versioning_info.as_ref();
        info.map_or(0, |info| info.revision_number)
    }

    pub fn set_versioning_revision_number(&mut self, revision_number: i64) {
        let info = self.execution_info.versioning_info.get_or_insert_default();
        info.revision_number = revision_number;
    }

    /// Whether the first workflow task after continue-as-new goes to the ramping version.
    pub fn should_use_ramping_version(&self) -> bool {
        let info = self.execution_info.versioning_info.as_ref();
        !self.has_completed_any_workflow_task()
            && info.is_some_and(|info| {
                info.continue_as_new_initial_versioning_behavior()
                    == ContinueAsNewVersioningBehavior::UseRampingVersion
            })
    }

    // Rescheduling

    pub(super) fn reschedule_pending_workflow_task(&mut self) -> Result<()> {
        if !self.has_pending_workflow_task() || self.has_started_workflow_task() {
            return Ok(());
        }
        if self.execution_info.workflow_task_type() == WorkflowTaskType::Speculative {
            tracing::info!("start transition did not reschedule pending speculative task");
            return Ok(());
        }
        self.execution_info.workflow_task_stamp += 1;
        self.workflow_task_updated = true;
        self.generate_schedule_workflow_task_tasks(
            self.execution_info.workflow_task_scheduled_event_id,
        )
    }

    /// Increments the stamp of the activities, which invalidates their old tasks.
    pub(super) fn reschedule_pending_activities(&mut self, reason: RescheduleReason) -> Result<()> {
        let is_session_move = matches!(reason, RescheduleReason::SessionMove);
        if is_session_move && self.is_paused() {
            return Ok(());
        }
        for id in self.pending.activities().ids() {
            let now = self.now();
            let Some(ai) = self.pending.activity(id) else {
                continue;
            };
            if ai.started_event_id != EMPTY_EVENT_ID {
                continue;
            }
            let waits_for_retry =
                ai.attempt > 1 && from_proto_timestamp(ai.scheduled_time.as_ref()) > now;
            if is_session_move && (!is_session_activity(ai) || ai.paused || waits_for_retry) {
                continue;
            }
            let waits_for_binding = is_session_move && self.waits_for_session_binding(ai);
            self.pending.change_and_sync_activity(id, |ai| {
                ai.stamp += 1;
                if let RescheduleReason::DeploymentTransition(waited) = reason {
                    let scheduled = from_proto_timestamp(ai.scheduled_time.as_ref());
                    ai.scheduled_time = Some(to_proto_timestamp(time::add(scheduled, waited)));
                    ai.timer_task_status &= !timer_task_status::SCHEDULE_TO_START;
                }
            })?;
            if !waits_for_binding {
                self.generate_activity_tasks(id)?;
            }
        }
        Ok(())
    }

    // Build IDs (versioning rules, deprecated)

    /// Checks that a task may start on a worker with this stamp. Returns the redirect counter
    /// after the task has started.
    pub(super) fn validate_build_id_redirect(
        &self,
        stamp: Option<&WorkerVersionStamp>,
        redirect: Option<&BuildIdRedirectInfo>,
    ) -> Result<i64> {
        let assigned = &self.execution_info.assigned_build_id;
        let counter = self.execution_info.build_id_redirect_counter;
        let has_completed = self.has_completed_any_workflow_task();
        let uses_versioning = stamp.is_some_and(|stamp| stamp.use_versioning);
        if !uses_versioning && !assigned.is_empty() && has_completed {
            return Err(Error::ObsoleteDispatchBuildId(
                "versioned workflow's task cannot be dispatched to unversioned workers",
            ));
        }
        if stamp.map_or("", |stamp| &stamp.build_id) == assigned {
            return Ok(counter);
        }
        if has_completed && redirect.is_none_or(|r| r.assigned_build_id != *assigned) {
            return Err(Error::ObsoleteDispatchBuildId(
                "dispatch build ID is not the workflow's current build ID",
            ));
        }
        if assigned.is_empty() && !has_completed {
            // The first assignment of a build ID is not a redirect.
            return Ok(counter);
        }
        Ok(counter + 1)
    }

    /// Moves the workflow to a build ID that replaced its own.
    pub fn apply_build_id_redirect(
        &mut self,
        starting_task_scheduled_event_id: i64,
        build_id: &str,
        redirect_counter: i64,
    ) -> Result<()> {
        if self.execution_info.build_id_redirect_counter >= redirect_counter {
            return Ok(());
        }
        self.update_build_id_assignment(build_id)?;
        self.execution_info.build_id_redirect_counter = redirect_counter;
        self.reschedule_pending_workflow_task()?;
        for id in self.pending.activities().ids() {
            let needs_new_task = self.pending.activity(id).is_some_and(|ai| {
                ai.scheduled_event_id != starting_task_scheduled_event_id
                    && ai.started_event_id == EMPTY_EVENT_ID
                    && matches!(
                        ai.build_id_info,
                        Some(BuildIdInfo::UseWorkflowBuildIdInfo(_))
                    )
            });
            if needs_new_task {
                self.pending
                    .change_and_sync_activity(id, |ai| ai.stamp += 1)?;
                self.generate_activity_tasks(id)?;
            }
        }
        Ok(())
    }

    pub fn update_build_id_assignment(&mut self, build_id: &str) -> Result<()> {
        if self.execution_info.assigned_build_id == build_id {
            return Ok(());
        }
        self.execution_info.assigned_build_id = build_id.to_owned();
        self.clear_sticky_task_queue(StickyClearReason::Versioning);
        let stamp = WorkerVersionStamp {
            build_id: build_id.to_owned(),
            use_versioning: true,
        };
        let limit = self.settings.search_attributes_size_of_value_limit;
        self.update_versioning_search_attributes(Some(&stamp), None, limit)
    }

    // Search attributes

    fn search_attribute(&self, name: &str) -> Option<&Payload> {
        self.execution_info.search_attributes.get(name)
    }

    fn keyword_list(&self, name: &str) -> Result<Vec<String>> {
        self.search_attribute(name)
            .map_or_else(|| Ok(Vec::new()), decode_keyword_list)
    }

    fn keyword(&self, name: &str) -> Result<String> {
        let Some(payload) = self.search_attribute(name) else {
            return Ok(String::new());
        };
        match decode_value(payload, IndexedValueType::Keyword, false).map_err(attribute_error)? {
            Some(Value::String(value)) => Ok(value),
            _ => Err(Error::internal(format!(
                "invalid search attribute value stored for {name}"
            ))),
        }
    }

    pub(super) fn update_versioning_search_attributes(
        &mut self,
        stamp: Option<&WorkerVersionStamp>,
        used_version: Option<&WorkerDeploymentVersion>,
        max_value_size: usize,
    ) -> Result<()> {
        if self.set_versioning_search_attributes(stamp, used_version, max_value_size)? {
            self.generate_upsert_visibility_task();
        }
        Ok(())
    }

    /// Like [`Self::update_versioning_search_attributes`] without a visibility task. Returns
    /// whether anything changed.
    pub(super) fn set_versioning_search_attributes(
        &mut self,
        stamp: Option<&WorkerVersionStamp>,
        used_version: Option<&WorkerDeploymentVersion>,
        max_value_size: usize,
    ) -> Result<bool> {
        let old_build_ids = self.keyword_list(attributes::BUILD_IDS)?;
        let old_used = self.keyword_list(attributes::TEMPORAL_USED_WORKER_DEPLOYMENT_VERSIONS)?;
        let old_deployment = [
            self.keyword(attributes::TEMPORAL_WORKER_DEPLOYMENT)?,
            self.keyword(attributes::TEMPORAL_WORKER_DEPLOYMENT_VERSION)?,
            self.keyword(attributes::TEMPORAL_WORKFLOW_VERSIONING_BEHAVIOR)?,
        ];

        let build_ids = self.add_build_id(&old_build_ids, stamp);
        let mut used = old_used.clone();
        if let Some(version) = used_version.map(|v| version::external_to_string(Some(v)))
            && !used.contains(&version)
        {
            used.push(version);
        }
        let deployment = [
            self.worker_deployment_search_attribute(),
            self.worker_deployment_version_search_attribute(),
            match self.versioning_behavior_search_attribute() {
                VersioningBehavior::Unspecified => String::new(),
                behavior => behavior.go_name(),
            },
        ];

        let mut changes = Vec::new();
        if build_ids != old_build_ids {
            // The first value says how the workflow is versioned now, so it goes last.
            let keep_first = build_ids
                .first()
                .is_some_and(|v| search_attributes::is_unversioned_or_assigned(v));
            let payload = trimmed_keyword_list(build_ids, keep_first, max_value_size);
            changes.push((attributes::BUILD_IDS, payload));
        }
        if used != old_used {
            let payload = trimmed_keyword_list(used, false, max_value_size);
            changes.push((
                attributes::TEMPORAL_USED_WORKER_DEPLOYMENT_VERSIONS,
                payload,
            ));
        }
        if deployment != old_deployment {
            let names = [
                attributes::TEMPORAL_WORKER_DEPLOYMENT,
                attributes::TEMPORAL_WORKER_DEPLOYMENT_VERSION,
                attributes::TEMPORAL_WORKFLOW_VERSIONING_BEHAVIOR,
            ];
            for (name, value) in names.into_iter().zip(deployment) {
                // An empty payload deletes the search attribute.
                let payload = match value.as_str() {
                    "" => Payload::default(),
                    value => encode_keyword(value),
                };
                if payload.data.len() <= max_value_size {
                    changes.push((name, payload));
                } else if name == attributes::TEMPORAL_WORKER_DEPLOYMENT_VERSION {
                    // Go keeps the old value of the other two.
                    changes.push((name, Payload::default()));
                }
            }
        }
        let changed = !changes.is_empty();
        if changed {
            let changes = changes.into_iter();
            self.update_search_attributes(changes.map(|(name, value)| (name.to_owned(), value)));
        }
        Ok(changed)
    }

    fn add_build_id(&self, existing: &[String], stamp: Option<&WorkerVersionStamp>) -> Vec<String> {
        let behavior = self.versioning_behavior_search_attribute();
        let assigned = &self.execution_info.assigned_build_id;
        let mut values = Vec::new();
        if behavior == VersioningBehavior::Unspecified {
            if !stamp.is_some_and(|stamp| stamp.use_versioning) {
                values.push(search_attributes::UNVERSIONED.to_owned());
            } else if !assigned.is_empty() {
                values.push(search_attributes::assigned(assigned));
            }
        } else if behavior == VersioningBehavior::Pinned {
            let version = self.worker_deployment_version_search_attribute();
            values.push(format!("{PINNED_PREFIX}{version}"));
        }
        let kept = existing.iter().filter(|value| {
            !search_attributes::is_unversioned_or_assigned(value)
                && !value.starts_with(PINNED_PREFIX)
        });
        values.extend(kept.cloned());
        if let Some(build_id) = stamp.map(|stamp| search_attributes::from_stamp(Some(stamp)))
            && !existing.contains(&build_id)
        {
            values.push(build_id);
        }
        values
    }

    // Reported problems

    /// Lists the last failure or timeout of the workflow task in a search attribute.
    pub(super) fn update_reported_problems(&mut self) -> Result<()> {
        let problems = match self.execution_info.last_workflow_task_failure {
            Some(LastWorkflowTaskFailure::LastWorkflowTaskFailureCause(cause)) => {
                let cause = WorkflowTaskFailedCause::go_name_of(cause);
                vec![
                    "category=WorkflowTaskFailed".to_owned(),
                    format!("cause=WorkflowTaskFailedCause{cause}"),
                ]
            }
            Some(LastWorkflowTaskFailure::LastWorkflowTaskTimedOutType(timeout)) => {
                let timeout = TimeoutType::go_name_of(timeout);
                vec![
                    "category=WorkflowTaskTimedOut".to_owned(),
                    format!("cause=WorkflowTaskTimedOutCause{timeout}"),
                ]
            }
            None => Vec::new(),
        };
        if self.keyword_list(attributes::TEMPORAL_REPORTED_PROBLEMS)? == problems {
            return Ok(());
        }
        let payload = encode_keyword_list(&problems);
        self.update_search_attributes([(
            attributes::TEMPORAL_REPORTED_PROBLEMS.to_owned(),
            payload,
        )]);
        self.generate_upsert_visibility_task();
        Ok(())
    }

    pub(super) fn remove_reported_problems(&mut self) {
        if self
            .search_attribute(attributes::TEMPORAL_REPORTED_PROBLEMS)
            .is_some()
        {
            self.execution_info.last_workflow_task_failure = None;
            let name = attributes::TEMPORAL_REPORTED_PROBLEMS.to_owned();
            self.update_search_attributes([(name, Payload::default())]);
            self.generate_upsert_visibility_task();
        }
    }

    // Reset points

    /// Remembers the first workflow task that a build completed. Returns whether it is new.
    pub(super) fn add_reset_point(
        &mut self,
        binary_checksum: &str,
        build_id: &str,
        event_id: i64,
        max_points: usize,
    ) -> bool {
        let resettable = self.check_resettable().is_ok();
        let create_time = Some(to_proto_timestamp(self.now()));
        let run_id = self.execution_state.run_id.clone();
        let existing = self.execution_info.auto_reset_points.as_ref();
        let mut points = existing.map_or_else(Vec::new, |existing| existing.points.clone());
        if points
            .iter()
            .any(|p| p.binary_checksum == binary_checksum && p.build_id == build_id)
        {
            return false;
        }
        points.push(ResetPointInfo {
            binary_checksum: binary_checksum.to_owned(),
            build_id: build_id.to_owned(),
            run_id,
            first_workflow_task_completed_id: event_id,
            create_time,
            resettable,
            ..Default::default()
        });
        points.drain(..points.len().saturating_sub(max_points));
        self.execution_info.auto_reset_points = Some(ResetPoints { points });
        true
    }

    pub(super) fn update_binary_checksums(&mut self) -> Result<()> {
        let points = self.execution_info.auto_reset_points.iter();
        let checksums: Vec<_> = points
            .flat_map(|points| &points.points)
            .map(|point| point.binary_checksum.clone())
            .filter(|checksum| !checksum.is_empty())
            .collect();
        let payload = encode_keyword_list(&checksums);
        if self.search_attribute(attributes::BINARY_CHECKSUMS) != Some(&payload) {
            self.update_search_attributes([(attributes::BINARY_CHECKSUMS.to_owned(), payload)]);
            self.generate_upsert_visibility_task();
        }
        Ok(())
    }

    /// Whether the workflow can be reset to the current point.
    pub fn check_resettable(&self) -> Result<()> {
        let pending = if !self.pending.children().items().is_empty() {
            "pending child workflow."
        } else if !self.pending.request_cancels().items().is_empty() {
            "pending request cancel."
        } else if !self.pending.signals().items().is_empty() {
            "pending signals to send."
        } else {
            return Ok(());
        };
        Err(Error::invalid_argument(format!(
            "it is not allowed resetting to a point that workflow has {pending}"
        )))
    }
}

fn attribute_error(error: temporal_searchattribute::Error) -> Error {
    Error::internal(error.to_string())
}

/// Null and the empty list are the same.
pub(super) fn decode_keyword_list(payload: &Payload) -> Result<Vec<String>> {
    match decode_value(payload, IndexedValueType::KeywordList, false).map_err(attribute_error)? {
        Some(Value::StringList(values)) => Ok(values),
        None => Ok(Vec::new()),
        Some(_) => Err(Error::internal("invalid search attribute value")),
    }
}

/// Drops the oldest values until the rest fits. With `keep_first`, the first value goes last.
fn trimmed_keyword_list(mut values: Vec<String>, keep_first: bool, max_size: usize) -> Payload {
    loop {
        let payload = encode_keyword_list(&values);
        if values.is_empty() || payload.data.len() <= max_size {
            return payload;
        }
        values.remove(usize::from(keep_first && values.len() > 1));
    }
}
