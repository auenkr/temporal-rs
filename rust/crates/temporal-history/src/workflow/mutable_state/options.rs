//! Changes of the options of a running workflow: versioning override, priority, and the requests
//! and callbacks that a client attaches.

use temporal_proto::temporal::api::common::v1::Link;
use temporal_proto::temporal::api::enums::v1::VersioningBehavior;
use temporal_proto::temporal::api::history::v1::{
    HistoryEvent, WorkflowExecutionOptionsUpdatedEventAttributes,
};
use temporal_proto::temporal::api::workflow::v1::VersioningOverride;
use temporal_proto::temporal::api::workflow::v1::versioning_override::{
    Override, PinnedOverride, PinnedOverrideBehavior,
};
use temporal_worker_versioning::{overrides, version};

use super::versioning::RescheduleReason;
use super::{MutableState, StickyClearReason};
use crate::error::{Error, Result};
use crate::history_builder::EventAttributes;
use crate::time::Duration;

const OPTIONS_UPDATED: &str = "add-workflow-options-updated-event";

impl MutableState {
    pub fn add_workflow_execution_options_updated(
        &mut self,
        attributes: WorkflowExecutionOptionsUpdatedEventAttributes,
        links: Vec<Link>,
    ) -> Result<HistoryEvent> {
        if !attributes.attached_completion_callbacks.is_empty() {
            return Err(Error::NotPorted("completion callbacks of workflows"));
        }
        self.record_options(attributes, links)
    }

    pub(super) fn record_options(
        &mut self,
        attributes: WorkflowExecutionOptionsUpdatedEventAttributes,
        links: Vec<Link>,
    ) -> Result<HistoryEvent> {
        self.check_mutability(OPTIONS_UPDATED)?;
        let mut event = self.history.create(attributes, self.now());
        event.links = links;
        event.worker_may_ignore = true;
        let (event, _) = self.history.add(event);
        self.apply_workflow_execution_options_updated(&event)?;
        Ok(event)
    }

    pub fn apply_workflow_execution_options_updated(&mut self, event: &HistoryEvent) -> Result<()> {
        let attributes = WorkflowExecutionOptionsUpdatedEventAttributes::of(event)?;
        if attributes.time_skipping_config_updated {
            let config = attributes.time_skipping_config.as_ref();
            if self.administrative_rebuild && !self.namespace.is_global() {
                self.replay_clock_options(config)?;
            } else {
                self.apply_remote_clock(config)?;
            }
        }

        if !attributes.attached_completion_callbacks.is_empty() {
            self.attach_reapplied_callbacks(
                &attributes.attached_request_id,
                event.event_time,
                &attributes.attached_completion_callbacks,
            )?;
        }
        let mut reschedule = false;
        if attributes.unset_versioning_override {
            reschedule = self.update_versioning_override(None)?;
        } else if let Some(source) = &attributes.versioning_override {
            reschedule = self.update_versioning_override(Some(source))?;
        }
        let request_id = &attributes.attached_request_id;
        if !request_id.is_empty() {
            self.attach_request_id(request_id, event.event_type(), event.event_id);
        }
        for options in &attributes.workflow_update_options {
            self.attach_request_to_update(
                event,
                &options.update_id,
                &options.attached_request_id,
                &options.attached_completion_callbacks,
            )?;
        }
        if attributes.priority.is_some() {
            reschedule |= self.execution_info.priority != attributes.priority;
            self.execution_info.priority = attributes.priority.clone();
        }
        if reschedule {
            self.reschedule_pending_workflow_task()?;
        }
        Ok(())
    }

    /// Returns whether a pending workflow task has to go to other workers.
    fn update_versioning_override(&mut self, source: Option<&VersioningOverride>) -> Result<bool> {
        let before = (
            self.effective_deployment(),
            self.effective_versioning_behavior(),
        );
        let info = &mut *self.execution_info;
        if let Some(source) = source {
            let new = VersioningOverride {
                r#override: current_override(source),
                ..Default::default()
            };
            if let Some(target) = overrides::target_version(&new) {
                info.worker_deployment_name = target.deployment_name;
            }
            info.versioning_info
                .get_or_insert_default()
                .versioning_override = Some(new);
        } else if let Some(versioning_info) = &mut info.versioning_info {
            versioning_info.versioning_override = None;
            info.worker_deployment_name = versioning_info
                .deployment_version
                .as_ref()
                .map(|version| version.deployment_name.clone())
                .unwrap_or_default();
        } else {
            info.worker_deployment_name.clear();
        }

        let after = (
            self.effective_deployment(),
            self.effective_versioning_behavior(),
        );
        let changed = before != after;
        if changed {
            if let Some(versioning_info) = &mut self.execution_info.versioning_info {
                versioning_info.deployment_transition = None;
                versioning_info.version_transition = None;
            }
            self.clear_sticky_task_queue(StickyClearReason::Versioning);
            let limit = self.settings.search_attributes_size_of_value_limit;
            self.update_versioning_search_attributes(None, None, limit)?;
        }
        self.reschedule_pending_activities(RescheduleReason::DeploymentTransition(Duration::ZERO))?;
        Ok(changed)
    }
}

/// The override without the deprecated fields. If a client sets several of them, the order of the
/// checks decides.
fn current_override(source: &VersioningOverride) -> Option<Override> {
    let pinned = |version| {
        Some(Override::Pinned(PinnedOverride {
            behavior: PinnedOverrideBehavior::Pinned as i32,
            version,
        }))
    };
    if !source.pinned_version.is_empty() {
        pinned(version::external_from_string_v31(&source.pinned_version))
    } else if let Some(deployment) = &source.deployment {
        pinned(Some(version::external_from_deployment(deployment)))
    } else if source.behavior() == VersioningBehavior::AutoUpgrade {
        Some(Override::AutoUpgrade(true))
    } else {
        source.r#override.clone()
    }
}
