//! Events whose attributes are not a plain copy of the caller's values (`event_factory.go`).

use std::collections::BTreeMap;

use temporal_proto::temporal::api::command::v1 as command;
use temporal_proto::temporal::api::common::v1::callback::Variant;
use temporal_proto::temporal::api::common::v1::{
    Memo, Payload, SearchAttributes, TimeSkippingConfig, TimeSkippingStatePropagation,
    WorkflowExecution,
};
use temporal_proto::temporal::api::deployment::v1::{Deployment, WorkerDeploymentVersion};
use temporal_proto::temporal::api::enums::v1::VersioningBehavior;
use temporal_proto::temporal::api::history::v1::{self as history, HistoryEvent};
use temporal_proto::temporal::api::update::v1::Request;
use temporal_proto::temporal::api::workflow::v1::versioning_override::{
    Override, PinnedOverride, PinnedOverrideBehavior,
};
use temporal_proto::temporal::api::workflow::v1::{ResetPoints, VersioningOverride};
use temporal_proto::temporal::server::api::historyservice::v1::StartWorkflowExecutionRequest;

use super::HistoryBuilder;
use crate::time::{self, Time, to_proto};

impl HistoryBuilder {
    /// `first_run_id` is the first run of the chain of continue-as-new, cron and retry runs.
    /// `original_run_id` is the run that a reset started from, or the run itself.
    pub fn add_workflow_execution_started(
        &mut self,
        start_time: Time,
        request: &StartWorkflowExecutionRequest,
        reset_points: Option<ResetPoints>,
        prev_run_id: String,
        first_run_id: String,
        original_run_id: String,
    ) -> HistoryEvent {
        let req = request.start_request.clone().unwrap_or_default();
        let parent = request.parent_execution_info.clone().unwrap_or_default();
        // The user's override, or else the one inherited through continue-as-new.
        let versioning_override = req
            .versioning_override
            .as_ref()
            .or(request.versioning_override.as_ref());
        let attributes = history::WorkflowExecutionStartedEventAttributes {
            versioning_override: override_to_v32(versioning_override),
            workflow_type: req.workflow_type,
            task_queue: req.task_queue,
            header: req.header,
            input: req.input,
            workflow_run_timeout: req.workflow_run_timeout,
            workflow_execution_timeout: req.workflow_execution_timeout,
            workflow_task_timeout: req.workflow_task_timeout,
            continued_execution_run_id: prev_run_id,
            prev_auto_reset_points: reset_points,
            identity: req.identity,
            retry_policy: req.retry_policy,
            attempt: request.attempt,
            workflow_execution_expiration_time: request.workflow_execution_expiration_time,
            cron_schedule: req.cron_schedule,
            last_completion_result: request.last_completion_result.clone(),
            continued_failure: request.continued_failure.clone(),
            initiator: request.continue_as_new_initiator,
            first_workflow_task_backoff: request.first_workflow_task_backoff,
            first_execution_run_id: first_run_id,
            original_execution_run_id: original_run_id,
            // Not filtered in the frontend, because continue-as-new, child workflows and
            // replication do not pass through it.
            memo: filter_nil_memo(req.memo),
            search_attributes: filter_nil_search_attributes(req.search_attributes),
            workflow_id: req.workflow_id,
            source_version_stamp: request.source_version_stamp.clone(),
            completion_callbacks: req.completion_callbacks,
            root_workflow_execution: request
                .root_execution_info
                .as_ref()
                .and_then(|root| root.execution.clone()),
            inherited_build_id: request.inherited_build_id.clone(),
            priority: req.priority,
            inherited_pinned_version: request.inherited_pinned_version.clone(),
            eager_execution_accepted: req.request_eager_execution,
            inherited_auto_upgrade_info: request.inherited_auto_upgrade_info.clone(),
            declined_target_version_upgrade: request.declined_target_version_upgrade.clone(),
            time_skipping_config: req.time_skipping_config,
            time_skipping_state_propagation: request.time_skipping_state_propagation.clone(),
            propagated_nexus_serialization_context: req.propagated_nexus_serialization_context,
            inherited_session_info: request.inherited_session_info.clone(),
            parent_workflow_namespace_id: parent.namespace_id,
            parent_workflow_namespace: parent.namespace,
            parent_workflow_execution: parent.execution,
            parent_initiated_event_id: parent.initiated_id,
            parent_initiated_event_version: parent.initiated_version,
            ..Default::default()
        };
        let mut event = self.create(attributes, start_time);
        event.user_metadata = req.user_metadata;
        event.links = req.links;
        self.add(event).0
    }

    /// Adds an event that older SDKs, which do not know its type, may skip.
    pub fn record_ignorable(&mut self, attributes: impl super::EventAttributes) -> HistoryEvent {
        let mut event = self.create(attributes, self.now());
        event.worker_may_ignore = true;
        self.add(event).0
    }

    pub fn add_workflow_execution_update_accepted(
        &mut self,
        protocol_instance_id: String,
        accepted_request_message_id: String,
        accepted_request_sequencing_event_id: i64,
        accepted_request: Option<Request>,
    ) -> (HistoryEvent, i64) {
        let links = accepted_request
            .iter()
            .flat_map(|request| &request.completion_callbacks)
            .filter(|callback| matches!(callback.variant, Some(Variant::Nexus(_))))
            .flat_map(|callback| callback.links.clone())
            .collect();
        let attributes = history::WorkflowExecutionUpdateAcceptedEventAttributes {
            protocol_instance_id,
            accepted_request_message_id,
            accepted_request_sequencing_event_id,
            accepted_request,
        };
        let mut event = self.create(attributes, self.now());
        event.links = links;
        self.add(event)
    }

    /// `target` is the virtual time to move to, if any. It never lies before the event.
    pub fn add_time_skipping_transitioned(
        &mut self,
        target: Option<Time>,
        disabled_after_fast_forward: bool,
    ) -> HistoryEvent {
        let now = self.now();
        let mut event = self.create(
            history::WorkflowExecutionTimeSkippingTransitionedEventAttributes {
                target_time: target
                    .filter(|target| !time::is_zero(*target))
                    .map(|target| to_proto(target.max(now))),
                disabled_after_fast_forward,
                wall_clock_time: Some(to_proto(now)),
            },
            now,
        );
        event.worker_may_ignore = true;
        self.add(event).0
    }
}

pub fn activity_task_scheduled(
    workflow_task_completed_event_id: i64,
    command: command::ScheduleActivityTaskCommandAttributes,
) -> history::ActivityTaskScheduledEventAttributes {
    history::ActivityTaskScheduledEventAttributes {
        activity_id: command.activity_id,
        activity_type: command.activity_type,
        task_queue: command.task_queue,
        header: command.header,
        input: command.input,
        schedule_to_close_timeout: command.schedule_to_close_timeout,
        schedule_to_start_timeout: command.schedule_to_start_timeout,
        start_to_close_timeout: command.start_to_close_timeout,
        heartbeat_timeout: command.heartbeat_timeout,
        workflow_task_completed_event_id,
        retry_policy: command.retry_policy,
        use_workflow_build_id: command.use_workflow_build_id,
        priority: command.priority,
        session_options: command.session_options,
    }
}

pub fn workflow_execution_continued_as_new(
    workflow_task_completed_event_id: i64,
    new_execution_run_id: String,
    command: command::ContinueAsNewWorkflowExecutionCommandAttributes,
) -> history::WorkflowExecutionContinuedAsNewEventAttributes {
    history::WorkflowExecutionContinuedAsNewEventAttributes {
        new_execution_run_id,
        workflow_type: command.workflow_type,
        task_queue: command.task_queue,
        input: command.input,
        workflow_run_timeout: command.workflow_run_timeout,
        workflow_task_timeout: command.workflow_task_timeout,
        workflow_task_completed_event_id,
        backoff_start_interval: command.backoff_start_interval,
        initiator: command.initiator,
        failure: command.failure,
        last_completion_result: command.last_completion_result,
        header: command.header,
        memo: filter_nil_memo(command.memo),
        search_attributes: filter_nil_search_attributes(command.search_attributes),
        inherit_build_id: command.inherit_build_id,
        // Go does not record command.initial_versioning_behavior here.
        ..Default::default()
    }
}

pub fn start_child_workflow_execution_initiated(
    workflow_task_completed_event_id: i64,
    command: command::StartChildWorkflowExecutionCommandAttributes,
    target_namespace_id: String,
    time_skipping_config: Option<TimeSkippingConfig>,
    time_skipping_state_propagation: Option<TimeSkippingStatePropagation>,
) -> history::StartChildWorkflowExecutionInitiatedEventAttributes {
    history::StartChildWorkflowExecutionInitiatedEventAttributes {
        namespace: command.namespace,
        namespace_id: target_namespace_id,
        workflow_id: command.workflow_id,
        workflow_type: command.workflow_type,
        task_queue: command.task_queue,
        input: command.input,
        workflow_execution_timeout: command.workflow_execution_timeout,
        workflow_run_timeout: command.workflow_run_timeout,
        workflow_task_timeout: command.workflow_task_timeout,
        parent_close_policy: command.parent_close_policy,
        control: command.control,
        workflow_task_completed_event_id,
        workflow_id_reuse_policy: command.workflow_id_reuse_policy,
        retry_policy: command.retry_policy,
        cron_schedule: command.cron_schedule,
        header: command.header,
        memo: filter_nil_memo(command.memo),
        search_attributes: filter_nil_search_attributes(command.search_attributes),
        inherit_build_id: command.inherit_build_id,
        priority: command.priority,
        time_skipping_config,
        time_skipping_state_propagation,
        versioning_override: override_to_v32(command.versioning_override.as_ref()),
    }
}

pub fn request_cancel_external_initiated(
    workflow_task_completed_event_id: i64,
    command: command::RequestCancelExternalWorkflowExecutionCommandAttributes,
    target_namespace_id: String,
) -> history::RequestCancelExternalWorkflowExecutionInitiatedEventAttributes {
    history::RequestCancelExternalWorkflowExecutionInitiatedEventAttributes {
        workflow_task_completed_event_id,
        namespace: command.namespace,
        namespace_id: target_namespace_id,
        workflow_execution: Some(WorkflowExecution {
            workflow_id: command.workflow_id,
            run_id: command.run_id,
        }),
        control: command.control,
        child_workflow_only: command.child_workflow_only,
        reason: command.reason,
    }
}

pub fn signal_external_initiated(
    workflow_task_completed_event_id: i64,
    command: command::SignalExternalWorkflowExecutionCommandAttributes,
    target_namespace_id: String,
) -> history::SignalExternalWorkflowExecutionInitiatedEventAttributes {
    history::SignalExternalWorkflowExecutionInitiatedEventAttributes {
        workflow_task_completed_event_id,
        namespace: command.namespace,
        namespace_id: target_namespace_id,
        workflow_execution: Some(command.execution.unwrap_or_default()),
        signal_name: command.signal_name,
        input: command.input,
        control: command.control,
        child_workflow_only: command.child_workflow_only,
        header: command.header,
    }
}

pub fn marker_recorded(
    workflow_task_completed_event_id: i64,
    command: command::RecordMarkerCommandAttributes,
) -> history::MarkerRecordedEventAttributes {
    history::MarkerRecordedEventAttributes {
        marker_name: command.marker_name,
        details: command.details,
        workflow_task_completed_event_id,
        header: command.header,
        failure: command.failure,
    }
}

/// `payload.isNilPayload`: values that delete a memo field or search attribute.
fn is_nil_payload(payload: &Payload) -> bool {
    matches!(payload.data.as_ref(), b"" | b"null" | b"[]")
}

/// `payload.MergeMapOfPayload`: adds `src` to `dst`; nil payloads delete the key.
pub fn merge_payloads(dst: &mut BTreeMap<String, Payload>, src: &BTreeMap<String, Payload>) {
    for (key, payload) in src {
        if is_nil_payload(payload) {
            dst.remove(key);
        } else {
            dst.insert(key.clone(), payload.clone());
        }
    }
}

pub fn filter_nil_memo(memo: Option<Memo>) -> Option<Memo> {
    let mut memo = memo?;
    memo.fields.retain(|_, payload| !is_nil_payload(payload));
    (!memo.fields.is_empty()).then_some(memo)
}

pub fn filter_nil_search_attributes(
    attributes: Option<SearchAttributes>,
) -> Option<SearchAttributes> {
    let mut attributes = attributes?;
    attributes
        .indexed_fields
        .retain(|_, payload| !is_nil_payload(payload));
    (!attributes.indexed_fields.is_empty()).then_some(attributes)
}

/// `worker_versioning.ConvertOverrideToV32`: moves the deprecated fields to `override`.
pub fn override_to_v32(source: Option<&VersioningOverride>) -> Option<VersioningOverride> {
    let source = source?;
    let converted = match (&source.r#override, source.behavior()) {
        (Some(current), _) => current.clone(),
        (None, VersioningBehavior::AutoUpgrade) => Override::AutoUpgrade(true),
        (None, VersioningBehavior::Pinned) => Override::Pinned(PinnedOverride {
            behavior: PinnedOverrideBehavior::Pinned as i32,
            version: if source.pinned_version.is_empty() {
                source.deployment.as_ref().map(version_from_deployment)
            } else {
                version_from_string(&source.pinned_version)
            },
        }),
        (None, VersioningBehavior::Unspecified) => return None,
    };
    Some(VersioningOverride {
        r#override: Some(converted),
        ..Default::default()
    })
}

pub fn version_from_deployment(deployment: &Deployment) -> WorkerDeploymentVersion {
    WorkerDeploymentVersion {
        build_id: deployment.build_id.clone(),
        deployment_name: deployment.series_name.clone(),
    }
}

/// `ExternalWorkerDeploymentVersionFromStringV31`: `<deployment>.<build>` or `<deployment>:<build>`,
/// split at whichever delimiter comes first. Unversioned and invalid strings have no version.
pub fn version_from_string(version: &str) -> Option<WorkerDeploymentVersion> {
    if version == "__unversioned__" {
        return None;
    }
    let (deployment_name, build_id) = version.split_once(['.', ':'])?;
    (!deployment_name.is_empty() && !build_id.is_empty()).then(|| WorkerDeploymentVersion {
        build_id: build_id.to_owned(),
        deployment_name: deployment_name.to_owned(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn payload(data: &'static str) -> Payload {
        Payload {
            data: data.into(),
            ..Default::default()
        }
    }

    #[test]
    fn nil_payloads_are_filtered() {
        let fields = |entries: &[(&str, &'static str)]| SearchAttributes {
            indexed_fields: entries
                .iter()
                .map(|(key, data)| ((*key).to_owned(), payload(data)))
                .collect(),
        };
        let all_nil = fields(&[("a", ""), ("b", "null"), ("c", "[]")]);
        assert_eq!(filter_nil_search_attributes(Some(all_nil)), None);
        assert_eq!(filter_nil_search_attributes(Some(fields(&[]))), None);
        assert_eq!(
            filter_nil_search_attributes(Some(fields(&[("a", ""), ("d", "1")]))),
            Some(fields(&[("d", "1")]))
        );
    }

    #[test]
    fn deployment_versions() {
        let version = |name: &str, build: &str| {
            Some(WorkerDeploymentVersion {
                build_id: build.to_owned(),
                deployment_name: name.to_owned(),
            })
        };
        assert_eq!(
            version_from_string("dep.build:1"),
            version("dep", "build:1")
        );
        assert_eq!(
            version_from_string("dep:build.1"),
            version("dep", "build.1")
        );
        for invalid in ["", "__unversioned__", "dep", ".build", "dep."] {
            assert_eq!(version_from_string(invalid), None, "{invalid}");
        }
    }

    #[test]
    fn deprecated_overrides_are_converted() {
        let convert = |source: VersioningOverride| override_to_v32(Some(&source));
        assert_eq!(override_to_v32(None), None);
        assert_eq!(convert(VersioningOverride::default()), None);
        assert_eq!(
            convert(VersioningOverride {
                behavior: VersioningBehavior::AutoUpgrade as i32,
                ..Default::default()
            }),
            Some(VersioningOverride {
                r#override: Some(Override::AutoUpgrade(true)),
                ..Default::default()
            })
        );
        assert_eq!(
            convert(VersioningOverride {
                behavior: VersioningBehavior::Pinned as i32,
                pinned_version: "dep.build".to_owned(),
                ..Default::default()
            }),
            Some(VersioningOverride {
                r#override: Some(Override::Pinned(PinnedOverride {
                    behavior: PinnedOverrideBehavior::Pinned as i32,
                    version: version_from_string("dep.build"),
                })),
                ..Default::default()
            })
        );
    }
}
