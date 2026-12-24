//! Signals, requests to cancel or signal other workflows, markers, and changes of the search
//! attributes and the memo.

use temporal_proto::temporal::api::command::v1::{
    ModifyWorkflowPropertiesCommandAttributes, RecordMarkerCommandAttributes,
    RequestCancelExternalWorkflowExecutionCommandAttributes,
    SignalExternalWorkflowExecutionCommandAttributes,
    UpsertWorkflowSearchAttributesCommandAttributes,
};
use temporal_proto::temporal::api::common::v1::{Link, WorkflowExecution};
use temporal_proto::temporal::api::enums::v1::{
    CancelExternalWorkflowExecutionFailedCause, SignalExternalWorkflowExecutionFailedCause,
};
use temporal_proto::temporal::api::history::v1::{
    ExternalWorkflowExecutionCancelRequestedEventAttributes,
    ExternalWorkflowExecutionSignaledEventAttributes, HistoryEvent,
    RequestCancelExternalWorkflowExecutionFailedEventAttributes,
    RequestCancelExternalWorkflowExecutionInitiatedEventAttributes,
    SignalExternalWorkflowExecutionFailedEventAttributes,
    SignalExternalWorkflowExecutionInitiatedEventAttributes,
    UpsertWorkflowSearchAttributesEventAttributes, WorkflowExecutionSignaledEventAttributes,
    WorkflowPropertiesModifiedEventAttributes,
};
use temporal_proto::temporal::server::api::persistence::v1::{RequestCancelInfo, SignalInfo};

use super::{MutableState, invalid_action};
use crate::constants::EMPTY_EVENT_ID;
use crate::error::{Error, Result};
use crate::history_builder::{EventAttributes, factory};
use crate::tasks::{ExternalTarget, TaskKind};
use crate::time;

const SIGNALED: &str = "add-workflow-signaled-event";
const MARKER_RECORDED: &str = "add-workflow-marker-record-event";
const UPSERT_SEARCH_ATTRIBUTES: &str = "add-workflow-upsert-search-attributes-event";
const PROPERTIES_MODIFIED: &str = "add-workflow-properties-modified-event";
const CANCEL_INITIATED: &str = "add-externalworkflow-cancel-initiated-event";
const CANCEL_REQUESTED: &str = "add-externalworkflow-cancel-requested-event";
const CANCEL_FAILED: &str = "add-externalworkflow-cancel-failed-event";
const SIGNAL_INITIATED: &str = "add-externalworkflow-signal-initiated-event";
const SIGNAL_REQUESTED: &str = "add-externalworkflow-signal-requested-event";
const SIGNAL_FAILED: &str = "add-externalworkflow-signal-failed-event";

/// The workflow that another workflow wanted to cancel or signal.
#[derive(Clone, Debug, PartialEq)]
pub struct ExternalWorkflow {
    pub namespace: String,
    pub namespace_id: String,
    pub execution: WorkflowExecution,
}

impl MutableState {
    // Received signals

    pub fn add_workflow_execution_signaled(
        &mut self,
        attributes: WorkflowExecutionSignaledEventAttributes,
        links: Vec<Link>,
    ) -> Result<HistoryEvent> {
        self.check_mutability(SIGNALED)?;
        let mut event = self.history.create(attributes, self.now());
        event.links = links;
        let (event, _) = self.history.add(event);
        self.apply_workflow_execution_signaled();
        Ok(event)
    }

    /// Go can also link the signal with its sender in the CHASM tree, which is off by default.
    pub fn apply_workflow_execution_signaled(&mut self) {
        self.execution_info.signal_count += 1;
    }

    /// `AddSignalRequested`: a repeated signal with this request ID is a duplicate from now on.
    pub fn add_signal_requested(&mut self, request_id: &str) {
        self.pending.add_signal_request(request_id);
    }

    /// `DeleteSignalRequested`: the caller will not send the signal again.
    pub fn delete_signal_requested(&mut self, request_id: &str) {
        self.pending.delete_signal_request(request_id);
    }

    // Data of the workflow

    pub fn add_marker_recorded(
        &mut self,
        workflow_task_completed_event_id: i64,
        command: RecordMarkerCommandAttributes,
    ) -> Result<HistoryEvent> {
        self.check_mutability(MARKER_RECORDED)?;
        let attributes = factory::marker_recorded(workflow_task_completed_event_id, command);
        Ok(self.history.record(attributes).0)
    }

    pub fn add_upsert_search_attributes(
        &mut self,
        workflow_task_completed_event_id: i64,
        command: UpsertWorkflowSearchAttributesCommandAttributes,
    ) -> Result<HistoryEvent> {
        self.check_mutability(UPSERT_SEARCH_ATTRIBUTES)?;
        let attributes = UpsertWorkflowSearchAttributesEventAttributes {
            workflow_task_completed_event_id,
            search_attributes: command.search_attributes,
        };
        let (event, _) = self.history.record(attributes);
        self.apply_upsert_search_attributes(&event)?;
        self.generate_upsert_visibility_task();
        Ok(event)
    }

    pub fn apply_upsert_search_attributes(&mut self, event: &HistoryEvent) -> Result<()> {
        let attributes = UpsertWorkflowSearchAttributesEventAttributes::of(event)?;
        let fields = attributes.search_attributes.clone().unwrap_or_default();
        let before = self.execution_info.encoded_len() as i64;
        self.update_search_attributes(fields.indexed_fields);
        self.base_size += self.execution_info.encoded_len() as i64 - before;
        Ok(())
    }

    pub fn add_workflow_properties_modified(
        &mut self,
        workflow_task_completed_event_id: i64,
        command: ModifyWorkflowPropertiesCommandAttributes,
    ) -> Result<HistoryEvent> {
        self.check_mutability(PROPERTIES_MODIFIED)?;
        let attributes = WorkflowPropertiesModifiedEventAttributes {
            workflow_task_completed_event_id,
            upserted_memo: command.upserted_memo,
        };
        let (event, _) = self.history.record(attributes);
        self.apply_workflow_properties_modified(&event)?;
        self.generate_upsert_visibility_task();
        Ok(event)
    }

    pub fn apply_workflow_properties_modified(&mut self, event: &HistoryEvent) -> Result<()> {
        let attributes = WorkflowPropertiesModifiedEventAttributes::of(event)?;
        if let Some(memo) = &attributes.upserted_memo {
            let before = self.execution_info.encoded_len() as i64;
            self.update_memo(memo.fields.clone());
            self.base_size += self.execution_info.encoded_len() as i64 - before;
        }
        Ok(())
    }

    // Requests to cancel other workflows

    pub fn add_request_cancel_external_initiated(
        &mut self,
        workflow_task_completed_event_id: i64,
        cancel_request_id: String,
        command: RequestCancelExternalWorkflowExecutionCommandAttributes,
        target_namespace_id: String,
    ) -> Result<HistoryEvent> {
        self.check_mutability(CANCEL_INITIATED)?;
        let attributes = factory::request_cancel_external_initiated(
            workflow_task_completed_event_id,
            command,
            target_namespace_id,
        );
        let (event, batch_id) = self.history.record(attributes);
        self.apply_request_cancel_external_initiated(batch_id, &event, cancel_request_id);
        self.generate_request_cancel_external_tasks(&event)?;
        Ok(event)
    }

    pub fn apply_request_cancel_external_initiated(
        &mut self,
        batch_id: i64,
        event: &HistoryEvent,
        cancel_request_id: String,
    ) {
        self.pending.add_request_cancel(RequestCancelInfo {
            version: event.version,
            initiated_event_batch_id: batch_id,
            initiated_event_id: event.event_id,
            cancel_request_id,
            last_update_versioned_transition: None,
        });
        self.execution_info.request_cancel_external_count += 1;
        self.cache_event(event);
    }

    pub(super) fn generate_request_cancel_external_tasks(
        &mut self,
        event: &HistoryEvent,
    ) -> Result<()> {
        let attributes = RequestCancelExternalWorkflowExecutionInitiatedEventAttributes::of(event)?;
        let id = event.event_id;
        if !self.pending.request_cancels().items().contains_key(&id) {
            return Err(Error::internal(format!(
                "it could be a bug, cannot get pending request cancel external workflow: {id}"
            )));
        }
        let kind = TaskKind::CancelExecution {
            target: self.external_target(
                &attributes.namespace,
                &attributes.namespace_id,
                attributes.workflow_execution.as_ref(),
                attributes.child_workflow_only,
            )?,
            initiated_event_id: id,
            version: event.version,
        };
        self.add_task(self.new_task(time::ZERO, kind));
        Ok(())
    }

    fn external_target(
        &self,
        namespace: &str,
        namespace_id: &str,
        execution: Option<&WorkflowExecution>,
        child_workflow_only: bool,
    ) -> Result<ExternalTarget> {
        let execution = execution.cloned().unwrap_or_default();
        Ok(ExternalTarget {
            namespace_id: self.target_namespace_id(namespace, namespace_id)?,
            workflow_id: execution.workflow_id,
            run_id: execution.run_id,
            child_workflow_only,
        })
    }

    fn check_request_cancel(&self, action: &str, initiated_event_id: i64) -> Result<()> {
        self.check_mutability(action)?;
        let infos = self.pending.request_cancels().items();
        let is_known = infos.contains_key(&initiated_event_id);
        is_known.then_some(()).ok_or_else(|| invalid_action(action))
    }

    pub fn add_external_workflow_cancel_requested(
        &mut self,
        initiated_event_id: i64,
        target: ExternalWorkflow,
    ) -> Result<HistoryEvent> {
        self.check_request_cancel(CANCEL_REQUESTED, initiated_event_id)?;
        let attributes = ExternalWorkflowExecutionCancelRequestedEventAttributes {
            initiated_event_id,
            namespace: target.namespace,
            namespace_id: target.namespace_id,
            workflow_execution: Some(target.execution),
        };
        let (event, _) = self.history.record(attributes);
        self.pending.delete_request_cancel(initiated_event_id);
        Ok(event)
    }

    pub fn add_request_cancel_external_failed(
        &mut self,
        initiated_event_id: i64,
        target: ExternalWorkflow,
        cause: CancelExternalWorkflowExecutionFailedCause,
    ) -> Result<HistoryEvent> {
        self.check_request_cancel(CANCEL_FAILED, initiated_event_id)?;
        let attributes = RequestCancelExternalWorkflowExecutionFailedEventAttributes {
            cause: cause as i32,
            workflow_task_completed_event_id: EMPTY_EVENT_ID,
            namespace: target.namespace,
            namespace_id: target.namespace_id,
            workflow_execution: Some(target.execution),
            initiated_event_id,
            ..Default::default()
        };
        let (event, _) = self.history.record(attributes);
        self.pending.delete_request_cancel(initiated_event_id);
        Ok(event)
    }

    // Signals to other workflows

    pub fn add_signal_external_initiated(
        &mut self,
        workflow_task_completed_event_id: i64,
        signal_request_id: String,
        command: SignalExternalWorkflowExecutionCommandAttributes,
        target_namespace_id: String,
    ) -> Result<HistoryEvent> {
        self.check_mutability(SIGNAL_INITIATED)?;
        let attributes = factory::signal_external_initiated(
            workflow_task_completed_event_id,
            command,
            target_namespace_id,
        );
        let (event, batch_id) = self.history.record(attributes);
        self.apply_signal_external_initiated(batch_id, &event, signal_request_id);
        self.generate_signal_external_tasks(&event)?;
        Ok(event)
    }

    pub fn apply_signal_external_initiated(
        &mut self,
        batch_id: i64,
        event: &HistoryEvent,
        signal_request_id: String,
    ) {
        self.pending.add_signal(SignalInfo {
            version: event.version,
            initiated_event_batch_id: batch_id,
            initiated_event_id: event.event_id,
            request_id: signal_request_id,
            last_update_versioned_transition: None,
        });
        self.execution_info.signal_external_count += 1;
        self.cache_event(event);
    }

    pub(super) fn generate_signal_external_tasks(&mut self, event: &HistoryEvent) -> Result<()> {
        let attributes = SignalExternalWorkflowExecutionInitiatedEventAttributes::of(event)?;
        let id = event.event_id;
        if !self.pending.signals().items().contains_key(&id) {
            return Err(Error::internal(format!(
                "it could be a bug, cannot get pending signal external workflow: {id}"
            )));
        }
        let kind = TaskKind::SignalExecution {
            target: self.external_target(
                &attributes.namespace,
                &attributes.namespace_id,
                attributes.workflow_execution.as_ref(),
                attributes.child_workflow_only,
            )?,
            initiated_event_id: id,
            version: event.version,
        };
        self.add_task(self.new_task(time::ZERO, kind));
        Ok(())
    }

    fn check_signal(&self, action: &str, initiated_event_id: i64) -> Result<()> {
        self.check_mutability(action)?;
        let is_known = self
            .pending
            .signals()
            .items()
            .contains_key(&initiated_event_id);
        is_known.then_some(()).ok_or_else(|| invalid_action(action))
    }

    pub fn add_external_workflow_signaled(
        &mut self,
        initiated_event_id: i64,
        target: ExternalWorkflow,
        control: String,
    ) -> Result<HistoryEvent> {
        self.check_signal(SIGNAL_REQUESTED, initiated_event_id)?;
        let attributes = ExternalWorkflowExecutionSignaledEventAttributes {
            initiated_event_id,
            namespace: target.namespace,
            namespace_id: target.namespace_id,
            workflow_execution: Some(target.execution),
            control,
        };
        let (event, _) = self.history.record(attributes);
        self.pending.delete_signal(initiated_event_id);
        Ok(event)
    }

    pub fn add_signal_external_failed(
        &mut self,
        initiated_event_id: i64,
        target: ExternalWorkflow,
        control: String,
        cause: SignalExternalWorkflowExecutionFailedCause,
    ) -> Result<HistoryEvent> {
        self.check_signal(SIGNAL_FAILED, initiated_event_id)?;
        let attributes = SignalExternalWorkflowExecutionFailedEventAttributes {
            cause: cause as i32,
            workflow_task_completed_event_id: EMPTY_EVENT_ID,
            namespace: target.namespace,
            namespace_id: target.namespace_id,
            workflow_execution: Some(target.execution),
            initiated_event_id,
            control,
        };
        let (event, _) = self.history.record(attributes);
        self.pending.delete_signal(initiated_event_id);
        Ok(event)
    }
}
