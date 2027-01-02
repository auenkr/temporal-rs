//! Child workflows.

use temporal_proto::temporal::api::command::v1::StartChildWorkflowExecutionCommandAttributes;
use temporal_proto::temporal::api::common::v1::{Header, WorkflowExecution, WorkflowType};
use temporal_proto::temporal::api::enums::v1::StartChildWorkflowExecutionFailedCause;
use temporal_proto::temporal::api::history::v1::{
    ChildWorkflowExecutionCanceledEventAttributes, ChildWorkflowExecutionCompletedEventAttributes,
    ChildWorkflowExecutionFailedEventAttributes, ChildWorkflowExecutionStartedEventAttributes,
    ChildWorkflowExecutionTerminatedEventAttributes, ChildWorkflowExecutionTimedOutEventAttributes,
    HistoryEvent, StartChildWorkflowExecutionFailedEventAttributes,
    StartChildWorkflowExecutionInitiatedEventAttributes, WorkflowExecutionCanceledEventAttributes,
    WorkflowExecutionCompletedEventAttributes, WorkflowExecutionFailedEventAttributes,
    WorkflowExecutionTimedOutEventAttributes,
};
use temporal_proto::temporal::server::api::clock::v1::VectorClock;
use temporal_proto::temporal::server::api::persistence::v1::ChildExecutionInfo;

use super::{MutableState, invalid_action};
use crate::constants::EMPTY_EVENT_ID;
use crate::error::{Error, Result};
use crate::history_builder::{EventAttributes, factory};
use crate::tasks::TaskKind;
use crate::time;

const INITIATED: &str = "add-childworkflow-initiated-event";
const STARTED: &str = "add-childworkflow-started-event";
const INITIATION_FAILED: &str = "add-childworkflow-initiation-failed-event";
const COMPLETED: &str = "add-childworkflow-completed-event";
const FAILED: &str = "add-childworkflow-failed-event";
const CANCELED: &str = "add-childworkflow-canceled-event";
const TERMINATED: &str = "add-childworkflow-terminated-event";
const TIMED_OUT: &str = "add-childworkflow-timedout-event";

/// The event attributes that all close events of a child share.
macro_rules! child_closed {
    ($attributes:ident, $child:expr, $execution:expr $(, $field:ident: $value:expr)*) => {
        $attributes {
            namespace: $child.namespace.clone(),
            namespace_id: $child.namespace_id.clone(),
            workflow_execution: Some($execution),
            workflow_type: Some(WorkflowType {
                name: $child.workflow_type_name.clone(),
            }),
            initiated_event_id: $child.initiated_event_id,
            started_event_id: $child.started_event_id,
            $($field: $value,)*
        }
    };
}

impl MutableState {
    pub fn add_start_child_workflow_initiated(
        &mut self,
        workflow_task_completed_event_id: i64,
        command: StartChildWorkflowExecutionCommandAttributes,
        target_namespace_id: String,
    ) -> Result<HistoryEvent> {
        self.check_mutability(INITIATED)?;
        let (config, propagation) = self.child_clock(&target_namespace_id)?;
        if (config.is_some() || propagation.is_some())
            && ((!command.cron_schedule.is_empty()
                && propagation.is_none_or(|p| p.fast_forward_target_time.is_none()))
                || command
                    .retry_policy
                    .as_ref()
                    .is_some_and(|p| p.maximum_attempts <= 0))
        {
            return Err(Error::NotPorted("timed child chain"));
        }
        let attributes = factory::start_child_workflow_execution_initiated(
            workflow_task_completed_event_id,
            command,
            target_namespace_id,
            config,
            propagation,
        );
        let (event, batch_id) = self.history.record(attributes);
        self.apply_start_child_workflow_initiated(batch_id, &event)?;
        self.generate_child_workflow_tasks(event.event_id)?;
        Ok(event)
    }

    pub fn apply_start_child_workflow_initiated(
        &mut self,
        batch_id: i64,
        event: &HistoryEvent,
    ) -> Result<()> {
        let attributes = StartChildWorkflowExecutionInitiatedEventAttributes::of(event)?;
        if self.execution_info.time_skipping_info.is_some()
            && attributes.namespace_id != self.execution_info.namespace_id
        {
            return Err(Error::NotPorted("remote child clock"));
        }
        // The child is created only once, even if the task runs again.
        let create_request_id = format!(
            "{}:{}:{}",
            self.execution_state.run_id, event.event_id, event.version
        );
        self.pending.add_child(ChildExecutionInfo {
            version: event.version,
            initiated_event_id: event.event_id,
            initiated_event_batch_id: batch_id,
            started_event_id: EMPTY_EVENT_ID,
            started_workflow_id: attributes.workflow_id.clone(),
            create_request_id,
            namespace: attributes.namespace.clone(),
            namespace_id: attributes.namespace_id.clone(),
            workflow_type_name: attributes
                .workflow_type
                .as_ref()
                .map_or_else(String::new, |workflow_type| workflow_type.name.clone()),
            parent_close_policy: attributes.parent_close_policy,
            priority: attributes.priority.clone(),
            ..Default::default()
        });
        self.execution_info.child_execution_count += 1;
        self.cache_event(event);
        Ok(())
    }

    pub(super) fn generate_child_workflow_tasks(&mut self, initiated_event_id: i64) -> Result<()> {
        let child = self.pending.child(initiated_event_id).ok_or_else(|| {
            Error::internal(format!(
                "it could be a bug, cannot get pending child workflow: {initiated_event_id}"
            ))
        })?;
        let kind = TaskKind::StartChildExecution {
            target_namespace_id: self.target_namespace_id(&child.namespace, &child.namespace_id)?,
            target_workflow_id: child.started_workflow_id.clone(),
            initiated_event_id: child.initiated_event_id,
            version: child.version,
        };
        self.add_task(self.new_task(time::ZERO, kind));
        Ok(())
    }

    fn child_in_state(
        &self,
        action: &str,
        initiated_event_id: i64,
        started: bool,
    ) -> Result<&ChildExecutionInfo> {
        self.check_mutability(action)?;
        self.pending
            .child(initiated_event_id)
            .filter(|child| (child.started_event_id != EMPTY_EVENT_ID) == started)
            .ok_or_else(|| invalid_action(action))
    }

    /// `clock` is that of the shard that owns the child, after the start.
    pub fn add_child_workflow_started(
        &mut self,
        initiated_event_id: i64,
        execution: WorkflowExecution,
        workflow_type: Option<WorkflowType>,
        header: Option<Header>,
        clock: Option<VectorClock>,
    ) -> Result<HistoryEvent> {
        let child = self.child_in_state(STARTED, initiated_event_id, false)?;
        let attributes = ChildWorkflowExecutionStartedEventAttributes {
            namespace: child.namespace.clone(),
            namespace_id: child.namespace_id.clone(),
            initiated_event_id,
            workflow_execution: Some(execution),
            workflow_type,
            header,
        };
        let (event, _) = self.history.record(attributes);
        self.apply_child_workflow_started(&event, clock)?;
        Ok(event)
    }

    pub fn apply_child_workflow_started(
        &mut self,
        event: &HistoryEvent,
        clock: Option<VectorClock>,
    ) -> Result<()> {
        let attributes = ChildWorkflowExecutionStartedEventAttributes::of(event)?;
        let execution = attributes.workflow_execution.as_ref();
        let run_id = execution.map_or_else(String::new, |execution| execution.run_id.clone());
        self.pending
            .change_child(attributes.initiated_event_id, |child| {
                child.started_event_id = event.event_id;
                child.started_run_id = run_id;
                child.clock = clock;
            })
    }

    pub fn add_start_child_workflow_failed(
        &mut self,
        initiated_event_id: i64,
        cause: StartChildWorkflowExecutionFailedCause,
        initiated: &StartChildWorkflowExecutionInitiatedEventAttributes,
    ) -> Result<HistoryEvent> {
        let child = self.child_in_state(INITIATION_FAILED, initiated_event_id, false)?;
        let attributes = StartChildWorkflowExecutionFailedEventAttributes {
            namespace: child.namespace.clone(),
            namespace_id: child.namespace_id.clone(),
            workflow_id: initiated.workflow_id.clone(),
            workflow_type: initiated.workflow_type.clone(),
            cause: cause as i32,
            control: initiated.control.clone(),
            initiated_event_id,
            workflow_task_completed_event_id: EMPTY_EVENT_ID,
        };
        Ok(self.end_child(initiated_event_id, attributes))
    }

    pub fn add_child_workflow_completed(
        &mut self,
        initiated_event_id: i64,
        execution: WorkflowExecution,
        closed: WorkflowExecutionCompletedEventAttributes,
    ) -> Result<HistoryEvent> {
        let child = self.child_in_state(COMPLETED, initiated_event_id, true)?;
        let attributes = child_closed!(
            ChildWorkflowExecutionCompletedEventAttributes, child, execution,
            result: closed.result
        );
        Ok(self.end_child(initiated_event_id, attributes))
    }

    pub fn add_child_workflow_failed(
        &mut self,
        initiated_event_id: i64,
        execution: WorkflowExecution,
        closed: WorkflowExecutionFailedEventAttributes,
    ) -> Result<HistoryEvent> {
        let child = self.child_in_state(FAILED, initiated_event_id, true)?;
        let attributes = child_closed!(
            ChildWorkflowExecutionFailedEventAttributes, child, execution,
            failure: closed.failure,
            retry_state: closed.retry_state
        );
        Ok(self.end_child(initiated_event_id, attributes))
    }

    pub fn add_child_workflow_canceled(
        &mut self,
        initiated_event_id: i64,
        execution: WorkflowExecution,
        closed: WorkflowExecutionCanceledEventAttributes,
    ) -> Result<HistoryEvent> {
        let child = self.child_in_state(CANCELED, initiated_event_id, true)?;
        let attributes = child_closed!(
            ChildWorkflowExecutionCanceledEventAttributes, child, execution,
            details: closed.details
        );
        Ok(self.end_child(initiated_event_id, attributes))
    }

    pub fn add_child_workflow_terminated(
        &mut self,
        initiated_event_id: i64,
        execution: WorkflowExecution,
    ) -> Result<HistoryEvent> {
        let child = self.child_in_state(TERMINATED, initiated_event_id, true)?;
        let attributes = child_closed!(
            ChildWorkflowExecutionTerminatedEventAttributes,
            child,
            execution
        );
        Ok(self.end_child(initiated_event_id, attributes))
    }

    pub fn add_child_workflow_timed_out(
        &mut self,
        initiated_event_id: i64,
        execution: WorkflowExecution,
        closed: &WorkflowExecutionTimedOutEventAttributes,
    ) -> Result<HistoryEvent> {
        let child = self.child_in_state(TIMED_OUT, initiated_event_id, true)?;
        let attributes = child_closed!(
            ChildWorkflowExecutionTimedOutEventAttributes, child, execution,
            retry_state: closed.retry_state
        );
        Ok(self.end_child(initiated_event_id, attributes))
    }

    fn end_child(
        &mut self,
        initiated_event_id: i64,
        attributes: impl EventAttributes,
    ) -> HistoryEvent {
        let (event, _) = self.history.record(attributes);
        self.pending.delete_child(initiated_event_id);
        event
    }
}
