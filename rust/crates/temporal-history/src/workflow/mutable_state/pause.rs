//! Pause of the whole workflow. Pauses of single activities are in `activities.rs`.

use temporal_proto::temporal::api::enums::v1::{
    WorkflowExecutionStatus as Status, WorkflowTaskFailedCause,
};
use temporal_proto::temporal::api::history::v1::{
    HistoryEvent, WorkflowExecutionPausedEventAttributes, WorkflowExecutionUnpausedEventAttributes,
};
use temporal_proto::temporal::server::api::persistence::v1::WorkflowPauseInfo;

use super::MutableState;
use crate::error::Result;
use crate::history_builder::EventAttributes;
use crate::time::from_proto_timestamp;

const PAUSED: &str = "add-workflow-paused-event";
const UNPAUSED: &str = "add-workflow-unpaused-event";

impl MutableState {
    pub fn add_workflow_execution_paused(
        &mut self,
        attributes: WorkflowExecutionPausedEventAttributes,
    ) -> Result<HistoryEvent> {
        self.check_mutability(PAUSED)?;
        let event = self.history.record_ignorable(attributes);
        self.apply_workflow_execution_paused(&event)?;
        Ok(event)
    }

    pub fn apply_workflow_execution_paused(&mut self, event: &HistoryEvent) -> Result<()> {
        let attributes = WorkflowExecutionPausedEventAttributes::of(event)?;
        self.update_state_status(self.execution_state.state(), Status::Paused)?;
        let info = WorkflowPauseInfo {
            pause_time: event.event_time,
            identity: attributes.identity.clone(),
            reason: attributes.reason.clone(),
            request_id: attributes.request_id.clone(),
        };
        self.base_size += prost::Message::encoded_len(&info) as i64;
        self.execution_info.pause_info = Some(info);
        // The new stamp invalidates the tasks of the activities.
        self.restamp_activities(false)?;
        if !self.has_started_workflow_task()
            && let Some(task) = self.pending_workflow_task()
        {
            let cause = WorkflowTaskFailedCause::WorkflowPauseRequestedBeforeTaskStarted;
            self.force_fail_workflow_task(task, cause)?;
            self.execution_info.workflow_task_attempt = 1;
        }
        self.update_pause_info()
    }

    /// The caller schedules the next workflow task.
    pub fn add_workflow_execution_unpaused(
        &mut self,
        attributes: WorkflowExecutionUnpausedEventAttributes,
    ) -> Result<HistoryEvent> {
        self.check_mutability(UNPAUSED)?;
        let event = self.history.record_ignorable(attributes);
        self.apply_workflow_execution_unpaused()?;
        Ok(event)
    }

    pub fn apply_workflow_execution_unpaused(&mut self) -> Result<()> {
        self.update_state_status(self.execution_state.state(), Status::Running)?;
        if let Some(info) = self.execution_info.pause_info.take() {
            self.base_size -= prost::Message::encoded_len(&info) as i64;
        }
        self.restamp_activities(true)?;
        self.update_pause_info()
    }

    fn restamp_activities(&mut self, dispatch: bool) -> Result<()> {
        for id in self.pending.activities().ids() {
            self.pending
                .change_and_sync_activity(id, |ai| ai.stamp += 1)?;
            if !dispatch {
                continue;
            }
            let ai = self.pending_activity(id)?;
            if from_proto_timestamp(ai.scheduled_time.as_ref()) > self.now() {
                self.generate_activity_retry_task(id)?;
            } else {
                self.generate_activity_tasks(id)?;
            }
        }
        Ok(())
    }
}
