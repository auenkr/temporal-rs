//! Workflow updates that are part of the history. Updates that are not accepted yet only exist in
//! the update registry.

use prost::Message as _;
use temporal_proto::temporal::api::common::v1::Callback;
use temporal_proto::temporal::api::enums::v1::UpdateAdmittedEventOrigin;
use temporal_proto::temporal::api::history::v1::{
    HistoryEvent, WorkflowExecutionUpdateAcceptedEventAttributes,
    WorkflowExecutionUpdateAdmittedEventAttributes,
    WorkflowExecutionUpdateCompletedEventAttributes,
};
use temporal_proto::temporal::api::update::v1::{Request, Response};
use temporal_proto::temporal::server::api::persistence::v1::update_admission_info::{
    HistoryPointer, Location,
};
use temporal_proto::temporal::server::api::persistence::v1::update_info::Value;
use temporal_proto::temporal::server::api::persistence::v1::{
    UpdateAcceptanceInfo, UpdateAdmissionInfo, UpdateCompletionInfo, UpdateInfo,
};

use super::MutableState;
use crate::error::{Error, Result};
use crate::history_builder::EventAttributes;
use crate::workflow::update::event_id;

const ADMITTED: &str = "add-workflow-update-admitted-event";
const ACCEPTED: &str = "add-workflow-update-accepted-event";
const COMPLETED: &str = "add-workflow-update-completed-event";

impl MutableState {
    pub(crate) fn stores_update_callbacks(&self) -> bool {
        self.settings.chasm_callbacks && self.settings.workflow_update_callbacks
    }

    /// Only a reset and conflict resolution write this event, to keep updates that the worker has
    /// not seen yet.
    pub fn add_workflow_execution_update_admitted(
        &mut self,
        request: Request,
        origin: UpdateAdmittedEventOrigin,
    ) -> Result<HistoryEvent> {
        self.check_mutability(ADMITTED)?;
        let (event, batch_id) =
            self.history
                .record(WorkflowExecutionUpdateAdmittedEventAttributes {
                    request: Some(request),
                    origin: origin as i32,
                });
        self.apply_workflow_execution_update_admitted(batch_id, &event)?;
        Ok(event)
    }

    pub fn apply_workflow_execution_update_admitted(
        &mut self,
        batch_id: i64,
        event: &HistoryEvent,
    ) -> Result<()> {
        let attributes = WorkflowExecutionUpdateAdmittedEventAttributes::of(event)?;
        let request = attributes.request.as_ref();
        let update_id = request
            .and_then(|request| request.meta.as_ref())
            .map_or("", |meta| &meta.update_id);
        if self.execution_info.update_infos.contains_key(update_id) {
            return Err(Error::internal(format!(
                "Update ID {update_id} is already present in mutable state"
            )));
        }
        let pointer = HistoryPointer {
            event_id: event.event_id,
            event_batch_id: batch_id,
        };
        let value = Value::Admission(UpdateAdmissionInfo {
            location: Some(Location::HistoryPointer(pointer)),
        });
        self.set_update(update_id, value, request);
        self.cache_event(event);
        match request {
            Some(request) => self.attach_update_request(event, update_id, request),
            None => Ok(()),
        }
    }

    pub fn add_workflow_execution_update_accepted(
        &mut self,
        update_id: &str,
        request_message_id: &str,
        request_sequencing_event_id: i64,
        request: Option<Request>,
    ) -> Result<HistoryEvent> {
        self.check_mutability(ACCEPTED)?;
        let (event, _) = self.history.add_workflow_execution_update_accepted(
            update_id.to_owned(),
            request_message_id.to_owned(),
            request_sequencing_event_id,
            request,
        );
        self.apply_workflow_execution_update_accepted(&event)?;
        Ok(event)
    }

    pub fn apply_workflow_execution_update_accepted(&mut self, event: &HistoryEvent) -> Result<()> {
        let attributes = WorkflowExecutionUpdateAcceptedEventAttributes::of(event)?;
        // Missing if the update was admitted with an event, which has it.
        let request = attributes.accepted_request.as_ref();
        let value = Value::Acceptance(UpdateAcceptanceInfo {
            event_id: event.event_id,
        });
        self.set_update(&attributes.protocol_instance_id, value, request);
        self.cache_event(event);
        match request {
            Some(request) => {
                self.attach_update_request(event, &attributes.protocol_instance_id, request)
            }
            None => Ok(()),
        }
    }

    pub fn add_workflow_execution_update_completed(
        &mut self,
        accepted_event_id: i64,
        response: Response,
    ) -> Result<HistoryEvent> {
        self.check_mutability(COMPLETED)?;
        let (event, batch_id) =
            self.history
                .record(WorkflowExecutionUpdateCompletedEventAttributes {
                    meta: response.meta,
                    accepted_event_id,
                    outcome: response.outcome,
                });
        self.apply_workflow_execution_update_completed(batch_id, &event)?;
        Ok(event)
    }

    pub fn apply_workflow_execution_update_completed(
        &mut self,
        batch_id: i64,
        event: &HistoryEvent,
    ) -> Result<()> {
        let attributes = WorkflowExecutionUpdateCompletedEventAttributes::of(event)?;
        let update_id = attributes.meta.as_ref().map_or("", |meta| &meta.update_id);
        if !self.execution_info.update_infos.contains_key(update_id) {
            return Err(Error::invalid_argument(
                "WorkflowExecutionUpdateCompletedEvent doesn't have preceding \
                 WorkflowExecutionUpdateAcceptedEvent",
            ));
        }
        let value = Value::Completion(UpdateCompletionInfo {
            event_id: event.event_id,
            event_batch_id: batch_id,
        });
        self.set_update(update_id, value, None);
        self.cache_event(event);
        self.schedule_update_callbacks(Some(update_id))
    }

    pub(in crate::workflow) fn updates_by_event(&self) -> Vec<(&str, &UpdateInfo)> {
        let updates = self.execution_info.update_infos.iter();
        let mut updates: Vec<_> = updates.map(|(id, info)| (id.as_str(), info)).collect();
        updates.sort_by_key(|(_, info)| event_id(info));
        updates
    }

    /// Creates or changes the update. Without a request, an existing update keeps the context for
    /// Nexus that it has.
    fn set_update(&mut self, update_id: &str, value: Value, request: Option<&Request>) {
        let context = request.map(|r| r.propagated_nexus_serialization_context.clone());
        let info = &mut *self.execution_info;
        if let Some(update) = info.update_infos.get_mut(update_id) {
            let before = update.encoded_len() as i64;
            update.value = Some(value);
            if let Some(context) = context {
                update.nexus_serialization_context = context;
            }
            self.base_size += update.encoded_len() as i64 - before;
        } else {
            let update = UpdateInfo {
                value: Some(value),
                nexus_serialization_context: context.unwrap_or_default(),
                ..Default::default()
            };
            self.base_size += (update.encoded_len() + update_id.len()) as i64;
            info.update_infos.insert(update_id.to_owned(), update);
            info.update_count += 1;
        }
        self.updated_updates.insert(update_id.to_owned());
    }

    fn attach_update_request(
        &mut self,
        event: &HistoryEvent,
        id: &str,
        request: &Request,
    ) -> Result<()> {
        self.attach_request_to_update(
            event,
            id,
            &request.request_id,
            &request.completion_callbacks,
        )
    }

    pub(super) fn attach_request_to_update(
        &mut self,
        event: &HistoryEvent,
        id: &str,
        request_id: &str,
        callbacks: &[Callback],
    ) -> Result<()> {
        if !callbacks.is_empty() && self.stores_update_callbacks() {
            self.register_update_callbacks(event, id, request_id, callbacks)?;
            if !self.settings.mirror_update_callback_ids || self.has_request_id(request_id) {
                return Ok(());
            }
        }
        if !request_id.is_empty() {
            self.attach_request_id(request_id, event.event_type(), event.event_id);
            if event.event_id == super::BUFFERED_EVENT_ID
                && self.stores_update_callbacks()
                && !callbacks.is_empty()
                && let Some(index) = self.history.last_buffered_event_index()
                && let Some(info) = self.execution_state.request_ids.get_mut(request_id)
            {
                info.buffered_event_position = index + 1;
            }
        }
        Ok(())
    }
}
