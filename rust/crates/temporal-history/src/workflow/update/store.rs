//! What updates need from mutable state.

use async_trait::async_trait;
use temporal_proto::temporal::api::failure::v1::Failure;
use temporal_proto::temporal::api::history::v1::workflow_execution_options_updated_event_attributes::WorkflowUpdateOptionsUpdate;
use temporal_proto::temporal::api::history::v1::{
    WorkflowExecutionOptionsUpdatedEventAttributes, WorkflowExecutionUpdateCompletedEventAttributes,
};
use temporal_proto::temporal::api::nexus::v1::PropagatedSerializationContext;
use temporal_proto::temporal::api::update::v1::{Request, Response};
use temporal_proto::temporal::server::api::persistence::v1::UpdateInfo;

use crate::effect::{Controller, Effect};
use crate::error::Result;
use crate::workflow::event_loader::EventLoader;
use crate::workflow::mutable_state::MutableState;

/// Reads the updates that are part of the history.
#[async_trait]
pub trait UpdateStore: Send + Sync {
    /// In the order of their events.
    fn updates(&self) -> Vec<(&str, &UpdateInfo)>;
    /// Fails with `NotFound` if there is no such update.
    async fn completed_update(
        &self,
        update_id: &str,
    ) -> Result<WorkflowExecutionUpdateCompletedEventAttributes>;
    fn nexus_context(&self, update_id: &str) -> Option<PropagatedSerializationContext>;
    fn current_version(&self) -> i64;
    fn is_running(&self) -> bool;
}

/// Writes events, whose transaction then runs the effects.
pub trait EventStore: Controller {
    /// Returns the ID of the event.
    fn add_accepted(
        &mut self,
        update_id: &str,
        request_message_id: &str,
        request_sequencing_event_id: i64,
        request: Option<Request>,
    ) -> Result<i64>;
    fn add_completed(&mut self, accepted_event_id: i64, response: Response) -> Result<()>;
    /// Adds an options updated event with callbacks of another request.
    fn add_callbacks(&mut self, options: WorkflowUpdateOptionsUpdate) -> Result<()>;
    fn can_add_event(&self) -> bool;
    /// The worker rejected the update. Informs callbacks that were stored with its admission.
    fn reject(&mut self, update_id: &str, failure: Option<&Failure>) -> Result<()>;
    fn has_callbacks(&self, update_id: &str, request_id: &str) -> Result<bool>;
}

pub struct StoredUpdates<'a> {
    pub state: &'a MutableState,
    pub events: &'a EventLoader,
}

#[async_trait]
impl UpdateStore for StoredUpdates<'_> {
    fn updates(&self) -> Vec<(&str, &UpdateInfo)> {
        self.state.updates_by_event()
    }

    async fn completed_update(
        &self,
        update_id: &str,
    ) -> Result<WorkflowExecutionUpdateCompletedEventAttributes> {
        self.events.completed_update(self.state, update_id).await
    }

    fn nexus_context(&self, update_id: &str) -> Option<PropagatedSerializationContext> {
        let updates = &self.state.execution_info().update_infos;
        updates.get(update_id)?.nexus_serialization_context.clone()
    }

    fn current_version(&self) -> i64 {
        self.state.current_version()
    }

    fn is_running(&self) -> bool {
        self.state.is_running()
    }
}

/// Go's `workflow.WithEffects`.
pub struct WithEffects<'a> {
    pub state: &'a mut MutableState,
    pub effects: &'a mut (dyn Controller + Send),
}

impl Controller for WithEffects<'_> {
    fn on_after_commit(&mut self, effect: Effect) {
        self.effects.on_after_commit(effect);
    }

    fn on_after_rollback(&mut self, effect: Effect) {
        self.effects.on_after_rollback(effect);
    }
}

impl EventStore for WithEffects<'_> {
    fn add_accepted(
        &mut self,
        update_id: &str,
        request_message_id: &str,
        request_sequencing_event_id: i64,
        request: Option<Request>,
    ) -> Result<i64> {
        let event = self.state.add_workflow_execution_update_accepted(
            update_id,
            request_message_id,
            request_sequencing_event_id,
            request,
        )?;
        Ok(event.event_id)
    }

    fn add_completed(&mut self, accepted_event_id: i64, response: Response) -> Result<()> {
        self.state
            .add_workflow_execution_update_completed(accepted_event_id, response)?;
        Ok(())
    }

    fn add_callbacks(&mut self, options: WorkflowUpdateOptionsUpdate) -> Result<()> {
        let attributes = WorkflowExecutionOptionsUpdatedEventAttributes {
            workflow_update_options: vec![options],
            ..Default::default()
        };
        self.state
            .add_workflow_execution_options_updated(attributes, Vec::new())?;
        Ok(())
    }

    fn can_add_event(&self) -> bool {
        self.state.is_running()
    }

    /// Only CHASM stores callbacks of updates, and runs with CHASM nodes are refused.
    fn reject(&mut self, _: &str, _: Option<&Failure>) -> Result<()> {
        Ok(())
    }

    fn has_callbacks(&self, update_id: &str, request_id: &str) -> Result<bool> {
        if self.state.stores_update_callbacks() {
            self.state.has_update_attachment(update_id, request_id)
        } else {
            Ok(self.state.has_request_id(request_id))
        }
    }
}
