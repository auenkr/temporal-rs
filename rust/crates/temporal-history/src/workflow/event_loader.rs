//! Reads events that mutable state only knows by ID, through the cache of the shard.

use std::sync::Arc;

use temporal_common::error::ErrorKind;
use temporal_persistence::PersistenceError;
use temporal_proto::temporal::api::enums::v1::{EventType, WorkflowExecutionStatus as Status};
use temporal_proto::temporal::api::history::v1::{
    HistoryEvent, WorkflowExecutionUpdateCompletedEventAttributes,
};
use temporal_proto::temporal::server::api::enums::v1::WorkflowExecutionState as State;
use temporal_proto::temporal::server::api::persistence::v1::update_info::Value;

use super::mutable_state::MutableState;
use super::pending::missing;
use crate::constants::FIRST_EVENT_ID;
use crate::error::{Error, Result};
use crate::events::{EventCache, EventKey};
use crate::history_builder::EventAttributes;
use crate::time::{Time, from_proto_timestamp};

#[derive(Clone)]
pub struct EventLoader {
    pub cache: Arc<EventCache>,
    pub shard_id: i32,
    /// Changes whenever a host acquires the shard, so that it does not see events which it cached
    /// before another host wrote to the run.
    pub shard_uuid: String,
}

impl EventLoader {
    pub async fn start_event(&self, state: &MutableState) -> Result<Arc<HistoryEvent>> {
        let key = self.key(state, FIRST_EVENT_ID, state.start_version()?);
        let event = self.load(state, &key, FIRST_EVENT_ID).await;
        event.map_err(|error| if_not_found(error, "unable to get workflow start event"))
    }

    /// The event that ended the run.
    pub async fn completion_event(&self, state: &MutableState) -> Result<Arc<HistoryEvent>> {
        let missing = "unable to get workflow completion event";
        if state.execution_state().state() != State::Completed {
            return Err(Error::internal(missing));
        }
        let event_id = state.next_event_id() - 1;
        let key = self.key(state, event_id, state.event_version(event_id)?);
        let batch_id = state.execution_info().completion_event_batch_id;
        let event = match self.load(state, &key, batch_id).await {
            Err(error) if is_not_found(&error) || is_internal(&error) => {
                self.last_termination(state).await?.ok_or(error)
            }
            result => result,
        };
        event.map_err(|error| if_not_found(error, missing))
    }

    /// Finds a terminated event without the ID of its batch, which old servers did not store
    /// correctly.
    async fn last_termination(&self, state: &MutableState) -> Result<Option<Arc<HistoryEvent>>> {
        if state.execution_state().status() != Status::Terminated {
            return Ok(None);
        }
        let batch = self
            .cache
            .reader()
            .read_last_history_batch(
                self.shard_id,
                state.current_branch_token()?,
                state.next_event_id(),
                state.execution_info().last_first_event_txn_id,
            )
            .await;
        let missing = "unable to get workflow completion event";
        let batch = batch.map_err(|error| if_not_found(error, missing))?;
        let is_termination =
            |event: &HistoryEvent| event.event_type() == EventType::WorkflowExecutionTerminated;
        Ok(batch.into_iter().find(is_termination).map(Arc::new))
    }

    pub async fn close_time(&self, state: &MutableState) -> Result<Time> {
        let close_time = state.execution_info().close_time;
        if state.execution_state().state() == State::Completed && close_time.is_none() {
            let event = self.completion_event(state).await?;
            return Ok(from_proto_timestamp(event.event_time.as_ref()));
        }
        Ok(from_proto_timestamp(close_time.as_ref()))
    }

    pub async fn activity_scheduled_event(
        &self,
        state: &MutableState,
        scheduled_event_id: i64,
    ) -> Result<Arc<HistoryEvent>> {
        let ai = state.pending().activity(scheduled_event_id);
        let batch_id = ai
            .ok_or_else(|| missing("activity"))?
            .scheduled_event_batch_id;
        let missing = "unable to get activity scheduled event";
        self.pending_event(state, scheduled_event_id, batch_id, missing)
            .await
    }

    pub async fn child_initiated_event(
        &self,
        state: &MutableState,
        initiated_event_id: i64,
    ) -> Result<Arc<HistoryEvent>> {
        let child = state.pending().child(initiated_event_id);
        let batch_id = child
            .ok_or_else(|| missing("child workflow"))?
            .initiated_event_batch_id;
        let missing = "unable to get child workflow initiated event";
        self.pending_event(state, initiated_event_id, batch_id, missing)
            .await
    }

    pub async fn request_cancel_initiated_event(
        &self,
        state: &MutableState,
        initiated_event_id: i64,
    ) -> Result<Arc<HistoryEvent>> {
        let info = state.pending().request_cancels().items();
        let batch_id = info
            .get(&initiated_event_id)
            .ok_or_else(|| missing("request cancel"))?
            .initiated_event_batch_id;
        let missing = "unable to get request cancel info";
        self.pending_event(state, initiated_event_id, batch_id, missing)
            .await
    }

    pub async fn signal_initiated_event(
        &self,
        state: &MutableState,
        initiated_event_id: i64,
    ) -> Result<Arc<HistoryEvent>> {
        let info = state.pending().signals().items();
        let batch_id = info
            .get(&initiated_event_id)
            .ok_or_else(|| missing("signal"))?
            .initiated_event_batch_id;
        let missing = "unable to get signal initiated event";
        self.pending_event(state, initiated_event_id, batch_id, missing)
            .await
    }

    /// An event of the current branch.
    pub async fn event(
        &self,
        state: &MutableState,
        event_id: i64,
        batch_id: i64,
    ) -> Result<Arc<HistoryEvent>> {
        let key = self.key(state, event_id, state.event_version(event_id)?);
        self.load(state, &key, batch_id).await
    }

    /// The event with the outcome of an update. Fails with `NotFound` if there is no such update.
    pub async fn completed_update(
        &self,
        state: &MutableState,
        update_id: &str,
    ) -> Result<WorkflowExecutionUpdateCompletedEventAttributes> {
        let update = state.execution_info().update_infos.get(update_id);
        let update = update.ok_or_else(|| Error::not_found("update not found"))?;
        let Some(Value::Completion(completion)) = &update.value else {
            return Err(Error::internal("update has not completed"));
        };
        let version = state.event_version(completion.event_id)?;
        let key = self.key(state, completion.event_id, version);
        let event = self.load(state, &key, completion.event_batch_id).await?;
        WorkflowExecutionUpdateCompletedEventAttributes::of(&event)
            .cloned()
            .map_err(|_| {
                Error::internal("event pointer does not reference an update completed event")
            })
    }

    async fn pending_event(
        &self,
        state: &MutableState,
        event_id: i64,
        batch_id: i64,
        missing: &str,
    ) -> Result<Arc<HistoryEvent>> {
        let key = self.key(state, event_id, state.event_version(event_id)?);
        let event = self.load(state, &key, batch_id).await;
        event.map_err(|error| if_not_found(error, missing))
    }

    fn key(&self, state: &MutableState, event_id: i64, version: i64) -> EventKey {
        let workflow = state.workflow_key();
        EventKey {
            namespace_id: workflow.namespace_id,
            workflow_id: workflow.workflow_id,
            run_id: workflow.run_id,
            event_id,
            version,
            shard_uuid: self.shard_uuid.clone(),
        }
    }

    async fn load(
        &self,
        state: &MutableState,
        key: &EventKey,
        batch_id: i64,
    ) -> Result<Arc<HistoryEvent>> {
        let branch_token = state.current_branch_token()?;
        self.cache
            .get(self.shard_id, key, batch_id, branch_token)
            .await
    }
}

pub(crate) fn is_not_found(error: &Error) -> bool {
    match error {
        Error::Service(error) => matches!(error.kind(), ErrorKind::NotFound(_)),
        Error::Persistence(error) => matches!(error, PersistenceError::NotFound(_)),
        _ => false,
    }
}

fn is_internal(error: &Error) -> bool {
    match error {
        Error::Service(error) => matches!(error.kind(), ErrorKind::Internal),
        Error::Persistence(error) => matches!(error, PersistenceError::Internal(_)),
        _ => false,
    }
}

fn if_not_found(error: Error, message: &str) -> Error {
    if is_not_found(&error) {
        Error::internal(message)
    } else {
        error
    }
}
