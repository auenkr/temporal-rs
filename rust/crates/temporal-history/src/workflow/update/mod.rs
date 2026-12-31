//! Updates of a workflow from their admission to their completion
//! (`go/service/history/workflow/update`, documented in `go/docs/architecture/workflow-update.md`).
//!
//! An update that is not accepted yet exists only in the memory of the shard's owner. All changes
//! are made under the workflow lock. Requests that wait for a result do so without it.

mod abort;
mod instrumentation;
mod promise;
mod registry;
mod store;
#[cfg(test)]
mod tests;
mod validation;

use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};
use std::time::Duration;

use prost::Message as _;
use prost_types::Any;
use temporal_common::error::ServiceError;
use temporal_common::metrics::defs;
use temporal_proto::temporal::api::common::v1::Callback;
use temporal_proto::temporal::api::enums::v1::{
    EventType, ResourceExhaustedCause, ResourceExhaustedScope,
    UpdateWorkflowExecutionLifecycleStage as Stage,
};
use temporal_proto::temporal::api::failure::v1::Failure;
use temporal_proto::temporal::api::history::v1::workflow_execution_options_updated_event_attributes::WorkflowUpdateOptionsUpdate;
use temporal_proto::temporal::api::nexus::v1::PropagatedSerializationContext;
use temporal_proto::temporal::api::protocol::v1::Message;
use temporal_proto::temporal::api::protocol::v1::message::SequencingId;
use temporal_proto::temporal::api::update::v1::outcome::Value;
use temporal_proto::temporal::api::update::v1::{
    Acceptance, Outcome, Rejection, Request, Response,
};
use temporal_validation::size;
use tokio::time::{Instant, timeout_at};

use self::abort::{Abort, AbortError};
pub use self::abort::{
    AbortReason, aborted_by_closing_workflow, aborted_by_server, workflow_closing,
    workflow_completed_failure,
};
use self::instrumentation::Instrumentation;
use self::promise::Promise;
use self::registry::Shared;
pub(in crate::workflow) use self::registry::event_id;
pub use self::registry::{Limits, LimitsFn, Registry};
pub use self::store::{EventStore, StoredUpdates, UpdateStore, WithEffects};
use crate::constants::EMPTY_EVENT_ID;
use crate::effect::{Controller, Immediate};
use crate::error::{Error, Result};

pub const PROTOCOL_V1: &str = "temporal.api.update.v1";

/// A provisional state lasts until the transaction is written or rolled back.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum State {
    Created,
    ProvisionallyAdmitted,
    Admitted,
    /// To the worker, with a workflow task.
    Sent,
    ProvisionallyAccepted,
    Accepted,
    ProvisionallyCompleted,
    /// Accepted and completed, or aborted, in the same transaction, while its effects run.
    ProvisionallyCompletedAfterAccepted,
    /// Includes rejected updates.
    Completed,
    ProvisionallyAborted,
    Aborted,
}

impl fmt::Display for State {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(self, f)
    }
}

/// The most advanced stage that an update has reached.
#[derive(Clone, Debug, PartialEq)]
pub struct Status {
    pub stage: Stage,
    /// Set if the stage is `Completed`.
    pub outcome: Option<Outcome>,
}

impl Status {
    fn at(stage: Stage) -> Self {
        Self {
            stage,
            outcome: None,
        }
    }

    fn completed(outcome: Outcome) -> Self {
        Self {
            stage: Stage::Completed,
            outcome: Some(outcome),
        }
    }
}

/// Callbacks of a request that has the ID of an update which is not accepted yet.
struct PendingCallbacks {
    request_id: String,
    callbacks: Vec<Callback>,
}

/// Callbacks that will be stored if the update is accepted.
#[derive(Clone, Debug, PartialEq)]
pub struct CallbackAddition {
    pub update_id: String,
    pub request_id: String,
    pub callbacks: Vec<Callback>,
}

/// Orders updates by their admission. Go compares times, which can be equal.
static ADMISSIONS: AtomicU64 = AtomicU64::new(1);

fn next_admission() -> u64 {
    ADMISSIONS.fetch_add(1, Ordering::Relaxed)
}

pub struct Update {
    id: String,
    registry: Weak<Shared>,
    instrumentation: Arc<Instrumentation>,
    fields: Mutex<Fields>,
    /// The failure of a rejected update, `None` for an accepted one.
    accepted: Promise<Option<Failure>>,
    /// Set before `accepted` if both change in one transaction, so that a waiter for the acceptance
    /// gets the outcome.
    outcome: Promise<Outcome>,
}

/// Changed only under the workflow lock.
struct Fields {
    state: State,
    /// Until the update is accepted. `None` if an admitted event has the request.
    request: Option<PackedRequest>,
    /// Of the request that admitted the update. Unknown if the update comes from the history.
    original_request_id: String,
    accepted_event_id: i64,
    admission: u64,
    pending_callbacks: Vec<PendingCallbacks>,
    nexus_context: Option<PropagatedSerializationContext>,
}

impl Fields {
    fn new(state: State) -> Self {
        Self {
            state,
            request: None,
            original_request_id: String::new(),
            accepted_event_id: EMPTY_EVENT_ID,
            admission: 0,
            pending_callbacks: Vec::new(),
            nexus_context: None,
        }
    }
}

impl Update {
    fn new(
        id: &str,
        registry: &Arc<Shared>,
        fields: Fields,
        accepted: Promise<Option<Failure>>,
        outcome: Promise<Outcome>,
    ) -> Arc<Self> {
        Arc::new(Self {
            id: id.to_owned(),
            registry: Arc::downgrade(registry),
            instrumentation: Arc::clone(&registry.instrumentation),
            fields: Mutex::new(fields),
            accepted,
            outcome,
        })
    }

    fn created(id: &str, registry: &Arc<Shared>) -> Arc<Self> {
        let fields = Fields::new(State::Created);
        Self::new(id, registry, fields, Promise::new(), Promise::new())
    }

    fn admitted(
        id: &str,
        registry: &Arc<Shared>,
        request: Option<PackedRequest>,
        original_request_id: String,
        nexus_context: Option<PropagatedSerializationContext>,
    ) -> Arc<Self> {
        let fields = Fields {
            request,
            original_request_id,
            nexus_context,
            admission: next_admission(),
            ..Fields::new(State::Admitted)
        };
        Self::new(id, registry, fields, Promise::new(), Promise::new())
    }

    fn accepted(
        id: &str,
        registry: &Arc<Shared>,
        accepted_event_id: i64,
        nexus_context: Option<PropagatedSerializationContext>,
    ) -> Arc<Self> {
        let fields = Fields {
            accepted_event_id,
            nexus_context,
            ..Fields::new(State::Accepted)
        };
        let accepted = Promise::ready(Ok(None));
        Self::new(id, registry, fields, accepted, Promise::new())
    }

    fn completed(
        id: &str,
        registry: &Arc<Shared>,
        accepted_event_id: i64,
        outcome: Result<Outcome>,
        nexus_context: Option<PropagatedSerializationContext>,
    ) -> Arc<Self> {
        let fields = Fields {
            accepted_event_id,
            nexus_context,
            ..Fields::new(State::Completed)
        };
        let accepted = Promise::ready(Ok(None));
        let outcome = Promise::ready(outcome.map_err(AbortError::Error));
        Self::new(id, registry, fields, accepted, outcome)
    }

    pub fn id(&self) -> &str {
        &self.id
    }

    fn fields(&self) -> MutexGuard<'_, Fields> {
        self.fields.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn state(&self) -> State {
        self.fields().state
    }

    /// Returns the previous state.
    fn set_state(&self, fields: &mut Fields, state: State) -> State {
        let previous = std::mem::replace(&mut fields.state, state);
        tracing::debug!(update_id = self.id, from = %previous, to = %state, "update state change");
        previous
    }

    /// Waits until the update reaches the stage or the soft timeout is over, and returns the most
    /// advanced stage. Fails if `deadline`, that of the request, comes first. Returns at once for
    /// the stages `Unspecified` and `Admitted`.
    pub async fn wait_lifecycle_stage(
        &self,
        stage: Stage,
        soft_timeout: Duration,
        deadline: Option<Instant>,
    ) -> Result<Status> {
        const LONGEST: Duration = Duration::from_secs(365 * 24 * 60 * 60);
        let soft_deadline = Instant::now() + soft_timeout.min(LONGEST);
        let end = deadline.map_or(soft_deadline, |deadline| deadline.min(soft_deadline));
        let mut is_cleared = false;

        if self.outcome.is_ready() || stage == Stage::Completed {
            match self.wait(&self.outcome, end, deadline).await? {
                Wait::Value(outcome) => return Ok(Status::completed(outcome)),
                Wait::Cleared => is_cleared = true,
                Wait::TimedOut => {}
            }
        }
        // Not completed, but it may be accepted.
        if self.accepted.is_ready() || stage == Stage::Accepted {
            match self.wait(&self.accepted, end, deadline).await? {
                Wait::Value(Some(rejection)) => {
                    return Ok(Status::completed(failed(rejection)));
                }
                Wait::Value(None) => {
                    return Ok(match self.outcome.get() {
                        Some(Ok(outcome)) => Status::completed(outcome),
                        // An error means that there will be no outcome from this registry.
                        Some(Err(_)) | None => Status::at(Stage::Accepted),
                    });
                }
                Wait::Cleared => is_cleared = true,
                Wait::TimedOut => is_cleared = false,
            }
        }
        // A retry creates the update again.
        if is_cleared {
            return Err(aborted_by_server());
        }
        if Instant::now() >= end {
            let metric = defs::WORKFLOW_EXECUTION_UPDATE_SERVER_TIMEOUT;
            self.instrumentation.count(metric);
        }
        Ok(Status::at(Stage::Admitted))
    }

    async fn wait<T: Clone>(
        &self,
        promise: &Promise<T>,
        end: Instant,
        deadline: Option<Instant>,
    ) -> Result<Wait<T>> {
        // Prefers a value to the timeout.
        match timeout_at(end, promise.wait()).await {
            Ok(Ok(value)) => Ok(Wait::Value(value)),
            Ok(Err(AbortError::RegistryCleared)) => Ok(Wait::Cleared),
            Ok(Err(AbortError::Error(error))) => Err(error),
            Err(_) if deadline.is_some_and(|deadline| deadline <= Instant::now()) => {
                let metric = defs::WORKFLOW_EXECUTION_UPDATE_CLIENT_TIMEOUT;
                self.instrumentation.count(metric);
                Err(ServiceError::deadline_exceeded("context deadline exceeded").into())
            }
            Err(_) => Ok(Wait::TimedOut),
        }
    }

    /// Ends the update with a failure or an error for all waiters, if it is not completed.
    fn abort(self: &Arc<Self>, reason: AbortReason, effects: &mut dyn Controller) {
        let (abort, previous) = {
            let mut fields = self.fields();
            let Some(abort) = reason.abort(fields.state) else {
                return;
            };
            fields.pending_callbacks.clear();
            self.instrumentation.aborted(&self.id, reason);
            let previous = self.set_state(&mut fields, State::ProvisionallyAborted);
            (abort, previous)
        };

        let update = Arc::clone(self);
        effects.on_after_commit(Box::new(move || {
            let mut fields = update.fields();
            let is_accepted = match fields.state {
                State::ProvisionallyAborted => false,
                State::ProvisionallyCompletedAfterAccepted => true,
                _ => return,
            };
            update.set_state(&mut fields, State::Aborted);
            let (accepted, outcome) = match abort {
                Abort::Failure(failure) => (Ok(Some((*failure).clone())), Ok(failed(*failure))),
                Abort::Error(error) => (Err(error.clone()), Err(error)),
            };
            update.outcome.set(outcome);
            if is_accepted {
                update.accepted.set(Ok(None));
            } else if matches!(
                previous,
                State::Created
                    | State::ProvisionallyAdmitted
                    | State::Admitted
                    | State::Sent
                    | State::ProvisionallyAccepted
            ) {
                update.accepted.set(accepted);
            }
        }));
        self.restore_on_rollback(State::ProvisionallyAborted, previous, effects);
    }

    fn restore_on_rollback(
        self: &Arc<Self>,
        current: State,
        previous: State,
        effects: &mut dyn Controller,
    ) {
        let update = Arc::clone(self);
        effects.on_after_rollback(Box::new(move || {
            let mut fields = update.fields();
            if fields.state == current {
                update.set_state(&mut fields, previous);
            }
        }));
    }

    /// Does nothing if another request with the same update ID was admitted before.
    pub fn admit(self: &Arc<Self>, request: &Request, store: &mut dyn EventStore) -> Result<()> {
        if self.state() != State::Created {
            return Ok(());
        }
        let payload_size = size::update_request(request);
        if let Some(registry) = self.registry.upgrade()
            && let Err(error) = registry.check_size(payload_size)
        {
            self.leave_registry(EMPTY_EVENT_ID);
            return Err(error);
        }
        validation::request(&self.id, request)?;
        if !store.can_add_event() {
            self.abort(AbortReason::WorkflowCompleted, upcast(store));
            return Err(aborted_by_closing_workflow());
        }
        self.instrumentation
            .count(defs::MESSAGE_TYPE_REQUEST_WORKFLOW_EXECUTION_UPDATE_COUNTER);

        let previous = {
            let mut fields = self.fields();
            fields.request = Some(pack(request, payload_size)?);
            fields.original_request_id = request.request_id.clone();
            fields.nexus_context = request.propagated_nexus_serialization_context.clone();
            self.set_state(&mut fields, State::ProvisionallyAdmitted)
        };
        let update = Arc::clone(self);
        store.on_after_commit(Box::new(move || {
            let mut fields = update.fields();
            if fields.state == State::ProvisionallyAdmitted {
                update.set_state(&mut fields, State::Admitted);
                fields.admission = next_admission();
            }
        }));
        self.restore_on_rollback(State::ProvisionallyAdmitted, previous, upcast(store));
        Ok(())
    }

    /// Attaches the callbacks of a request to an update that another request admitted. Before the
    /// update is accepted, they are only kept in memory. Returns whether an event was written.
    pub fn attach_callbacks(&self, request: &Request, store: &mut dyn EventStore) -> Result<bool> {
        if request.completion_callbacks.is_empty() {
            return Ok(false);
        }
        validation::callbacks_have_request_id(request)?;
        let mut fields = self.fields();
        let is_original = request.request_id == fields.original_request_id;
        match fields.state {
            State::ProvisionallyAccepted
            | State::ProvisionallyCompleted
            | State::ProvisionallyCompletedAfterAccepted
            | State::ProvisionallyAborted => Err(ServiceError::resource_exhausted(
                ResourceExhaustedCause::BusyWorkflow,
                ResourceExhaustedScope::Namespace,
                "workflow update is not yet accepted, please retry",
            )
            .into()),
            State::Admitted | State::Sent => {
                let mut pending = fields.pending_callbacks.iter();
                let is_known =
                    is_original || pending.any(|pending| pending.request_id == request.request_id);
                if !is_known {
                    fields.pending_callbacks.push(PendingCallbacks {
                        request_id: request.request_id.clone(),
                        callbacks: request.completion_callbacks.clone(),
                    });
                }
                Ok(false)
            }
            State::Accepted => {
                self.store_callbacks(store, &request.request_id, &request.completion_callbacks)
            }
            // The response has the outcome.
            State::Completed => Ok(false),
            state @ (State::Created | State::ProvisionallyAdmitted | State::Aborted) => {
                if !is_original {
                    self.instrumentation.callbacks_not_attached(
                        &self.id,
                        &request.request_id,
                        state,
                        request.completion_callbacks.len(),
                    );
                }
                Ok(false)
            }
        }
    }

    /// Returns whether an event was written.
    fn store_callbacks(
        &self,
        store: &mut dyn EventStore,
        request_id: &str,
        callbacks: &[Callback],
    ) -> Result<bool> {
        if !request_id.is_empty() && store.has_callbacks(&self.id, request_id)? {
            return Ok(false);
        }
        store.add_callbacks(WorkflowUpdateOptionsUpdate {
            update_id: self.id.clone(),
            attached_request_id: request_id.to_owned(),
            attached_completion_callbacks: callbacks.to_vec(),
        })?;
        Ok(true)
    }

    /// The event that will have the ID of the request, for links to an update that is not stored
    /// yet.
    pub fn event_link_type(&self, request_id: &str) -> EventType {
        if self.fields().original_request_id == request_id {
            EventType::WorkflowExecutionUpdateAccepted
        } else {
            EventType::WorkflowExecutionOptionsUpdated
        }
    }

    /// Handles the answer of a worker. Waiters see it after the transaction is written.
    pub fn on_protocol_message(
        self: &Arc<Self>,
        message: &Message,
        store: &mut dyn EventStore,
    ) -> Result<()> {
        let Some(body) = &message.body else {
            return Err(Error::invalid_argument(format!(
                "Update {} received message with nil body",
                self.id
            )));
        };
        let body = Body::decode(body)?.ok_or_else(|| {
            let name = &body.type_url;
            Error::invalid_argument(format!("Message type {name} not supported"))
        })?;
        // A rejection writes no event.
        if !store.can_add_event() && !matches!(body, Body::Rejection(_)) {
            self.abort(AbortReason::WorkflowCompleted, upcast(store));
            return Ok(());
        }
        match body {
            Body::Acceptance(message) => self.on_acceptance(&message, store),
            Body::Rejection(message) => self.on_rejection(*message, store),
            Body::Response(message) => self.on_response(*message, store),
        }
    }

    fn needs_sending(&self, include_already_sent: bool) -> bool {
        match self.state() {
            State::Admitted => true,
            State::Sent => include_already_sent,
            _ => false,
        }
    }

    /// The message for the worker, if there is something to send. There is none if the worker gets
    /// the request with an admitted event.
    fn send(&self, include_already_sent: bool, sequencing_id: SequencingId) -> Option<Message> {
        if !self.needs_sending(include_already_sent) {
            return None;
        }
        let mut fields = self.fields();
        self.instrumentation
            .count(defs::WORKFLOW_EXECUTION_UPDATE_SENT_TO_WORKER);
        if fields.state == State::Sent {
            self.instrumentation
                .count(defs::WORKFLOW_EXECUTION_UPDATE_SENT_TO_WORKER_AGAIN);
        } else {
            self.set_state(&mut fields, State::Sent);
        }
        Some(Message {
            id: self.request_message_id(),
            protocol_instance_id: self.id.clone(),
            sequencing_id: Some(sequencing_id),
            body: Some(fields.request.as_ref()?.body.clone()),
        })
    }

    fn request_message_id(&self) -> String {
        format!("{}/request", self.id)
    }

    fn on_acceptance(
        self: &Arc<Self>,
        message: &Acceptance,
        store: &mut dyn EventStore,
    ) -> Result<()> {
        let previous = {
            let mut fields = self.fields();
            // `Admitted` if the registry was cleared after the update was sent, and a retry admitted
            // it again.
            self.check_state(
                &fields,
                validation::ACCEPTANCE,
                &[State::Sent, State::Admitted],
            )?;
            validation::acceptance(message)?;
            self.instrumentation
                .count(defs::MESSAGE_TYPE_ACCEPT_WORKFLOW_EXECUTION_UPDATE_COUNTER);
            let request = fields.request.as_ref().map(unpack_request).transpose()?;
            fields.accepted_event_id = store.add_accepted(
                &self.id,
                &self.request_message_id(),
                message.accepted_request_sequencing_event_id,
                request,
            )?;
            // An event can attach only one request ID.
            for pending in &fields.pending_callbacks {
                self.store_callbacks(store, &pending.request_id, &pending.callbacks)?;
            }
            fields.pending_callbacks.clear();
            self.set_state(&mut fields, State::ProvisionallyAccepted)
        };

        let update = Arc::clone(self);
        store.on_after_commit(Box::new(move || {
            let mut fields = update.fields();
            match fields.state {
                State::ProvisionallyAccepted => {
                    update.set_state(&mut fields, State::Accepted);
                    update.accepted.set(Ok(None));
                }
                // The next effect sets the outcome first and then this promise.
                State::ProvisionallyCompleted | State::ProvisionallyAborted => {
                    fields.state = State::ProvisionallyCompletedAfterAccepted;
                }
                _ => return,
            }
            fields.request = None;
        }));
        let update = Arc::clone(self);
        store.on_after_rollback(Box::new(move || {
            let mut fields = update.fields();
            if fields.state == State::ProvisionallyAccepted {
                fields.accepted_event_id = EMPTY_EVENT_ID;
                fields.pending_callbacks.clear();
                update.set_state(&mut fields, previous);
            }
        }));
        Ok(())
    }

    fn on_rejection(
        self: &Arc<Self>,
        message: Rejection,
        store: &mut dyn EventStore,
    ) -> Result<()> {
        let allowed = [State::Sent, State::Admitted];
        self.check_state(&self.fields(), validation::REJECTION, &allowed)?;
        self.instrumentation
            .count(defs::MESSAGE_TYPE_REJECT_WORKFLOW_EXECUTION_UPDATE_COUNTER);
        store.reject(&self.id, message.failure.as_ref())?;
        self.reject(message.failure, upcast(store));
        Ok(())
    }

    fn reject(self: &Arc<Self>, failure: Option<Failure>, effects: &mut dyn Controller) {
        let previous = self.set_state(&mut self.fields(), State::ProvisionallyCompleted);
        let update = Arc::clone(self);
        effects.on_after_commit(Box::new(move || {
            {
                let mut fields = update.fields();
                if fields.state != State::ProvisionallyCompleted {
                    return;
                }
                fields.pending_callbacks.clear();
                fields.request = None;
                update.set_state(&mut fields, State::Completed);
                let outcome = failed(failure.clone().unwrap_or_default());
                update.outcome.set(Ok(outcome));
                update.accepted.set(Ok(failure));
            }
            update.leave_registry(EMPTY_EVENT_ID);
        }));
        self.restore_on_rollback(State::ProvisionallyCompleted, previous, effects);
    }

    fn on_response(self: &Arc<Self>, message: Response, store: &mut dyn EventStore) -> Result<()> {
        let outcome = message.outcome.clone().unwrap_or_default();
        let (previous, accepted_event_id) = {
            let mut fields = self.fields();
            let allowed = [State::ProvisionallyAccepted, State::Accepted];
            self.check_state(&fields, validation::RESPONSE, &allowed)?;
            validation::response(&self.id, &message)?;
            store.add_completed(fields.accepted_event_id, message)?;
            self.instrumentation
                .count(defs::MESSAGE_TYPE_RESPOND_WORKFLOW_EXECUTION_UPDATE_COUNTER);
            let previous = self.set_state(&mut fields, State::ProvisionallyCompleted);
            (previous, fields.accepted_event_id)
        };
        let update = Arc::clone(self);
        store.on_after_commit(Box::new(move || {
            {
                let mut fields = update.fields();
                let is_accepted = match fields.state {
                    State::ProvisionallyCompleted => false,
                    State::ProvisionallyCompletedAfterAccepted => true,
                    _ => return,
                };
                update.set_state(&mut fields, State::Completed);
                update.outcome.set(Ok(outcome));
                if is_accepted {
                    update.accepted.set(Ok(None));
                }
            }
            update.leave_registry(accepted_event_id);
        }));
        self.restore_on_rollback(State::ProvisionallyCompleted, previous, upcast(store));
        Ok(())
    }

    fn check_state(&self, fields: &Fields, message: &str, allowed: &[State]) -> Result<()> {
        let state = fields.state;
        if allowed.contains(&state) {
            return Ok(());
        }
        self.instrumentation
            .invalid_transition(&self.id, message, state);
        Err(Error::invalid_argument(format!(
            "invalid state transition attempted for Update {}: received {message} message while in \
             state {state}",
            self.id
        )))
    }

    /// Rejected updates have no event. They do not count towards the limit of the run.
    ///
    /// Must be called without the lock of the fields, because the registry takes it.
    fn leave_registry(&self, accepted_event_id: i64) {
        if let Some(registry) = self.registry.upgrade() {
            registry.remove(&self.id, accepted_event_id != EMPTY_EVENT_ID);
        }
    }

    fn size(&self) -> usize {
        let fields = self.fields();
        let accepted = match self.accepted.get() {
            Some(Ok(Some(failure))) => failure.encoded_len(),
            _ => 0,
        };
        let outcome = match self.outcome.get() {
            Some(Ok(outcome)) => outcome.encoded_len(),
            _ => 0,
        };
        self.id.len()
            + fields.request.as_ref().map_or(0, |r| r.go_size)
            + fields.nexus_context.as_ref().map_or(0, |c| c.encoded_len())
            + accepted
            + outcome
    }

    /// Of the request that admitted the update.
    pub fn nexus_context(&self) -> Option<PropagatedSerializationContext> {
        self.fields().nexus_context.clone()
    }

    /// `EMPTY_EVENT_ID` until waiters can see that the update is accepted.
    pub fn accepted_event_id(&self) -> i64 {
        if self.accepted.is_ready() || self.outcome.is_ready() {
            self.fields().accepted_event_id
        } else {
            EMPTY_EVENT_ID
        }
    }

    pub fn is_completed(&self) -> bool {
        self.state() == State::Completed
    }

    fn in_flight_callbacks(&self) -> Result<Vec<CallbackAddition>> {
        let fields = self.fields();
        if !matches!(
            fields.state,
            State::ProvisionallyAdmitted | State::Admitted | State::Sent
        ) {
            return Ok(Vec::new());
        }
        let addition = |request_id: &str, callbacks: &[Callback]| CallbackAddition {
            update_id: self.id.clone(),
            request_id: request_id.to_owned(),
            callbacks: callbacks.to_vec(),
        };
        let request = fields.request.as_ref().map(unpack_request).transpose()?;
        let own = request
            .filter(|request| !request.completion_callbacks.is_empty())
            .map(|request| addition(&request.request_id, &request.completion_callbacks));
        let pending = fields.pending_callbacks.iter();
        let pending = pending.map(|pending| addition(&pending.request_id, &pending.callbacks));
        Ok(own.into_iter().chain(pending).collect())
    }
}

enum Wait<T> {
    Value(T),
    Cleared,
    TimedOut,
}

/// The messages that a worker can send.
enum Body {
    Acceptance(Box<Acceptance>),
    Rejection(Box<Rejection>),
    Response(Box<Response>),
}

impl Body {
    /// `None` for other types. Go distinguishes types that it does not know from the ones that it
    /// does not support here; both are invalid arguments.
    fn decode(body: &Any) -> Result<Option<Self>> {
        let Some((_, name)) = body.type_url.rsplit_once('/') else {
            return Err(Error::invalid_argument(format!(
                "unable to unmarshal request: invalid type URL {:?}",
                body.type_url
            )));
        };
        Ok(Some(match name {
            "temporal.api.update.v1.Acceptance" => Self::Acceptance(Box::new(decode(body)?)),
            "temporal.api.update.v1.Rejection" => Self::Rejection(Box::new(decode(body)?)),
            "temporal.api.update.v1.Response" => Self::Response(Box::new(decode(body)?)),
            _ => return Ok(None),
        }))
    }
}

fn decode<M: prost::Message + Default>(body: &Any) -> Result<M> {
    M::decode(&*body.value)
        .map_err(|error| Error::invalid_argument(format!("unable to unmarshal request: {error}")))
}

struct PackedRequest {
    body: Any,
    // The registry charges the Go encoding until acceptance or rejection.
    go_size: usize,
}

fn pack(request: &Request, payload_size: usize) -> Result<PackedRequest> {
    let body = Any::from_msg(request)
        .map_err(|error| Error::invalid_argument(format!("unable to marshal request: {error}")))?;
    let go_size = size::packed_update(&body.type_url, payload_size);
    Ok(PackedRequest { body, go_size })
}

fn unpack_request(request: &PackedRequest) -> Result<Request> {
    Request::decode(&*request.body.value)
        .map_err(|error| Error::internal(format!("unable to unmarshal original request: {error}")))
}

fn failed(failure: Failure) -> Outcome {
    Outcome {
        value: Some(Value::Failure(failure)),
    }
}

fn upcast(store: &mut dyn EventStore) -> &mut dyn Controller {
    store
}
