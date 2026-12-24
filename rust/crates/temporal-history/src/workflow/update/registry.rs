//! The updates of a run that are not completed.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use prost::Message as _;
use temporal_common::error::ServiceError;
use temporal_common::metrics::{Handler, defs};
use temporal_proto::temporal::api::enums::v1::{ResourceExhaustedCause, ResourceExhaustedScope};
use temporal_proto::temporal::api::protocol::v1::Message;
use temporal_proto::temporal::server::api::persistence::v1::UpdateInfo;
use temporal_proto::temporal::server::api::persistence::v1::update_admission_info::Location;
use temporal_proto::temporal::server::api::persistence::v1::update_info::Value;

use super::*;
use crate::workflow::event_loader::is_not_found;

/// Zero turns a limit off.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct Limits {
    /// Updates of the run, including the completed ones.
    pub total: i64,
    pub in_flight: i64,
    /// Bytes of the updates that are not completed.
    pub in_flight_size: i64,
    /// Fraction of `total` from which on the workflow should continue as new.
    pub suggest_continue_as_new: f64,
}

/// Reads the current configuration.
pub type LimitsFn = Box<dyn Fn() -> Limits + Send + Sync>;

/// What updates need from their registry.
pub(super) struct Shared {
    /// Never held while an update is locked or changed.
    entries: Mutex<Entries>,
    limits: LimitsFn,
    pub instrumentation: Arc<Instrumentation>,
}

#[derive(Default)]
struct Entries {
    updates: BTreeMap<String, Arc<Update>>,
    completed: usize,
}

impl Shared {
    fn entries(&self) -> MutexGuard<'_, Entries> {
        self.entries.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The updates in the order of their IDs.
    fn updates(&self) -> Vec<Arc<Update>> {
        self.entries().updates.values().cloned().collect()
    }

    pub fn remove(&self, id: &str, is_accepted: bool) {
        let mut entries = self.entries();
        if entries.updates.remove(id).is_some() && is_accepted {
            entries.completed += 1;
        }
    }

    fn size(&self) -> usize {
        let updates = self.updates();
        // Like Go, counts the ID as key and as a part of the update.
        let size = updates.iter().map(|u| u.id.len() + u.size()).sum();
        self.instrumentation.registry_size(size);
        size
    }

    pub fn check_size(&self, request: &Request) -> Result<()> {
        let limit = (self.limits)().in_flight_size;
        if limit == 0 {
            return Ok(());
        }
        let size = self.size();
        let payload_size = request.encoded_len();
        if ((size + payload_size) as i64) < limit {
            return Ok(());
        }
        let updates = self.entries().updates.len();
        self.instrumentation
            .size_limited(updates, size, payload_size);
        Err(concurrent_limit(format!(
            "limit on total payload size of in-flight updates has been reached ({limit} bytes)"
        )))
    }
}

/// Belongs to the loaded mutable state of a run, and is cleared when it is unloaded.
pub struct Registry {
    shared: Arc<Shared>,
    failover_version: i64,
}

impl Registry {
    pub fn new(
        store: &dyn UpdateStore,
        namespace: String,
        metrics: Handler,
        limits: LimitsFn,
    ) -> Self {
        let shared = Arc::new(Shared {
            entries: Mutex::default(),
            limits,
            instrumentation: Arc::new(Instrumentation { metrics, namespace }),
        });
        let mut loaded = Entries::default();
        for (id, info) in store.updates() {
            let context = info.nexus_serialization_context.clone();
            let update = match &info.value {
                // The admitted event has the request, so it is needed neither for the worker nor
                // for the accepted event.
                Some(Value::Admission(_)) => {
                    Update::admitted(id, &shared, None, String::new(), context)
                }
                Some(Value::Acceptance(info)) => {
                    let update = Update::accepted(id, &shared, info.event_id, context);
                    if !store.is_running() {
                        update.abort(AbortReason::WorkflowCompleted, &mut Immediate);
                    }
                    update
                }
                Some(Value::Completion(_)) => {
                    loaded.completed += 1;
                    continue;
                }
                None => continue,
            };
            loaded.updates.insert(id.to_owned(), update);
        }
        *shared.entries() = loaded;
        Self {
            shared,
            failover_version: store.current_version(),
        }
    }

    /// Returns whether the update existed.
    pub async fn find_or_create(
        &self,
        store: &dyn UpdateStore,
        id: &str,
    ) -> Result<(Arc<Update>, bool)> {
        if let Some(update) = self.find(store, id).await {
            return Ok((update, true));
        }
        let limit = (self.shared.limits)().in_flight;
        if limit != 0 && self.len() as i64 >= limit {
            let metric = defs::WORKFLOW_EXECUTION_UPDATE_REQUEST_RATE_LIMITED;
            self.shared.instrumentation.count(metric);
            return Err(concurrent_limit(format!(
                "limit on number of concurrent in-flight updates has been reached ({limit})"
            )));
        }
        self.check_total()?;
        let update = Update::created(id, &self.shared);
        self.insert(&update);
        Ok((update, false))
    }

    /// Finds completed updates too. If the outcome of one cannot be loaded, waiters get the error.
    pub async fn find(&self, store: &dyn UpdateStore, id: &str) -> Option<Arc<Update>> {
        if let Some(update) = self.shared.entries().updates.get(id) {
            return Some(Arc::clone(update));
        }
        let (accepted_event_id, outcome) = match store.completed_update(id).await {
            Err(error) if is_not_found(&error) => return None,
            Err(error) => (EMPTY_EVENT_ID, Err(error)),
            Ok(event) => (
                event.accepted_event_id,
                Ok(event.outcome.unwrap_or_default()),
            ),
        };
        let context = store.nexus_context(id);
        Some(Update::completed(
            id,
            &self.shared,
            accepted_event_id,
            outcome,
            context,
        ))
    }

    fn insert(&self, update: &Arc<Update>) {
        let mut entries = self.shared.entries();
        entries
            .updates
            .insert(update.id.clone(), Arc::clone(update));
    }

    /// Admits the update again from the answer of a worker, which contains the request. This
    /// happens if the registry was cleared while the worker had the update. Returns `None` if the
    /// message does not have the request.
    pub fn try_resurrect(&self, message: &Message) -> Result<Option<Arc<Update>>> {
        let Some(body) = &message.body else {
            return Ok(None);
        };
        // The limit of updates in flight does not apply, because the worker has done the work.
        self.check_total()?;
        let request = match Body::decode(body)? {
            Some(Body::Acceptance(message)) => message.accepted_request,
            Some(Body::Rejection(message)) => message.rejected_request,
            Some(Body::Response(_)) | None => None,
        };
        let Some(request) = request else {
            return Ok(None);
        };
        let body = pack(&request)?;
        let update = Update::admitted(
            &message.protocol_instance_id,
            &self.shared,
            Some(body),
            request.request_id,
            request.propagated_nexus_serialization_context,
        );
        self.insert(&update);
        Ok(Some(update))
    }

    pub fn has_outgoing_messages(&self, include_already_sent: bool) -> bool {
        let updates = self.shared.updates();
        updates
            .iter()
            .any(|update| update.needs_sending(include_already_sent))
    }

    /// The messages for a workflow task, in the order in which the updates were admitted.
    pub fn send(
        &self,
        include_already_sent: bool,
        workflow_task_started_event_id: i64,
    ) -> Vec<Message> {
        let mut updates = self.shared.updates();
        updates.sort_by_cached_key(|update| update.fields().admission);
        // The worker handles updates after this event.
        let sequencing_id = workflow_task_started_event_id - 1;
        updates
            .iter()
            .filter_map(|update| {
                update.send(include_already_sent, SequencingId::EventId(sequencing_id))
            })
            .collect()
    }

    /// Rejects all updates that the worker got and did not answer, because it does not know
    /// updates. Returns their IDs.
    pub fn reject_unprocessed(&self, effects: &mut dyn Controller) -> Vec<String> {
        let mut updates = self.shared.updates();
        updates.retain(|update| update.state() == State::Sent);
        for update in &updates {
            update.reject(Some(abort::unprocessed_failure()), effects);
        }
        updates.iter().map(|update| update.id.clone()).collect()
    }

    /// Aborted updates stay in the registry, so that later requests get the same answer.
    pub fn abort(&self, reason: AbortReason) {
        for update in self.shared.updates() {
            update.abort(reason, &mut Immediate);
        }
    }

    pub fn abort_accepted(&self, reason: AbortReason, effects: &mut dyn Controller) {
        for update in self.shared.updates() {
            if matches!(
                update.state(),
                State::ProvisionallyAccepted | State::Accepted
            ) {
                update.abort(reason, effects);
            }
        }
    }

    pub fn clear(&self) {
        self.abort(AbortReason::RegistryCleared);
        *self.shared.entries() = Entries::default();
    }

    /// Updates that are not completed.
    pub fn len(&self) -> usize {
        self.shared.entries().updates.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Callbacks of updates that are admitted and not accepted. They count towards the limits of
    /// the run although they are not stored: when the worker accepts the update, it is too late to
    /// refuse them.
    pub fn in_flight_callbacks(&self) -> Result<Vec<CallbackAddition>> {
        let mut callbacks = Vec::new();
        for update in self.shared.updates() {
            callbacks.extend(update.in_flight_callbacks()?);
        }
        Ok(callbacks)
    }

    /// Bytes of the updates that are not completed.
    pub fn size(&self) -> usize {
        self.shared.size()
    }

    /// The version of mutable state when the registry was created. After a failover, a new registry
    /// is needed.
    pub fn failover_version(&self) -> i64 {
        self.failover_version
    }

    pub fn suggest_continue_as_new(&self) -> bool {
        let limits = (self.shared.limits)();
        let threshold = (limits.total as f64 * limits.suggest_continue_as_new).ceil() as i64;
        threshold != 0 && self.total() >= threshold
    }

    pub(super) fn total(&self) -> i64 {
        let entries = self.shared.entries();
        (entries.updates.len() + entries.completed) as i64
    }

    fn check_total(&self) -> Result<()> {
        let limit = (self.shared.limits)().total;
        if limit == 0 || self.total() < limit {
            return Ok(());
        }
        let metric = defs::WORKFLOW_EXECUTION_UPDATE_TOO_MANY;
        self.shared.instrumentation.count(metric);
        Err(ServiceError::failed_precondition(format!(
            "The limit on the total number of distinct updates in this workflow has been reached \
             ({limit}). Make sure any duplicate updates share an Update ID so the server can \
             deduplicate them, and consider rejecting updates that you aren't going to process. \
             You can also Continue-as-New to avoid this; we recommend you check Continue-as-New \
             Suggested in your Workflow."
        ))
        .into())
    }
}

fn concurrent_limit(message: String) -> Error {
    ServiceError::resource_exhausted(
        ResourceExhaustedCause::ConcurrentLimit,
        ResourceExhaustedScope::Namespace,
        message,
    )
    .into()
}

/// The event that brought the update into its current state.
pub(in crate::workflow) fn event_id(info: &UpdateInfo) -> i64 {
    match &info.value {
        Some(Value::Admission(info)) => match &info.location {
            Some(Location::HistoryPointer(pointer)) => pointer.event_id,
            None => EMPTY_EVENT_ID,
        },
        Some(Value::Acceptance(info)) => info.event_id,
        Some(Value::Completion(info)) => info.event_id,
        None => EMPTY_EVENT_ID,
    }
}
