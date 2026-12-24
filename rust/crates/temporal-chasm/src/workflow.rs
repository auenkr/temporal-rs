//! What workflows keep in their CHASM tree (`chasm/lib/workflow`): callbacks, Nexus operations, updates
//! with callbacks, and the request IDs of signals.
//!
//! The mutable state still manages the workflow itself. The Nexus service for the system endpoint is
//! not ported yet, see `doc/memory/chasm.md`.

pub mod nexus;

use std::collections::BTreeSet;

use prost_types::Timestamp;
use temporal_common::error::ServiceError;
use temporal_proto::temporal::api::common::v1 as common;
use temporal_proto::temporal::api::enums::v1::WorkflowExecutionStatus as ExecutionStatus;
use temporal_proto::temporal::api::failure::v1::Failure;
use temporal_proto::temporal::server::chasm::lib::callbacks::proto::v1::CallbackMetadata;
pub use temporal_proto::temporal::server::chasm::lib::workflow::proto::v1::CallbackAttachmentEventReference;
use temporal_proto::temporal::server::chasm::lib::workflow::proto::v1::{
    IncomingSignalData, UpdateState, WorkflowState,
};

use crate::callback::{self, Callback, CallbackRequestId, Holder, Host, Usage};
use crate::component::{
    Component, ComponentMap, DataMap, Handle, LifecycleState, TerminateRequest,
};
use crate::context::{Context, MutableContext};
use crate::nexus_operation::{Operation, OperationStore};
use crate::registry::{ComponentType, Library};

/// By request ID and index.
const CALLBACKS: ComponentMap<String, Callback> = ComponentMap::new("Callbacks");
/// By the ID of the event that scheduled the operation.
const OPERATIONS: ComponentMap<i64, Operation> = ComponentMap::new("Operations");
/// By request ID.
const INCOMING_SIGNALS: DataMap<String, IncomingSignalData> = DataMap::new("IncomingSignals");
/// By update ID.
const UPDATES: ComponentMap<String, WorkflowUpdate> = ComponentMap::new("Updates");

/// Stands for the ID of an event that is not in the history yet.
const BUFFERED_EVENT_ID: i64 = -123;

pub fn library() -> Library {
    Library::new("workflow")
        .component(
            ComponentType::new::<Workflow>("workflow")
                .implements::<dyn OperationStore>(&nexus::Store),
        )
        .component(ComponentType::new::<WorkflowUpdate>("update"))
}

/// The root of workflows.
pub struct Workflow;

impl Component for Workflow {
    type Data = WorkflowState;

    const FIELDS: &'static [&'static str] = &[
        CALLBACKS.name(),
        OPERATIONS.name(),
        INCOMING_SIGNALS.name(),
        UPDATES.name(),
    ];

    /// Unlike for other archetypes, this follows the mutable state. A paused workflow is running here,
    /// as tasks of its components would be dropped otherwise.
    fn lifecycle_state(
        ctx: &Context<'_>,
        _this: Handle<Self>,
    ) -> Result<LifecycleState, ServiceError> {
        Ok(match ctx.execution_status() {
            ExecutionStatus::Completed | ExecutionStatus::ContinuedAsNew => {
                LifecycleState::Completed
            }
            ExecutionStatus::Canceled
            | ExecutionStatus::Terminated
            | ExecutionStatus::Failed
            | ExecutionStatus::TimedOut => LifecycleState::Failed,
            _ => LifecycleState::Running,
        })
    }

    fn terminate(
        _ctx: &mut MutableContext<'_>,
        _this: Handle<Self>,
        _request: &TerminateRequest,
    ) -> Result<(), ServiceError> {
        Err(ServiceError::internal(
            "workflow root Terminate should not be called",
        ))
    }
}

impl Holder for Workflow {
    const COMPLETION_CALLBACKS: ComponentMap<String, Callback> = CALLBACKS;
}

/// The metadata covers the callbacks of updates as well.
impl Host for Workflow {
    fn callback_metadata<'a>(
        ctx: &'a mut MutableContext<'_>,
        this: Handle<Self>,
    ) -> Result<&'a mut CallbackMetadata, ServiceError> {
        Ok(ctx
            .data_mut(this)?
            .callback_metadata
            .get_or_insert_default())
    }
}

/// An update that has callbacks.
pub struct WorkflowUpdate;

impl Component for WorkflowUpdate {
    type Data = UpdateState;

    const FIELDS: &'static [&'static str] = &[CALLBACKS.name()];

    fn lifecycle_state(
        _ctx: &Context<'_>,
        _this: Handle<Self>,
    ) -> Result<LifecycleState, ServiceError> {
        Ok(LifecycleState::Running)
    }
}

impl Holder for WorkflowUpdate {
    const COMPLETION_CALLBACKS: ComponentMap<String, Callback> = CALLBACKS;
}

impl Host for WorkflowUpdate {
    fn callback_metadata<'a>(
        ctx: &'a mut MutableContext<'_>,
        this: Handle<Self>,
    ) -> Result<&'a mut CallbackMetadata, ServiceError> {
        let workflow = ctx
            .parent::<Workflow, _>(this)?
            .ok_or_else(|| ServiceError::internal("a workflow update has no workflow"))?;
        Workflow::callback_metadata(ctx, workflow)
    }
}

/// `ProcessCloseCallbacks`: the workflow closed and has no next run.
pub fn process_close_callbacks(
    ctx: &mut MutableContext<'_>,
    this: Handle<Workflow>,
) -> Result<(), ServiceError> {
    callback::schedule_completion_callbacks(ctx, this)?;
    process_all_update_callbacks(ctx, this)
}

/// `ProcessAllUpdateCloseCallbacks`. If the workflow continues in a new run, that run takes over the
/// callbacks of the workflow, but not those of updates.
pub fn process_all_update_callbacks(
    ctx: &mut MutableContext<'_>,
    this: Handle<Workflow>,
) -> Result<(), ServiceError> {
    for id in ctx.keys(this, UPDATES)? {
        if let Some(update) = ctx.item(this, UPDATES, &id)? {
            callback::schedule_completion_callbacks(ctx, update)?;
        }
    }
    Ok(())
}

/// `ProcessUpdateCallbacks`: one update completed.
pub fn process_update_callbacks(
    ctx: &mut MutableContext<'_>,
    this: Handle<Workflow>,
    update_id: &String,
) -> Result<(), ServiceError> {
    let update = ctx.item(this, UPDATES, update_id)?.ok_or_else(|| {
        ServiceError::not_found(format!("update with ID {update_id} not found"))
    })?;
    callback::schedule_completion_callbacks(ctx, update)
}

/// `RejectUpdate`: a validator rejected an update that was applied again after a reset. Its callbacks
/// deliver the failure.
pub fn reject_update(
    ctx: &mut MutableContext<'_>,
    this: Handle<Workflow>,
    update_id: &String,
    failure: Failure,
) -> Result<(), ServiceError> {
    let Some(update) = ctx.item(this, UPDATES, update_id)? else {
        return Ok(());
    };
    ctx.data_mut(update)?.rejection_failure = Some(failure);
    callback::schedule_completion_callbacks(ctx, update)
}

/// The event with which a request attached callbacks to an update.
pub fn callback_attachment(
    ctx: &Context<'_>,
    this: Handle<Workflow>,
    update_id: &String,
    request_id: &str,
) -> Result<Option<CallbackAttachmentEventReference>, ServiceError> {
    let Some(update) = ctx.item(this, UPDATES, update_id)? else {
        return Ok(None);
    };
    let references = &ctx.data(update)?.callback_attachment_event_references;
    Ok(references.get(request_id).copied())
}

/// Whether a request attached callbacks to an update. Older servers did not store the event.
pub fn has_update_callback_attachment(
    ctx: &Context<'_>,
    this: Handle<Workflow>,
    update_id: &String,
    request_id: &str,
) -> Result<bool, ServiceError> {
    let Some(update) = ctx.item(this, UPDATES, update_id)? else {
        return Ok(false);
    };
    let references = &ctx.data(update)?.callback_attachment_event_references;
    Ok(references.contains_key(request_id)
        || callback::has_callbacks_for_request(ctx, update, request_id)?)
}

/// `SetCallbackAttachmentEventReferenceEventID`: the event that attached callbacks was buffered and is
/// in the history now.
pub fn set_callback_attachment_event_id(
    ctx: &mut MutableContext<'_>,
    this: Handle<Workflow>,
    update_id: &String,
    request_id: &str,
    event: CallbackAttachmentEventReference,
) -> Result<(), ServiceError> {
    let stored = callback_attachment(&ctx.as_context(), this, update_id, request_id)?;
    if !stored.is_some_and(|stored| {
        stored.event_id == BUFFERED_EVENT_ID && stored.event_type == event.event_type
    }) {
        return Ok(());
    }
    if let Some(update) = ctx.item(this, UPDATES, update_id)? {
        let references = &mut ctx.data_mut(update)?.callback_attachment_event_references;
        references.insert(request_id.to_owned(), event);
    }
    Ok(())
}

/// Callbacks that a request attaches to an update, or to the workflow if the update ID is empty.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct CallbackAddition {
    pub update_id: String,
    pub request_id: String,
    pub callbacks: Vec<common::Callback>,
}

impl CallbackAddition {
    fn is_attached(
        &self,
        ctx: &Context<'_>,
        workflow: Handle<Workflow>,
    ) -> Result<bool, ServiceError> {
        if self.update_id.is_empty() {
            return callback::has_callbacks_for_request(ctx, workflow, &self.request_id);
        }
        match ctx.item(workflow, UPDATES, &self.update_id)? {
            Some(update) => callback::has_callbacks_for_request(ctx, update, &self.request_id),
            None => Ok(false),
        }
    }
}

/// `ValidateCallbackAddition`: checks a request that attaches callbacks. Only call this when the
/// request arrives. Callbacks that were accepted once are attached without a check, even if the limits
/// are lower by then.
///
/// `in_flight` has the callbacks of updates that were admitted but not accepted yet. `validate` gets
/// what the execution has including these, and checks the new callbacks.
pub fn validate_callback_addition(
    ctx: &Context<'_>,
    this: Handle<Workflow>,
    in_flight: &[CallbackAddition],
    addition: &CallbackAddition,
    validate: impl FnOnce(Usage) -> Result<(), ServiceError>,
) -> Result<(), ServiceError> {
    // A repeated request does not add anything.
    if addition.callbacks.is_empty() || addition.is_attached(ctx, this)? {
        return Ok(());
    }
    let metadata = ctx.data(this)?.callback_metadata.as_ref();
    let mut usage = metadata.map_or_else(Usage::default, Usage::of);
    let mut seen = BTreeSet::new();
    for held in in_flight {
        // Repeated requests are held as well.
        if held.callbacks.is_empty() || !seen.insert((&held.update_id, &held.request_id)) {
            continue;
        }
        if !held.is_attached(ctx, this)? {
            usage.reserve(&held.callbacks);
        }
    }
    if seen.contains(&(&addition.update_id, &addition.request_id)) {
        return Ok(());
    }
    validate(usage)
}

/// Attaches callbacks to the workflow. Does nothing if the request already did. See
/// [`validate_callback_addition`] for the limits.
pub fn add_completion_callbacks(
    ctx: &mut MutableContext<'_>,
    this: Handle<Workflow>,
    event_time: Option<Timestamp>,
    request_id: &str,
    callbacks: &[common::Callback],
) -> Result<(), ServiceError> {
    callback::attach(
        ctx,
        this,
        request_id,
        event_time,
        callbacks,
        CallbackRequestId::Reused,
    )
}

/// Attaches callbacks to an update and records the event that did so. Does nothing if the request
/// already did. See [`validate_callback_addition`] for the limits.
pub fn add_update_completion_callbacks(
    ctx: &mut MutableContext<'_>,
    this: Handle<Workflow>,
    event_time: Option<Timestamp>,
    addition: &CallbackAddition,
    event: Option<CallbackAttachmentEventReference>,
) -> Result<(), ServiceError> {
    let CallbackAddition {
        update_id,
        request_id,
        callbacks,
    } = addition;
    if callbacks.is_empty() {
        return Ok(());
    }
    if !request_id.is_empty()
        && has_update_callback_attachment(&ctx.as_context(), this, update_id, request_id)?
    {
        return Ok(());
    }
    let update = match ctx.item(this, UPDATES, update_id)? {
        Some(update) => update,
        None => {
            let state = UpdateState {
                update_id: update_id.clone(),
                ..Default::default()
            };
            ctx.insert_component(this, UPDATES, update_id, state)?
        }
    };
    callback::attach(
        ctx,
        update,
        request_id,
        event_time,
        callbacks,
        CallbackRequestId::Reused,
    )?;
    if let Some(event) = event
        && !request_id.is_empty()
    {
        let references = &mut ctx.data_mut(update)?.callback_attachment_event_references;
        references.insert(request_id.clone(), event);
    }
    Ok(())
}

/// Whether a signal with a request ID arrived.
pub fn has_incoming_signal(
    ctx: &Context<'_>,
    this: Handle<Workflow>,
    request_id: &String,
) -> Result<bool, ServiceError> {
    Ok(ctx
        .data_item(this, INCOMING_SIGNALS, request_id)?
        .is_some())
}

/// `AddIncomingSignalEvent`: records the event of a signal, which can be a buffered one. Does nothing if
/// the request ID is known.
pub fn add_incoming_signal(
    ctx: &mut MutableContext<'_>,
    this: Handle<Workflow>,
    request_id: &String,
    event_id: i64,
) -> Result<(), ServiceError> {
    if has_incoming_signal(&ctx.as_context(), this, request_id)? {
        return Ok(());
    }
    ctx.insert_data(
        this,
        INCOMING_SIGNALS,
        request_id,
        IncomingSignalData { event_id },
    )
}

/// `UpdateIncomingSignalEvent`: the event of a signal is no longer buffered. Does nothing if the request
/// ID is not that of a signal.
pub fn update_incoming_signal(
    ctx: &mut MutableContext<'_>,
    this: Handle<Workflow>,
    request_id: &String,
    event_id: i64,
) -> Result<(), ServiceError> {
    if let Some(signal) = ctx.data_item(this, INCOMING_SIGNALS, request_id)? {
        signal.event_id = event_id;
    }
    Ok(())
}

#[cfg(test)]
mod tests;
