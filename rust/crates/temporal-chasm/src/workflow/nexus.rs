//! Nexus operations of workflows (`nexus_events.go`, `nexus_methods.go`).
//!
//! Everything that happens to an operation is an event of the workflow. The state changes when the
//! event is applied, which is also how it is rebuilt from the history.

use chrono::{DateTime, Utc};
use prost::Name;
use prost_types::Any;
use temporal_common::error::{ErrorKind, ServiceError};
use temporal_common::timestamp::{from_proto_timestamp, to_proto_timestamp};
use temporal_proto::temporal::api::common::v1::{Link, Payload};
use temporal_proto::temporal::api::enums::v1::{
    EventType, NexusOperationCancellationState, PendingNexusOperationState,
};
use temporal_proto::temporal::api::failure::v1::{
    Failure, NexusOperationFailureInfo, failure::FailureInfo,
};
use temporal_proto::temporal::api::history::v1::{
    HistoryEvent, NexusOperationCancelRequestCompletedEventAttributes,
    NexusOperationCancelRequestFailedEventAttributes, NexusOperationCanceledEventAttributes,
    NexusOperationCompletedEventAttributes, NexusOperationFailedEventAttributes,
    NexusOperationScheduledEventAttributes, NexusOperationStartedEventAttributes,
    NexusOperationTimedOutEventAttributes, history_event::Attributes,
};
use temporal_proto::temporal::api::workflow::v1::{
    NexusOperationCancellationInfo, PendingNexusOperationInfo,
};
use temporal_proto::temporal::server::chasm::lib::nexusoperation::proto::v1::{
    CancellationState, OperationState, OperationStatus,
};
use temporal_proto::temporal::server::chasm::lib::workflow::proto::v1::{
    NexusCancellationParentData, NexusOperationParentData,
};

use super::{OPERATIONS, Workflow};
use crate::component::{Handle, NodeId};
use crate::context::{Context, MutableContext};
use crate::nexus_operation::cancellation::{self, Cancellation};
use crate::nexus_operation::{self as operation, CANCELLATION, Event, Operation, OperationStore};

fn internal(message: String) -> ServiceError {
    ServiceError::internal(message)
}

/// Whether an event needs a workflow task. `None` if it does not belong to an operation.
pub fn is_workflow_task_trigger(event_type: EventType) -> Option<bool> {
    match event_type {
        EventType::NexusOperationScheduled | EventType::NexusOperationCancelRequested => {
            Some(false)
        }
        EventType::NexusOperationStarted
        | EventType::NexusOperationCompleted
        | EventType::NexusOperationFailed
        | EventType::NexusOperationCanceled
        | EventType::NexusOperationTimedOut
        | EventType::NexusOperationCancelRequestCompleted
        | EventType::NexusOperationCancelRequestFailed => Some(true),
        _ => None,
    }
}

fn scheduled_operation(
    ctx: &mut MutableContext<'_>,
    workflow: Handle<Workflow>,
    scheduled_event_id: i64,
) -> Result<Handle<Operation>, ServiceError> {
    ctx.item(workflow, OPERATIONS, &scheduled_event_id)?
        .ok_or_else(|| {
            ServiceError::not_found(format!(
                "nexus operation not found for scheduled event ID {scheduled_event_id}"
            ))
        })
}

fn requested_cancellation(
    ctx: &mut MutableContext<'_>,
    workflow: Handle<Workflow>,
    scheduled_event_id: i64,
) -> Result<Handle<Cancellation>, ServiceError> {
    let operation = scheduled_operation(ctx, workflow, scheduled_event_id)?;
    ctx.component(operation, CANCELLATION)?.ok_or_else(|| {
        ServiceError::not_found(format!(
            "nexus operation cancellation not found for scheduled event ID {scheduled_event_id}"
        ))
    })
}

fn cause(failure: Option<&Failure>) -> Failure {
    let cause = failure.and_then(|failure| failure.cause.as_deref());
    cause.cloned().unwrap_or_default()
}

fn schedule(
    ctx: &mut MutableContext<'_>,
    workflow: Handle<Workflow>,
    event: &HistoryEvent,
    attributes: &NexusOperationScheduledEventAttributes,
) -> Result<(), ServiceError> {
    let token = ctx
        .workflow()?
        .generate_event_load_token(event)
        .map_err(|error| internal(format!("failed to generate event load token: {error}")))?;
    let parent_data = NexusOperationParentData {
        scheduled_event_id: event.event_id,
        scheduled_event_token: token.into(),
    };
    let state = OperationState {
        endpoint_id: attributes.endpoint_id.clone(),
        endpoint: attributes.endpoint.clone(),
        service: attributes.service.clone(),
        operation: attributes.operation.clone(),
        scheduled_time: event.event_time,
        schedule_to_start_timeout: attributes.schedule_to_start_timeout,
        start_to_close_timeout: attributes.start_to_close_timeout,
        schedule_to_close_timeout: attributes.schedule_to_close_timeout,
        request_id: attributes.request_id.clone(),
        parent_data: Some(pack(&parent_data)?),
        ..Default::default()
    };
    let operation = ctx.insert_component(workflow, OPERATIONS, &event.event_id, state)?;
    operation::schedule(ctx, operation)
}

/// Applies an event of an operation, for example when the state is rebuilt from the history. Fails with
/// `NotFound` if the operation is not in the tree, and with `FailedPrecondition` if it cannot change
/// that way.
pub fn apply_event(
    ctx: &mut MutableContext<'_>,
    workflow: Handle<Workflow>,
    event: &HistoryEvent,
) -> Result<(), ServiceError> {
    use Attributes as A;

    let at = |request_id: &str| Event {
        request_id: request_id.to_owned(),
        time: Some(from_proto_timestamp(event.event_time.as_ref())),
    };
    let closed = match &event.attributes {
        Some(A::NexusOperationScheduledEventAttributes(attributes)) => {
            return schedule(ctx, workflow, event, attributes);
        }
        Some(A::NexusOperationCancelRequestedEventAttributes(attributes)) => {
            let operation = scheduled_operation(ctx, workflow, attributes.scheduled_event_id)?;
            let parent_data = NexusCancellationParentData {
                requested_event_id: event.event_id,
            };
            let request = CancellationState {
                requested_time: event.event_time,
                parent_data: Some(pack(&parent_data)?),
                ..Default::default()
            };
            return operation::request_cancel(ctx, operation, request);
        }
        Some(A::NexusOperationCancelRequestCompletedEventAttributes(attributes)) => {
            let cancellation =
                requested_cancellation(ctx, workflow, attributes.scheduled_event_id)?;
            return cancellation::succeed(ctx, cancellation);
        }
        Some(A::NexusOperationCancelRequestFailedEventAttributes(attributes)) => {
            let cancellation =
                requested_cancellation(ctx, workflow, attributes.scheduled_event_id)?;
            return cancellation::fail(ctx, cancellation, attributes.failure.clone());
        }
        Some(A::NexusOperationStartedEventAttributes(attributes)) => {
            let operation = scheduled_operation(ctx, workflow, attributes.scheduled_event_id)?;
            let token = attributes.operation_token.clone();
            return operation::start(ctx, operation, at(&attributes.request_id), token);
        }
        Some(A::NexusOperationCompletedEventAttributes(attributes)) => {
            let id = attributes.scheduled_event_id;
            let operation = scheduled_operation(ctx, workflow, id)?;
            let result = attributes.result.clone();
            operation::succeed(ctx, operation, at(&attributes.request_id), result)?;
            id
        }
        Some(A::NexusOperationFailedEventAttributes(attributes)) => {
            let id = attributes.scheduled_event_id;
            let operation = scheduled_operation(ctx, workflow, id)?;
            let cause = cause(attributes.failure.as_ref());
            operation::fail(ctx, operation, &at(&attributes.request_id), cause)?;
            id
        }
        Some(A::NexusOperationCanceledEventAttributes(attributes)) => {
            let id = attributes.scheduled_event_id;
            let operation = scheduled_operation(ctx, workflow, id)?;
            let cause = cause(attributes.failure.as_ref());
            operation::cancel(ctx, operation, &at(&attributes.request_id), cause)?;
            id
        }
        Some(A::NexusOperationTimedOutEventAttributes(attributes)) => {
            let id = attributes.scheduled_event_id;
            let operation = scheduled_operation(ctx, workflow, id)?;
            operation::time_out(ctx, operation, cause(attributes.failure.as_ref()), false)?;
            id
        }
        _ => {
            return Err(internal(format!(
                "no event definition registered for {:?}",
                event.event_type()
            )));
        }
    };
    ctx.remove_item(workflow, OPERATIONS, &closed)
}

/// `CherryPick`: applies an event of another branch of the history, for example after a reset. Returns
/// whether it applied. Commands are never taken over, as the workflow repeats them.
pub fn cherry_pick(
    ctx: &mut MutableContext<'_>,
    workflow: Handle<Workflow>,
    event: &HistoryEvent,
    exclude_nexus: bool,
) -> Result<bool, ServiceError> {
    if exclude_nexus || is_workflow_task_trigger(event.event_type()) == Some(false) {
        return Ok(false);
    }
    match apply_event(ctx, workflow, event) {
        Ok(()) => Ok(true),
        Err(error)
            if matches!(
                error.kind(),
                ErrorKind::NotFound { .. } | ErrorKind::FailedPrecondition
            ) =>
        {
            Ok(false)
        }
        Err(error) => Err(error),
    }
}

/// `addAndApplyHistoryEvent`.
pub(super) fn add_event(
    ctx: &mut MutableContext<'_>,
    workflow: Handle<Workflow>,
    event: HistoryEvent,
) -> Result<(), ServiceError> {
    let event = ctx.workflow()?.add_history_event(event)?;
    apply_event(ctx, workflow, &event)
}

fn new_event(event_type: EventType, attributes: Attributes) -> HistoryEvent {
    HistoryEvent {
        event_type: event_type.into(),
        attributes: Some(attributes),
        ..Default::default()
    }
}

fn pack<T: Name>(data: &T) -> Result<Any, ServiceError> {
    Any::from_msg(data)
        .map_err(|error| internal(format!("failed to marshal parent data: {error}")))
}

fn unpack<T: Name + Default>(data: Option<&Any>, what: &str) -> Result<T, ServiceError> {
    let failed = |error: &dyn std::fmt::Display| {
        internal(format!("failed to unmarshal {what} parent data: {error}"))
    };
    data.ok_or_else(|| failed(&"it is missing"))?
        .to_msg()
        .map_err(|error| failed(&error))
}

/// Where the operation was scheduled. The token loads that event.
pub fn parent_data(
    ctx: &Context<'_>,
    operation: Handle<Operation>,
) -> Result<NexusOperationParentData, ServiceError> {
    unpack(
        ctx.data(operation)?.parent_data.as_ref(),
        "nexus operation",
    )
}

/// The IDs of the events that scheduled the operation and requested its cancellation.
fn cancellation_events(
    ctx: &mut MutableContext<'_>,
    operation: Handle<Operation>,
) -> Result<(i64, i64), ServiceError> {
    let scheduled = parent_data(&ctx.as_context(), operation)?;
    let cancellation = ctx
        .component(operation, CANCELLATION)?
        .ok_or_else(|| internal("the nexus operation has no cancellation".into()))?;
    let requested: NexusCancellationParentData = unpack(
        ctx.data(cancellation)?.parent_data.as_ref(),
        "nexus cancellation",
    )?;
    Ok((scheduled.scheduled_event_id, requested.requested_event_id))
}

/// What the events about the end of an operation have in common.
struct End {
    scheduled_event_id: i64,
    request_id: String,
    failure: Option<Failure>,
}

impl End {
    fn new(
        ctx: &MutableContext<'_>,
        operation: Handle<Operation>,
        cause: Failure,
    ) -> Result<Self, ServiceError> {
        let scheduled_event_id = parent_data(&ctx.as_context(), operation)?.scheduled_event_id;
        let state = ctx.data(operation)?;
        let info = NexusOperationFailureInfo {
            endpoint: state.endpoint.clone(),
            service: state.service.clone(),
            operation: state.operation.clone(),
            operation_token: state.operation_token.clone(),
            scheduled_event_id,
            ..Default::default()
        };
        Ok(Self {
            scheduled_event_id,
            request_id: state.request_id.clone(),
            failure: Some(Failure {
                message: "nexus operation completed unsuccessfully".into(),
                cause: Some(Box::new(cause)),
                failure_info: Some(FailureInfo::NexusOperationExecutionFailureInfo(info)),
                ..Default::default()
            }),
        })
    }
}

/// Adds events for the results of operations.
pub(super) struct Store;

impl OperationStore for Store {
    fn on_started(
        &self,
        ctx: &mut MutableContext<'_>,
        store: NodeId,
        operation: Handle<Operation>,
        token: String,
        start_time: Option<DateTime<Utc>>,
        links: Vec<Link>,
    ) -> Result<(), ServiceError> {
        let workflow = ctx.handle(store)?;
        let attributes = NexusOperationStartedEventAttributes {
            scheduled_event_id: parent_data(&ctx.as_context(), operation)?.scheduled_event_id,
            request_id: ctx.data(operation)?.request_id.clone(),
            operation_token: token,
            ..Default::default()
        };
        let event = HistoryEvent {
            links,
            // Is known if the operation completed before its start was saved.
            event_time: start_time.map(to_proto_timestamp),
            ..new_event(
                EventType::NexusOperationStarted,
                Attributes::NexusOperationStartedEventAttributes(attributes),
            )
        };
        add_event(ctx, workflow, event)
    }

    fn on_completed(
        &self,
        ctx: &mut MutableContext<'_>,
        store: NodeId,
        operation: Handle<Operation>,
        result: Option<Payload>,
        links: Vec<Link>,
    ) -> Result<(), ServiceError> {
        let workflow = ctx.handle(store)?;
        let attributes = NexusOperationCompletedEventAttributes {
            scheduled_event_id: parent_data(&ctx.as_context(), operation)?.scheduled_event_id,
            result,
            request_id: ctx.data(operation)?.request_id.clone(),
        };
        let event = HistoryEvent {
            links,
            ..new_event(
                EventType::NexusOperationCompleted,
                Attributes::NexusOperationCompletedEventAttributes(attributes),
            )
        };
        add_event(ctx, workflow, event)
    }

    fn on_failed(
        &self,
        ctx: &mut MutableContext<'_>,
        store: NodeId,
        operation: Handle<Operation>,
        cause: Failure,
    ) -> Result<(), ServiceError> {
        let workflow = ctx.handle(store)?;
        let end = End::new(ctx, operation, cause)?;
        let attributes = NexusOperationFailedEventAttributes {
            scheduled_event_id: end.scheduled_event_id,
            failure: end.failure,
            request_id: end.request_id,
        };
        let event = new_event(
            EventType::NexusOperationFailed,
            Attributes::NexusOperationFailedEventAttributes(attributes),
        );
        add_event(ctx, workflow, event)
    }

    fn on_canceled(
        &self,
        ctx: &mut MutableContext<'_>,
        store: NodeId,
        operation: Handle<Operation>,
        cause: Failure,
    ) -> Result<(), ServiceError> {
        let workflow = ctx.handle(store)?;
        let end = End::new(ctx, operation, cause)?;
        let attributes = NexusOperationCanceledEventAttributes {
            scheduled_event_id: end.scheduled_event_id,
            failure: end.failure,
            request_id: end.request_id,
        };
        let event = new_event(
            EventType::NexusOperationCanceled,
            Attributes::NexusOperationCanceledEventAttributes(attributes),
        );
        add_event(ctx, workflow, event)
    }

    fn on_timed_out(
        &self,
        ctx: &mut MutableContext<'_>,
        store: NodeId,
        operation: Handle<Operation>,
        cause: Failure,
        _from_attempt: bool,
    ) -> Result<(), ServiceError> {
        let workflow = ctx.handle(store)?;
        let end = End::new(ctx, operation, cause)?;
        let attributes = NexusOperationTimedOutEventAttributes {
            scheduled_event_id: end.scheduled_event_id,
            failure: end.failure,
            request_id: end.request_id,
        };
        let event = new_event(
            EventType::NexusOperationTimedOut,
            Attributes::NexusOperationTimedOutEventAttributes(attributes),
        );
        add_event(ctx, workflow, event)
    }

    fn on_cancellation_completed(
        &self,
        ctx: &mut MutableContext<'_>,
        store: NodeId,
        operation: Handle<Operation>,
    ) -> Result<(), ServiceError> {
        let workflow = ctx.handle(store)?;
        let (scheduled_event_id, requested_event_id) = cancellation_events(ctx, operation)?;
        let attributes = NexusOperationCancelRequestCompletedEventAttributes {
            requested_event_id,
            scheduled_event_id,
            ..Default::default()
        };
        let event = HistoryEvent {
            // Older SDKs do not know it.
            worker_may_ignore: true,
            ..new_event(
                EventType::NexusOperationCancelRequestCompleted,
                Attributes::NexusOperationCancelRequestCompletedEventAttributes(attributes),
            )
        };
        add_event(ctx, workflow, event)
    }

    fn on_cancellation_failed(
        &self,
        ctx: &mut MutableContext<'_>,
        store: NodeId,
        operation: Handle<Operation>,
        cause: Failure,
    ) -> Result<(), ServiceError> {
        let workflow = ctx.handle(store)?;
        let (scheduled_event_id, requested_event_id) = cancellation_events(ctx, operation)?;
        let attributes = NexusOperationCancelRequestFailedEventAttributes {
            requested_event_id,
            scheduled_event_id,
            failure: Some(cause),
            ..Default::default()
        };
        let event = HistoryEvent {
            worker_may_ignore: true,
            ..new_event(
                EventType::NexusOperationCancelRequestFailed,
                Attributes::NexusOperationCancelRequestFailedEventAttributes(attributes),
            )
        };
        add_event(ctx, workflow, event)
    }
}

/// `IsExecutionSkippable`: whether the time of the workflow can advance as far as its operations are
/// concerned.
pub fn allow_time_skipping(ctx: &Context<'_>, workflow: Handle<Workflow>) -> bool {
    let check = || -> Result<bool, ServiceError> {
        for id in ctx.keys(workflow, OPERATIONS)? {
            if let Some(operation) = ctx.item(workflow, OPERATIONS, &id)?
                && !operation::allows_time_skipping(ctx, operation)?
            {
                return Ok(false);
            }
        }
        Ok(true)
    };
    check().unwrap_or_else(|error| {
        tracing::error!(%error, "failed to check whether Nexus operations allow time skipping");
        false
    })
}

/// `BuildPendingNexusOperationInfos`. Only the history service knows whether the circuit breaker of an
/// endpoint is open (`blocked`) and whether requests to a destination are being rate limited
/// (`throttled`).
pub fn pending_operations(
    ctx: &Context<'_>,
    workflow: Handle<Workflow>,
    blocked: impl Fn(&str) -> bool,
    throttled: impl Fn(&str) -> bool,
) -> Result<Vec<PendingNexusOperationInfo>, ServiceError> {
    let mut infos = Vec::new();
    for id in ctx.keys(workflow, OPERATIONS)? {
        let Some(operation) = ctx.item(workflow, OPERATIONS, &id)? else {
            continue;
        };
        let data = ctx.data(operation)?;
        if data.status() == OperationStatus::Unspecified {
            return Err(internal("Nexus operation with UNSPECIFIED state".into()));
        }
        let mut state = operation::pending_state(data.status());
        if state == PendingNexusOperationState::Unspecified {
            continue;
        }
        let destination = operation::task_destination(&data.endpoint);
        let blocked = || {
            if !destination.is_empty() && blocked(destination) {
                Some("The circuit breaker is open.")
            } else if throttled(destination) {
                Some("Requests from this namespace to the endpoint are being rate limited.")
            } else {
                None
            }
        };
        let mut blocked_reason = "";
        if state == PendingNexusOperationState::Scheduled
            && let Some(reason) = blocked()
        {
            state = PendingNexusOperationState::Blocked;
            blocked_reason = reason;
        }
        let cancellation_info = match ctx.component(operation, CANCELLATION)? {
            Some(cancellation) => {
                let data = ctx.data(cancellation)?;
                let mut state = cancellation::api_state(data.status());
                let mut blocked_reason = "";
                if state == NexusOperationCancellationState::Scheduled
                    && let Some(reason) = blocked()
                {
                    state = NexusOperationCancellationState::Blocked;
                    blocked_reason = reason;
                }
                Some(NexusOperationCancellationInfo {
                    requested_time: data.requested_time,
                    state: state.into(),
                    attempt: data.attempt,
                    last_attempt_complete_time: data.last_attempt_complete_time,
                    last_attempt_failure: data.last_attempt_failure.clone(),
                    next_attempt_schedule_time: data.next_attempt_schedule_time,
                    blocked_reason: blocked_reason.into(),
                })
            }
            None => None,
        };
        #[expect(deprecated, reason = "older clients use the ID")]
        let info = PendingNexusOperationInfo {
            endpoint: data.endpoint.clone(),
            service: data.service.clone(),
            operation: data.operation.clone(),
            operation_id: data.operation_token.clone(),
            operation_token: data.operation_token.clone(),
            scheduled_event_id: id,
            schedule_to_close_timeout: data.schedule_to_close_timeout,
            schedule_to_start_timeout: data.schedule_to_start_timeout,
            start_to_close_timeout: data.start_to_close_timeout,
            scheduled_time: data.scheduled_time,
            state: state.into(),
            attempt: data.attempt,
            last_attempt_complete_time: data.last_attempt_complete_time,
            last_attempt_failure: data.last_attempt_failure.clone(),
            next_attempt_schedule_time: data.next_attempt_schedule_time,
            cancellation_info,
            blocked_reason: blocked_reason.into(),
        };
        infos.push(info);
    }
    Ok(infos)
}
