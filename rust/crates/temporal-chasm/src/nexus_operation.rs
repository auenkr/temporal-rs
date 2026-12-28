//! Nexus operations of workflows and standalone ones (`chasm/lib/nexusoperation`).
//!
//! This has the state machines, their tasks and the API conversions. Calls to endpoints, the RPC
//! service, links of requests and metrics are not ported yet, see `doc/memory/chasm.md`.

pub mod cancellation;
mod describe;
pub use describe::describe;

use chrono::{DateTime, Utc};
use temporal_common::backoff::RetryPolicy;
use temporal_common::error::ServiceError;
use temporal_common::go::Duration;
use temporal_common::timestamp::{from_proto_duration, from_proto_timestamp, to_proto_timestamp};
use temporal_namespace::Namespace;
use temporal_nexus::SYSTEM_ENDPOINT;
use temporal_proto::temporal::api::common::v1::{Link, Payload};
use temporal_proto::temporal::api::enums::v1::{
    IndexedValueType, NexusOperationExecutionStatus as ExecutionStatus, NexusOperationWaitStage,
    PendingNexusOperationState, TimeoutType,
};
use temporal_proto::temporal::api::failure::v1::{
    Failure, TerminatedFailureInfo, TimeoutFailureInfo, failure::FailureInfo,
};
use temporal_proto::temporal::api::nexus::v1::PropagatedSerializationContext;
use temporal_proto::temporal::api::workflowservice::v1::{
    PollNexusOperationExecutionResponse, StartNexusOperationExecutionRequest,
    poll_nexus_operation_execution_response as poll,
};
use temporal_proto::temporal::server::api::persistence::v1::{
    ChasmNexusCompletion, chasm_nexus_completion,
};
use temporal_proto::temporal::server::chasm::lib::callbacks::proto::v1::CallbackMetadata;
use temporal_proto::temporal::server::chasm::lib::nexusoperation::proto::v1::{
    CancellationState, CancellationStatus, InvocationBackoffTask, InvocationTask,
    NexusOperationTerminateState, OperationOutcome, OperationRequestData, OperationState,
    OperationStatus as Status, ScheduleToCloseTimeoutTask, ScheduleToStartTimeoutTask,
    StartNexusOperationRequest, StartToCloseTimeoutTask, operation_outcome,
};

use crate::callback::{self, Callback, CallbackRequestId, Holder, Host, Usage};
use crate::component::{
    Component, ComponentField, ComponentMap, DataField, Handle, LifecycleState, NodeId,
    TerminateRequest,
};
use crate::context::{Context, MutableContext};
use crate::registry::{ComponentType, Library};
use crate::search_attribute::{SearchAttribute, SearchAttributeKey};
use crate::task::{
    PureTaskHandler, SideEffectTaskHandler, TaskAttributes, TaskHandler, TaskInvocation, TaskType,
};
use crate::transition;
use crate::visibility::{self, Visibility};

use cancellation::Cancellation;

/// Invocations and cancellations share limits on the outbound queue.
pub const TASK_GROUP: &str = "nexus";

pub const REQUEST_DATA: DataField<OperationRequestData> = DataField::new("RequestData");
pub(crate) const CANCELLATION: ComponentField<Cancellation> = ComponentField::new("Cancellation");
const OUTCOME: DataField<OperationOutcome> = DataField::new("Outcome");
const VISIBILITY: ComponentField<Visibility> = ComponentField::new("Visibility");
const CALLBACKS: ComponentMap<String, Callback> = ComponentMap::new("Callbacks");

const fn keyword(alias: &'static str, field: &'static str) -> SearchAttributeKey {
    SearchAttributeKey::new(alias, field, IndexedValueType::Keyword)
}

const ENDPOINT_ATTRIBUTE: SearchAttributeKey = keyword("Endpoint", "TemporalKeyword01");
const SERVICE_ATTRIBUTE: SearchAttributeKey = keyword("Service", "TemporalKeyword02");
const OPERATION_ATTRIBUTE: SearchAttributeKey = keyword("Operation", "TemporalKeyword03");
const REQUEST_ID_ATTRIBUTE: SearchAttributeKey = keyword("RequestId", "TemporalKeyword04");
const STATUS_ATTRIBUTE: SearchAttributeKey =
    keyword("ExecutionStatus", "TemporalLowCardinalityKeyword01");

/// Go's `NewNilLibrary`, as nothing is called here. `principals` tells whether the principals of
/// standalone operations are recorded.
pub fn library(principals: impl Fn(&Namespace) -> bool + Send + Sync + 'static) -> Library {
    Library::new("nexusoperation")
        .component(ComponentType::new::<Operation>("operation").record_principals(principals))
        .component(ComponentType::new::<Cancellation>("cancellation"))
        .task(TaskType::side_effect("invocation", Invocation).group(TASK_GROUP))
        .task(TaskType::pure("invocationBackoff", Backoff))
        .task(TaskType::pure(
            "scheduleToStartTimeout",
            ScheduleToStartTimeout,
        ))
        .task(TaskType::pure("startToCloseTimeout", StartToCloseTimeout))
        .task(TaskType::pure(
            "scheduleToCloseTimeout",
            ScheduleToCloseTimeout,
        ))
        .task(TaskType::side_effect("cancellation", cancellation::Invocation).group(TASK_GROUP))
        .task(TaskType::pure("cancellationBackoff", cancellation::Backoff))
}

/// A component that has operations as children and decides what their results do. Register it with
/// [`ComponentType::implements`]. `store` is the ID of that component.
pub trait OperationStore: Sync {
    fn on_started(
        &self,
        ctx: &mut MutableContext<'_>,
        store: NodeId,
        operation: Handle<Operation>,
        token: String,
        start_time: Option<DateTime<Utc>>,
        links: Vec<Link>,
    ) -> Result<(), ServiceError>;

    fn on_completed(
        &self,
        ctx: &mut MutableContext<'_>,
        store: NodeId,
        operation: Handle<Operation>,
        result: Option<Payload>,
        links: Vec<Link>,
    ) -> Result<(), ServiceError>;

    fn on_failed(
        &self,
        ctx: &mut MutableContext<'_>,
        store: NodeId,
        operation: Handle<Operation>,
        cause: Failure,
    ) -> Result<(), ServiceError>;

    fn on_canceled(
        &self,
        ctx: &mut MutableContext<'_>,
        store: NodeId,
        operation: Handle<Operation>,
        cause: Failure,
    ) -> Result<(), ServiceError>;

    fn on_timed_out(
        &self,
        ctx: &mut MutableContext<'_>,
        store: NodeId,
        operation: Handle<Operation>,
        cause: Failure,
        from_attempt: bool,
    ) -> Result<(), ServiceError>;

    fn on_cancellation_completed(
        &self,
        ctx: &mut MutableContext<'_>,
        store: NodeId,
        operation: Handle<Operation>,
    ) -> Result<(), ServiceError>;

    fn on_cancellation_failed(
        &self,
        ctx: &mut MutableContext<'_>,
        store: NodeId,
        operation: Handle<Operation>,
        cause: Failure,
    ) -> Result<(), ServiceError>;
}

/// An operation. The parent is its [`OperationStore`], or it is the root and has none.
pub struct Operation;

impl Component for Operation {
    type Data = OperationState;

    const FIELDS: &'static [&'static str] = &[
        REQUEST_DATA.name(),
        CANCELLATION.name(),
        OUTCOME.name(),
        VISIBILITY.name(),
        CALLBACKS.name(),
    ];

    fn lifecycle_state(
        ctx: &Context<'_>,
        this: Handle<Self>,
    ) -> Result<LifecycleState, ServiceError> {
        Ok(lifecycle_state(ctx.data(this)?.status()))
    }

    fn search_attributes(
        ctx: &Context<'_>,
        this: Handle<Self>,
    ) -> Result<Option<Vec<SearchAttribute>>, ServiceError> {
        let state = ctx.data(this)?;
        Ok(Some(vec![
            ENDPOINT_ATTRIBUTE.value(state.endpoint.clone()),
            SERVICE_ATTRIBUTE.value(state.service.clone()),
            OPERATION_ATTRIBUTE.value(state.operation.clone()),
            REQUEST_ID_ATTRIBUTE.value(state.request_id.clone()),
            STATUS_ATTRIBUTE.value(format!("{:?}", execution_status(state.status()))),
        ]))
    }

    fn terminate(
        ctx: &mut MutableContext<'_>,
        this: Handle<Self>,
        request: &TerminateRequest,
    ) -> Result<(), ServiceError> {
        let state = ctx.data_mut(this)?;
        if let Some(earlier) = &state.terminate_state {
            if earlier.request_id != request.request_id {
                return Err(ServiceError::failed_precondition(format!(
                    "already terminated with request ID {}",
                    earlier.request_id
                )));
            }
            return Ok(());
        }
        if !OPEN.contains(&state.status()) {
            return Err(already_completed());
        }
        state.terminate_state = Some(NexusOperationTerminateState {
            request_id: request.request_id.clone(),
        });
        touch_store(ctx, this)?;
        let failure = Failure {
            message: request.reason.clone(),
            failure_info: Some(FailureInfo::TerminatedFailureInfo(TerminatedFailureInfo {
                identity: request.identity.clone(),
            })),
            ..Default::default()
        };
        let now = ctx.now();
        resolve_unsuccessfully(ctx, this, Status::Terminated, failure, now, false)
    }
}

impl Holder for Operation {
    const COMPLETION_CALLBACKS: ComponentMap<String, Callback> = CALLBACKS;
}

impl Host for Operation {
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

/// The transitions that close an operation are possible from these.
const OPEN: [Status; 3] = [Status::Scheduled, Status::Started, Status::BackingOff];
const NOT_STARTED: [Status; 2] = [Status::Scheduled, Status::BackingOff];

fn lifecycle_state(status: Status) -> LifecycleState {
    match status {
        Status::Succeeded => LifecycleState::Completed,
        Status::Failed | Status::Canceled | Status::TimedOut | Status::Terminated => {
            LifecycleState::Failed
        }
        Status::Unspecified | Status::Scheduled | Status::BackingOff | Status::Started => {
            LifecycleState::Running
        }
    }
}

fn already_completed() -> ServiceError {
    ServiceError::failed_precondition("operation already completed")
}

/// Tasks for the system endpoint go to the transfer queue, others to the outbound queue.
pub(crate) fn task_destination(endpoint: &str) -> &str {
    if endpoint == SYSTEM_ENDPOINT {
        ""
    } else {
        endpoint
    }
}

type Store = (NodeId, &'static dyn OperationStore);

/// Marks the store as changed, as in Go.
fn store(
    ctx: &mut MutableContext<'_>,
    this: Handle<Operation>,
) -> Result<Option<Store>, ServiceError> {
    ctx.parent_as::<dyn OperationStore, _>(this)
}

/// Go reads the type of the workflow through the mutable context when it records metrics. That marks
/// the store as changed.
fn touch_store(ctx: &mut MutableContext<'_>, this: Handle<Operation>) -> Result<(), ServiceError> {
    store(ctx, this).map(|_| ())
}

fn invoke(ctx: &mut MutableContext<'_>, this: Handle<Operation>) -> Result<(), ServiceError> {
    let state = ctx.data_mut(this)?;
    state.attempt += 1;
    state.set_status(Status::Scheduled);
    let attempt = state.attempt;
    let attributes = TaskAttributes::to(task_destination(&state.endpoint));
    ctx.add_task::<Invocation>(this, attributes, InvocationTask { attempt })
}

fn deadline(
    start: DateTime<Utc>,
    timeout: Option<&prost_types::Duration>,
) -> Option<TaskAttributes> {
    let timeout = from_proto_duration(timeout);
    (timeout != Duration::ZERO).then(|| TaskAttributes::at(transition::add(start, timeout)))
}

/// `TransitionScheduled`: starts a new operation.
pub fn schedule(ctx: &mut MutableContext<'_>, this: Handle<Operation>) -> Result<(), ServiceError> {
    let state = ctx.data_mut(this)?;
    transition::check(state.status(), &[Status::Unspecified])?;
    let start = from_proto_timestamp(state.scheduled_time.as_ref());
    let to_start = deadline(start, state.schedule_to_start_timeout.as_ref());
    let to_close = deadline(start, state.schedule_to_close_timeout.as_ref());
    invoke(ctx, this)?;
    if let Some(attributes) = to_start {
        ctx.add_task::<ScheduleToStartTimeout>(this, attributes, ScheduleToStartTimeoutTask {})?;
    }
    if let Some(attributes) = to_close {
        ctx.add_task::<ScheduleToCloseTimeout>(this, attributes, ScheduleToCloseTimeoutTask {})?;
    }
    Ok(())
}

/// `transitionAttemptFailed`.
fn attempt_failed(
    ctx: &mut MutableContext<'_>,
    this: Handle<Operation>,
    failure: Failure,
    retry_policy: &dyn RetryPolicy<()>,
) -> Result<(), ServiceError> {
    let now = ctx.now();
    let state = ctx.data_mut(this)?;
    transition::check(state.status(), &[Status::Scheduled])?;
    let attempt = state.attempt;
    let next = transition::next_attempt(now, attempt, retry_policy, &())?;
    state.last_attempt_complete_time = Some(to_proto_timestamp(now));
    state.last_attempt_failure = Some(failure);
    state.next_attempt_schedule_time = Some(to_proto_timestamp(next));
    state.set_status(Status::BackingOff);
    ctx.add_task::<Backoff>(
        this,
        TaskAttributes::at(next),
        InvocationBackoffTask { attempt },
    )
}

/// `transitionRescheduled`.
fn reschedule(ctx: &mut MutableContext<'_>, this: Handle<Operation>) -> Result<(), ServiceError> {
    let state = ctx.data_mut(this)?;
    transition::check(state.status(), &[Status::BackingOff])?;
    state.next_attempt_schedule_time = None;
    invoke(ctx, this)
}

/// Where an event of an operation comes from.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct Event {
    /// The request ID that the source knows, or empty. The event is refused if the operation has
    /// another one.
    pub request_id: String,
    /// `None` for now.
    pub time: Option<DateTime<Utc>>,
}

fn check_event(
    state: &OperationState,
    sources: &[Status],
    event: &Event,
) -> Result<(), ServiceError> {
    transition::check(state.status(), sources)?;
    if !event.request_id.is_empty() && event.request_id != state.request_id {
        return Err(transition::invalid(format_args!(
            ": event request ID {:?} does not match operation request ID {:?}",
            event.request_id, state.request_id
        )));
    }
    Ok(())
}

/// `TransitionStarted`: the operation runs until a completion with this token arrives.
pub fn start(
    ctx: &mut MutableContext<'_>,
    this: Handle<Operation>,
    event: Event,
    token: String,
) -> Result<(), ServiceError> {
    let now = ctx.now();
    let state = ctx.data_mut(this)?;
    check_event(state, &NOT_STARTED, &event)?;
    let start = event.time.unwrap_or(now);
    let started_time = Some(to_proto_timestamp(start));
    state.started_time = started_time;
    // The completion can arrive before the result of the attempt is saved.
    state.last_attempt_complete_time = started_time;
    state.last_attempt_failure = None;
    state.next_attempt_schedule_time = None;
    state.operation_token = token;
    state.set_status(Status::Started);
    let timeout = deadline(start, state.start_to_close_timeout.as_ref());
    let endpoint = state.endpoint.clone();
    touch_store(ctx, this)?;
    if let Some(attributes) = timeout {
        ctx.add_task::<StartToCloseTimeout>(this, attributes, StartToCloseTimeoutTask {})?;
    }
    // A cancellation that was requested earlier had to wait for the token.
    if let Some(cancellation) = ctx.component(this, CANCELLATION)?
        && ctx.data(cancellation)?.status() == CancellationStatus::Unspecified
    {
        cancellation::schedule(ctx, cancellation, &endpoint)?;
    }
    Ok(())
}

fn set_outcome(
    ctx: &mut MutableContext<'_>,
    this: Handle<Operation>,
    variant: operation_outcome::Variant,
) -> Result<(), ServiceError> {
    if ctx.data_field(this, OUTCOME)?.is_none() {
        ctx.set_data(this, OUTCOME, OperationOutcome::default())?;
    }
    if let Some(outcome) = ctx.data_field(this, OUTCOME)? {
        outcome.variant = Some(variant);
    }
    Ok(())
}

/// `TransitionSucceeded`.
pub fn succeed(
    ctx: &mut MutableContext<'_>,
    this: Handle<Operation>,
    event: Event,
    result: Option<Payload>,
) -> Result<(), ServiceError> {
    let now = ctx.now();
    let state = ctx.data_mut(this)?;
    check_event(state, &OPEN, &event)?;
    state.next_attempt_schedule_time = None;
    state.closed_time = Some(to_proto_timestamp(event.time.unwrap_or(now)));
    state.set_status(Status::Succeeded);
    let successful = operation_outcome::Successful { result };
    set_outcome(
        ctx,
        this,
        operation_outcome::Variant::Successful(successful),
    )?;
    touch_store(ctx, this)?;
    callback::schedule_completion_callbacks(ctx, this)
}

/// A failure of the last attempt is stored only as such, others as the outcome.
fn resolve_unsuccessfully(
    ctx: &mut MutableContext<'_>,
    this: Handle<Operation>,
    status: Status,
    failure: Failure,
    close_time: DateTime<Utc>,
    from_attempt: bool,
) -> Result<(), ServiceError> {
    let now = ctx.now();
    if from_attempt {
        let state = ctx.data_mut(this)?;
        state.last_attempt_complete_time = Some(to_proto_timestamp(now));
        state.last_attempt_failure = Some(failure);
    } else {
        let failed = operation_outcome::Failed {
            failure: Some(failure),
        };
        set_outcome(ctx, this, operation_outcome::Variant::Failed(failed))?;
    }
    let state = ctx.data_mut(this)?;
    state.closed_time = Some(to_proto_timestamp(close_time));
    state.next_attempt_schedule_time = None;
    state.set_status(status);
    callback::schedule_completion_callbacks(ctx, this)
}

fn close_unsuccessfully(
    ctx: &mut MutableContext<'_>,
    this: Handle<Operation>,
    status: Status,
    event: &Event,
    failure: Failure,
) -> Result<(), ServiceError> {
    let state = ctx.data_mut(this)?;
    check_event(state, &OPEN, event)?;
    // Attempts are only made in this state.
    let from_attempt = state.status() == Status::Scheduled;
    touch_store(ctx, this)?;
    let time = event.time.unwrap_or(ctx.now());
    resolve_unsuccessfully(ctx, this, status, failure, time, from_attempt)
}

/// `TransitionFailed`.
pub fn fail(
    ctx: &mut MutableContext<'_>,
    this: Handle<Operation>,
    event: &Event,
    failure: Failure,
) -> Result<(), ServiceError> {
    close_unsuccessfully(ctx, this, Status::Failed, event, failure)
}

/// `TransitionCanceled`.
pub fn cancel(
    ctx: &mut MutableContext<'_>,
    this: Handle<Operation>,
    event: &Event,
    failure: Failure,
) -> Result<(), ServiceError> {
    close_unsuccessfully(ctx, this, Status::Canceled, event, failure)
}

/// `TransitionTimedOut`.
pub fn time_out(
    ctx: &mut MutableContext<'_>,
    this: Handle<Operation>,
    failure: Failure,
    from_attempt: bool,
) -> Result<(), ServiceError> {
    transition::check(ctx.data_mut(this)?.status(), &OPEN)?;
    touch_store(ctx, this)?;
    let now = ctx.now();
    resolve_unsuccessfully(ctx, this, Status::TimedOut, failure, now, from_attempt)
}

/// `RequestCancel`. The request is sent once the operation has started. Repeating a request does
/// nothing, even if the operation is closed.
pub fn request_cancel(
    ctx: &mut MutableContext<'_>,
    this: Handle<Operation>,
    request: CancellationState,
) -> Result<(), ServiceError> {
    request_cancel_if_new(ctx, this, request).map(|_| ())
}

pub fn request_cancel_if_new(
    ctx: &mut MutableContext<'_>,
    this: Handle<Operation>,
    request: CancellationState,
) -> Result<bool, ServiceError> {
    let earlier = match ctx.component(this, CANCELLATION)? {
        Some(cancellation) => Some(ctx.data(cancellation)?.request_id.clone()),
        None => None,
    };
    if earlier.as_ref() == Some(&request.request_id) {
        return Ok(false);
    }
    let state = ctx.data_mut(this)?;
    if !OPEN.contains(&state.status()) {
        return Err(already_completed());
    }
    if let Some(earlier) = earlier {
        return Err(ServiceError::failed_precondition(format!(
            "cancellation already requested with request ID {earlier}"
        )));
    }
    let started = state.status() == Status::Started;
    let endpoint = state.endpoint.clone();
    let cancellation = ctx.set_component(this, CANCELLATION, request)?;
    if started {
        cancellation::schedule(ctx, cancellation, &endpoint)?;
    }
    Ok(true)
}

fn on_started(
    ctx: &mut MutableContext<'_>,
    this: Handle<Operation>,
    token: String,
    time: Option<DateTime<Utc>>,
    links: Vec<Link>,
) -> Result<(), ServiceError> {
    if let Some((id, store)) = store(ctx, this)? {
        return store.on_started(ctx, id, this, token, time, links);
    }
    ctx.data_mut(this)?.links.extend(links);
    let event = Event {
        time,
        ..Default::default()
    };
    start(ctx, this, event, token)
}

fn on_completed(
    ctx: &mut MutableContext<'_>,
    this: Handle<Operation>,
    result: Option<Payload>,
    links: Vec<Link>,
) -> Result<(), ServiceError> {
    if let Some((id, store)) = store(ctx, this)? {
        return store.on_completed(ctx, id, this, result, links);
    }
    ctx.data_mut(this)?.links.extend(links);
    succeed(ctx, this, Event::default(), result)
}

fn on_failed(
    ctx: &mut MutableContext<'_>,
    this: Handle<Operation>,
    cause: Failure,
) -> Result<(), ServiceError> {
    match store(ctx, this)? {
        Some((id, store)) => store.on_failed(ctx, id, this, cause),
        None => fail(ctx, this, &Event::default(), cause),
    }
}

fn on_canceled(
    ctx: &mut MutableContext<'_>,
    this: Handle<Operation>,
    cause: Failure,
) -> Result<(), ServiceError> {
    match store(ctx, this)? {
        Some((id, store)) => store.on_canceled(ctx, id, this, cause),
        None => cancel(ctx, this, &Event::default(), cause),
    }
}

fn on_timed_out(
    ctx: &mut MutableContext<'_>,
    this: Handle<Operation>,
    cause: Failure,
    from_attempt: bool,
) -> Result<(), ServiceError> {
    match store(ctx, this)? {
        Some((id, store)) => store.on_timed_out(ctx, id, this, cause, from_attempt),
        None => time_out(ctx, this, cause, from_attempt),
    }
}

/// The result of an attempt to start an operation.
#[derive(Clone, Debug, PartialEq)]
pub enum InvocationResult {
    /// The operation is asynchronous.
    Started {
        token: String,
        links: Vec<Link>,
    },
    Succeeded {
        result: Option<Payload>,
        links: Vec<Link>,
    },
    Canceled(Failure),
    Failed(Failure),
    /// There was no time for another request.
    TimedOut(Failure),
    /// Is tried again.
    AttemptFailed(Failure),
}

/// `saveInvocationResult`.
pub fn save_invocation_result(
    ctx: &mut MutableContext<'_>,
    this: Handle<Operation>,
    result: InvocationResult,
    retry_policy: &dyn RetryPolicy<()>,
) -> Result<(), ServiceError> {
    match result {
        InvocationResult::Started { token, links } => on_started(ctx, this, token, None, links),
        InvocationResult::Succeeded { result, links } => on_completed(ctx, this, result, links),
        InvocationResult::Canceled(failure) => on_canceled(ctx, this, failure),
        InvocationResult::Failed(failure) => on_failed(ctx, this, failure),
        InvocationResult::TimedOut(failure) => on_timed_out(ctx, this, failure, true),
        InvocationResult::AttemptFailed(failure) => {
            attempt_failed(ctx, this, failure, retry_policy)
        }
    }
}

/// `HandleNexusCompletion`: an asynchronous operation finished, maybe before its start was saved.
pub fn handle_completion(
    ctx: &mut MutableContext<'_>,
    this: Handle<Operation>,
    completion: ChasmNexusCompletion,
) -> Result<(), ServiceError> {
    let state = ctx.data_mut(this)?;
    if completion.request_id.is_empty() || completion.request_id != state.request_id {
        return Err(ServiceError::not_found("operation not found"));
    }
    if NOT_STARTED.contains(&state.status()) {
        let time = completion.start_time.as_ref();
        let time = time.map(|time| from_proto_timestamp(Some(time)));
        let token = completion.operation_token;
        on_started(ctx, this, token, time, completion.links)?;
    }
    match completion.outcome {
        Some(chasm_nexus_completion::Outcome::Success(result)) => {
            on_completed(ctx, this, Some(result), Vec::new())
        }
        Some(chasm_nexus_completion::Outcome::Failure(failure)) => match failure.failure_info {
            Some(FailureInfo::CanceledFailureInfo(_)) => on_canceled(ctx, this, failure),
            _ => on_failed(ctx, this, failure),
        },
        None => Err(ServiceError::invalid_argument("invalid completion outcome")),
    }
}

/// The data of a new standalone operation. [`initialize_standalone`] does the rest.
pub fn standalone(request: &StartNexusOperationRequest, now: DateTime<Utc>) -> OperationState {
    let frontend = request.frontend_request.clone().unwrap_or_default();
    OperationState {
        endpoint_id: request.endpoint_id.clone(),
        endpoint: frontend.endpoint,
        service: frontend.service,
        operation: frontend.operation,
        schedule_to_close_timeout: frontend.schedule_to_close_timeout,
        schedule_to_start_timeout: frontend.schedule_to_start_timeout,
        start_to_close_timeout: frontend.start_to_close_timeout,
        scheduled_time: Some(to_proto_timestamp(now)),
        request_id: uuid::Uuid::new_v4().to_string(),
        ..Default::default()
    }
}

/// Adds what belongs to a new standalone operation and schedules it. `validate` checks the callbacks
/// together.
pub fn initialize_standalone(
    ctx: &mut MutableContext<'_>,
    root: Handle<Operation>,
    request: StartNexusOperationExecutionRequest,
    validate: impl FnOnce(Usage) -> Result<(), ServiceError>,
) -> Result<(), ServiceError> {
    if !request.links.is_empty() {
        return Err(ServiceError::unimplemented(
            "links of standalone Nexus operations",
        ));
    }
    let data = OperationRequestData {
        input: request.input,
        nexus_header: request.nexus_header,
        user_metadata: request.user_metadata,
        identity: request.identity,
    };
    ctx.set_data(root, REQUEST_DATA, data)?;
    let attributes = request.search_attributes.unwrap_or_default().indexed_fields;
    visibility::create(ctx, root, VISIBILITY, attributes, Default::default())?;
    callback::validate_and_attach(
        ctx,
        root,
        &request.request_id,
        Some(to_proto_timestamp(ctx.now())),
        &request.completion_callbacks,
        CallbackRequestId::Unique,
        validate,
    )?;
    schedule(ctx, root)
}

/// The result of a closed operation. `None` if it is open or succeeded without a payload.
pub fn outcome(
    ctx: &Context<'_>,
    this: Handle<Operation>,
) -> Result<Option<poll::Outcome>, ServiceError> {
    let state = ctx.data(this)?;
    if !lifecycle_state(state.status()).is_closed() {
        return Ok(None);
    }
    let outcome = ctx.data_field(this, OUTCOME)?;
    Ok(match outcome.and_then(|outcome| outcome.variant.as_ref()) {
        Some(operation_outcome::Variant::Successful(successful)) => {
            successful.result.clone().map(poll::Outcome::Result)
        }
        Some(operation_outcome::Variant::Failed(failed)) => {
            failed.failure.clone().map(poll::Outcome::Failure)
        }
        None => state
            .last_attempt_failure
            .clone()
            .map(poll::Outcome::Failure),
    })
}

/// `isWaitStageReached`.
pub fn is_wait_stage_reached(status: Status, stage: NexusOperationWaitStage) -> bool {
    let closed = lifecycle_state(status).is_closed();
    match stage {
        NexusOperationWaitStage::Started => status == Status::Started || closed,
        NexusOperationWaitStage::Closed => closed,
        NexusOperationWaitStage::Unspecified => false,
    }
}

/// `buildPollResponse`.
pub fn poll_response(
    ctx: &Context<'_>,
    this: Handle<Operation>,
) -> Result<PollNexusOperationExecutionResponse, ServiceError> {
    let state = ctx.data(this)?;
    let stage = if lifecycle_state(state.status()).is_closed() {
        NexusOperationWaitStage::Closed
    } else {
        NexusOperationWaitStage::Started
    };
    Ok(PollNexusOperationExecutionResponse {
        run_id: ctx.execution_key().run_id.clone(),
        wait_stage: stage.into(),
        operation_token: state.operation_token.clone(),
        propagated_nexus_serialization_context: Some(PropagatedSerializationContext {
            endpoint: state.endpoint.clone(),
            service: state.service.clone(),
            operation: state.operation.clone(),
        }),
        outcome: outcome(ctx, this)?,
    })
}

/// `operationExecutionStatus`.
pub fn execution_status(status: Status) -> ExecutionStatus {
    match status {
        Status::Unspecified => ExecutionStatus::Unspecified,
        Status::Scheduled | Status::BackingOff | Status::Started => ExecutionStatus::Running,
        Status::Succeeded => ExecutionStatus::Completed,
        Status::Failed => ExecutionStatus::Failed,
        Status::Canceled => ExecutionStatus::Canceled,
        Status::TimedOut => ExecutionStatus::TimedOut,
        Status::Terminated => ExecutionStatus::Terminated,
    }
}

/// `PendingOperationState`.
pub fn pending_state(status: Status) -> PendingNexusOperationState {
    match status {
        Status::Scheduled => PendingNexusOperationState::Scheduled,
        Status::BackingOff => PendingNexusOperationState::BackingOff,
        Status::Started => PendingNexusOperationState::Started,
        _ => PendingNexusOperationState::Unspecified,
    }
}

/// `AllowsTimeSkipping`: nothing has to finish before the time of the workflow can advance.
pub fn allows_time_skipping(
    ctx: &Context<'_>,
    this: Handle<Operation>,
) -> Result<bool, ServiceError> {
    Ok(ctx.data(this)?.status() == Status::BackingOff
        && ctx.component(this, CANCELLATION)?.is_none())
}

/// Sends the request to start the operation.
pub struct Invocation;

impl TaskHandler for Invocation {
    type Component = Operation;
    type Task = InvocationTask;
}

impl SideEffectTaskHandler for Invocation {
    fn validate(
        &self,
        ctx: &Context<'_>,
        component: Handle<Operation>,
        _invocation: &TaskInvocation,
        task: &InvocationTask,
    ) -> Result<bool, ServiceError> {
        let state = ctx.data(component)?;
        Ok(state.status() == Status::Scheduled && state.attempt == task.attempt)
    }
}

pub struct Backoff;

impl TaskHandler for Backoff {
    type Component = Operation;
    type Task = InvocationBackoffTask;
}

impl PureTaskHandler for Backoff {
    fn validate(
        &self,
        ctx: &Context<'_>,
        component: Handle<Operation>,
        _invocation: &TaskInvocation,
        task: &InvocationBackoffTask,
    ) -> Result<bool, ServiceError> {
        let state = ctx.data(component)?;
        Ok(state.status() == Status::BackingOff && state.attempt == task.attempt)
    }

    fn execute(
        &self,
        ctx: &mut MutableContext<'_>,
        component: Handle<Operation>,
        _attributes: &TaskAttributes,
        _task: &InvocationBackoffTask,
    ) -> Result<(), ServiceError> {
        reschedule(ctx, component)
    }
}

macro_rules! timeouts {
    ($($name:ident($task:ty) of $timeout:expr, while $sources:expr;)*) => {
        $(pub struct $name;

        impl TaskHandler for $name {
            type Component = Operation;
            type Task = $task;
        }

        impl PureTaskHandler for $name {
            fn validate(
                &self,
                ctx: &Context<'_>,
                component: Handle<Operation>,
                _invocation: &TaskInvocation,
                _task: &$task,
            ) -> Result<bool, ServiceError> {
                Ok($sources.contains(&ctx.data(component)?.status()))
            }

            fn execute(
                &self,
                ctx: &mut MutableContext<'_>,
                component: Handle<Operation>,
                _attributes: &TaskAttributes,
                _task: &$task,
            ) -> Result<(), ServiceError> {
                on_timed_out(ctx, component, timeout_failure($timeout), false)
            }
        })*
    };
}

timeouts! {
    ScheduleToStartTimeout(ScheduleToStartTimeoutTask) of TimeoutType::ScheduleToStart,
        while NOT_STARTED;
    StartToCloseTimeout(StartToCloseTimeoutTask) of TimeoutType::StartToClose,
        while [Status::Started];
    ScheduleToCloseTimeout(ScheduleToCloseTimeoutTask) of TimeoutType::ScheduleToClose,
        while OPEN;
}

fn timeout_failure(timeout_type: TimeoutType) -> Failure {
    Failure {
        message: "operation timed out".into(),
        failure_info: Some(FailureInfo::TimeoutFailureInfo(TimeoutFailureInfo {
            timeout_type: timeout_type.into(),
            ..Default::default()
        })),
        ..Default::default()
    }
}

#[cfg(test)]
mod tests;
