//! Callbacks that deliver the result of an execution (`chasm/lib/callback`).
//!
//! This has the state machine, its tasks and how callbacks are attached to other components. The
//! delivery itself is not ported to the live tree yet, see `doc/memory/chasm.md`.

use std::time::Duration as StdDuration;

use chrono::{DateTime, Utc};
use prost::Message;
use prost_types::Timestamp;
use temporal_common::backoff::RetryPolicy;
use temporal_common::error::ServiceError;
use temporal_common::go::Duration;
use temporal_common::timestamp::to_proto_timestamp;
use temporal_nexus::url::Url;
use temporal_proto::temporal::api::common::v1::{self as common, callback as api};
use temporal_proto::temporal::api::enums::v1::CallbackState as ApiState;
use temporal_proto::temporal::api::failure::v1::{
    ApplicationFailureInfo, Failure, failure::FailureInfo,
};
use temporal_proto::temporal::server::chasm::lib::callbacks::proto::v1::{
    self as pb, BackoffTask, CallbackMetadata, CallbackState, CallbackStatus as Status,
    InvocationTask,
};

use crate::component::{Component, ComponentMap, Handle, LifecycleState};
use crate::context::{Context, MutableContext};
use crate::registry::{ComponentType, Library};
use crate::task::{
    PureTaskHandler, SideEffectTaskHandler, TaskAttributes, TaskHandler, TaskInvocation, TaskType,
};

/// Rate limits and circuit breakers of the outbound queue are by this and the destination.
pub const INVOCATION_TASK_GROUP: &str = "callback.invoke";

/// Go's `NewNilLibrary`, as invocations are not executed here.
pub fn library() -> Library {
    Library::new("callback")
        .component(ComponentType::new::<Callback>("callback").detached())
        .task(TaskType::side_effect("invoke", Invocation).group(INVOCATION_TASK_GROUP))
        .task(TaskType::pure("backoff", Backoff))
}

pub struct Callback;

impl Component for Callback {
    type Data = CallbackState;

    fn lifecycle_state(
        ctx: &Context<'_>,
        this: Handle<Self>,
    ) -> Result<LifecycleState, ServiceError> {
        Ok(match ctx.data(this)?.status() {
            Status::Succeeded => LifecycleState::Completed,
            Status::Failed => LifecycleState::Failed,
            _ => LifecycleState::Running,
        })
    }
}

/// `NewCallback`: the data of a callback that waits for the execution to close.
pub fn standby(
    request_id: String,
    registration_time: Option<Timestamp>,
    callback: pb::Callback,
) -> CallbackState {
    CallbackState {
        request_id,
        registration_time,
        callback: Some(callback),
        status: Status::Standby.into(),
        ..Default::default()
    }
}

/// What the outbound queue limits deliveries by. Without one the task goes to the transfer queue.
pub fn destination(callback: Option<&pb::Callback>) -> Result<String, ServiceError> {
    match callback.and_then(|callback| callback.variant.as_ref()) {
        Some(pb::callback::Variant::Nexus(nexus)) => {
            let url = Url::parse(&nexus.url)
                .map_err(|error| ServiceError::internal(format!("failed to parse URL: {error}")))?;
            let host = String::from_utf8_lossy(&url.host);
            Ok(format!("{}://{host}", url.scheme))
        }
        Some(pb::callback::Variant::NexusHandler(handler)) => {
            Ok(format!("nexus-handler://{}", handler.task_queue_name))
        }
        // A newer server knows the variant. An error would fail the transaction that closes the
        // execution.
        None => Ok(String::new()),
    }
}

fn expect_status(state: &CallbackState, expected: Status) -> Result<(), ServiceError> {
    if state.status() == expected {
        return Ok(());
    }
    Err(ServiceError::failed_precondition(format!(
        "invalid transition from {:?}",
        state.status()
    )))
}

fn invoke(ctx: &mut MutableContext<'_>, this: Handle<Callback>) -> Result<(), ServiceError> {
    let state = ctx.data_mut(this)?;
    let destination = destination(state.callback.as_ref())?;
    state.set_status(Status::Scheduled);
    let attempt = state.attempt;
    ctx.add_task::<Invocation>(
        this,
        TaskAttributes::to(destination),
        InvocationTask { attempt },
    )
}

/// `TransitionScheduled`: the execution closed.
pub fn schedule(ctx: &mut MutableContext<'_>, this: Handle<Callback>) -> Result<(), ServiceError> {
    expect_status(ctx.data_mut(this)?, Status::Standby)?;
    invoke(ctx, this)
}

/// `TransitionRescheduled`: the callback waited long enough after a failed attempt.
fn reschedule(ctx: &mut MutableContext<'_>, this: Handle<Callback>) -> Result<(), ServiceError> {
    let state = ctx.data_mut(this)?;
    expect_status(state, Status::BackingOff)?;
    state.next_attempt_schedule_time = None;
    invoke(ctx, this)
}

/// The result of an attempt to deliver a callback.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Outcome {
    Succeeded,
    /// Is tried again.
    AttemptFailed(String),
    Failed(String),
}

fn failure(message: String, non_retryable: bool) -> Failure {
    Failure {
        message,
        failure_info: Some(FailureInfo::ApplicationFailureInfo(
            ApplicationFailureInfo {
                non_retryable,
                ..Default::default()
            },
        )),
        ..Default::default()
    }
}

/// Go's `saveResult` without links from the target.
pub fn save_result(
    ctx: &mut MutableContext<'_>,
    this: Handle<Callback>,
    outcome: Outcome,
    retry_policy: &dyn RetryPolicy<String>,
) -> Result<(), ServiceError> {
    let now = ctx.now();
    let state = ctx.data_mut(this)?;
    expect_status(state, Status::Scheduled)?;
    state.attempt += 1;
    state.last_attempt_complete_time = Some(to_proto_timestamp(now));
    let message = match outcome {
        Outcome::Succeeded => {
            state.last_attempt_failure = None;
            state.set_status(Status::Succeeded);
            return Ok(());
        }
        Outcome::Failed(message) => {
            state.last_attempt_failure = Some(failure(message, true));
            state.set_status(Status::Failed);
            return Ok(());
        }
        Outcome::AttemptFailed(message) => message,
    };
    let attempt = state.attempt;
    // Retries are not limited by time.
    let next = u32::try_from(attempt)
        .ok()
        .and_then(|attempts| retry_policy.next_delay(Duration(0), attempts, &message))
        .and_then(|delay| add(now, delay))
        .ok_or_else(|| ServiceError::internal("invalid callback retry interval"))?;
    state.next_attempt_schedule_time = Some(to_proto_timestamp(next));
    state.last_attempt_failure = Some(failure(message, false));
    state.set_status(Status::BackingOff);
    ctx.add_task::<Backoff>(this, TaskAttributes::at(next), BackoffTask { attempt })
}

fn add(time: DateTime<Utc>, delay: Duration) -> Option<DateTime<Utc>> {
    let delay = StdDuration::from_nanos(u64::try_from(delay.0).ok()?);
    time.checked_add_signed(chrono::TimeDelta::from_std(delay).ok()?)
}

/// Delivers a callback. The attempt in the task is the number of earlier attempts.
pub struct Invocation;

impl TaskHandler for Invocation {
    type Component = Callback;
    type Task = InvocationTask;
}

impl SideEffectTaskHandler for Invocation {
    fn validate(
        &self,
        ctx: &Context<'_>,
        component: Handle<Callback>,
        _invocation: &TaskInvocation,
        task: &InvocationTask,
    ) -> Result<bool, ServiceError> {
        let state = ctx.data(component)?;
        Ok(state.attempt == task.attempt && state.status() == Status::Scheduled)
    }
}

pub struct Backoff;

impl TaskHandler for Backoff {
    type Component = Callback;
    type Task = BackoffTask;
}

impl PureTaskHandler for Backoff {
    fn validate(
        &self,
        ctx: &Context<'_>,
        component: Handle<Callback>,
        _invocation: &TaskInvocation,
        task: &BackoffTask,
    ) -> Result<bool, ServiceError> {
        let state = ctx.data(component)?;
        Ok(state.attempt == task.attempt && state.status() == Status::BackingOff)
    }

    fn execute(
        &self,
        ctx: &mut MutableContext<'_>,
        component: Handle<Callback>,
        _attributes: &TaskAttributes,
        _task: &BackoffTask,
    ) -> Result<(), ServiceError> {
        reschedule(ctx, component)
    }
}

/// `ToAPICallback`. Does not include links that were added when the callback was delivered.
pub fn to_api(callback: &pb::Callback) -> Result<common::Callback, ServiceError> {
    let variant = match callback.variant.clone() {
        Some(pb::callback::Variant::Nexus(nexus)) => api::Variant::Nexus(api::Nexus {
            url: nexus.url,
            header: nexus.header,
        }),
        Some(pb::callback::Variant::NexusHandler(handler)) => {
            api::Variant::NexusHandler(api::NexusHandler {
                task_queue_name: handler.task_queue_name,
                service: handler.service,
                operation: handler.operation,
                source_context: handler.source_context,
            })
        }
        None => {
            return Err(ServiceError::internal(
                "unsupported CHASM callback type: <nil>",
            ));
        }
    };
    Ok(common::Callback {
        links: callback.links.clone(),
        variant: Some(variant),
    })
}

/// `FromAPICallback`.
pub fn from_api(callback: &common::Callback) -> Result<pb::Callback, ServiceError> {
    let variant = match callback.variant.clone() {
        Some(api::Variant::Nexus(nexus)) => pb::callback::Variant::Nexus(pb::callback::Nexus {
            url: nexus.url,
            header: nexus.header,
        }),
        Some(api::Variant::NexusHandler(handler)) => {
            pb::callback::Variant::NexusHandler(pb::callback::NexusHandler {
                task_queue_name: handler.task_queue_name,
                service: handler.service,
                operation: handler.operation,
                source_context: handler.source_context,
            })
        }
        other => {
            let name = match other {
                Some(_) => "*common.Callback_Internal_",
                None => "<nil>",
            };
            return Err(ServiceError::invalid_argument(format!(
                "unsupported callback variant: {name}"
            )));
        }
    };
    Ok(pb::Callback {
        links: callback.links.clone(),
        variant: Some(variant),
    })
}

/// `APIState`: the state and why the callback is blocked. `blocked` tells whether the circuit breaker
/// of a destination is open. Only the history service knows that.
pub fn api_state(
    state: &CallbackState,
    blocked: impl FnOnce(&str) -> bool,
) -> Result<(ApiState, &'static str), ServiceError> {
    let api = match Status::try_from(state.status) {
        Ok(Status::Standby) => ApiState::Standby,
        Ok(Status::Scheduled) => {
            if blocked(&destination(state.callback.as_ref())?) {
                return Ok((ApiState::Blocked, "The circuit breaker is open."));
            }
            ApiState::Scheduled
        }
        Ok(Status::BackingOff) => ApiState::BackingOff,
        Ok(Status::Failed) => ApiState::Failed,
        Ok(Status::Succeeded) => ApiState::Succeeded,
        Ok(Status::Unspecified) => {
            return Err(ServiceError::internal("callback with UNSPECIFIED state"));
        }
        Err(_) => {
            return Err(ServiceError::internal(format!(
                "unknown callback state: {}",
                state.status
            )));
        }
    };
    Ok((api, ""))
}

/// A component whose callbacks are delivered when it closes.
pub trait Holder: Component {
    const COMPLETION_CALLBACKS: ComponentMap<String, Callback>;
}

/// A component to which callbacks can be attached.
pub trait Host: Holder {
    fn callback_metadata<'a>(
        ctx: &'a mut MutableContext<'_>,
        this: Handle<Self>,
    ) -> Result<&'a mut CallbackMetadata, ServiceError>;
}

/// The key of a callback in [`Holder::COMPLETION_CALLBACKS`]. It is persisted.
fn completion_callback_id(request_id: &str, index: usize) -> String {
    format!("{request_id}-{index}")
}

/// Whether a request attached callbacks. A request attaches all of its callbacks or none.
pub fn has_callbacks_for_request<H: Holder>(
    ctx: &Context<'_>,
    holder: Handle<H>,
    request_id: &str,
) -> Result<bool, ServiceError> {
    let first = completion_callback_id(request_id, 0);
    Ok(ctx.item(holder, H::COMPLETION_CALLBACKS, &first)?.is_some())
}

/// How many callbacks an execution has and how large they are.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct Usage {
    pub count: i64,
    pub total_size: i64,
}

impl Usage {
    pub fn of(metadata: &CallbackMetadata) -> Self {
        Self {
            count: metadata.total_callbacks_count,
            total_size: metadata.total_callbacks_size,
        }
    }

    /// Counts callbacks that are not attached yet.
    pub fn reserve(&mut self, callbacks: &[common::Callback]) {
        self.count += callbacks.len() as i64;
        self.total_size += callbacks.iter().map(size).sum::<i64>();
    }
}

fn size(callback: &common::Callback) -> i64 {
    callback.encoded_len() as i64
}

/// Which request ID a new callback gets, which its target uses to recognize repeated deliveries.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CallbackRequestId {
    Unique,
    /// The ID of the request that attaches it. Workflows and standalone activities rely on this.
    Reused,
}

/// Attaches callbacks that were checked one by one. `validate` checks them together with those that
/// the execution has. Does nothing if the request already attached them, even if the host is closed.
pub fn validate_and_attach<H: Host>(
    ctx: &mut MutableContext<'_>,
    host: Handle<H>,
    request_id: &str,
    registration_time: Option<Timestamp>,
    callbacks: &[common::Callback],
    ids: CallbackRequestId,
    validate: impl FnOnce(Usage) -> Result<(), ServiceError>,
) -> Result<(), ServiceError> {
    if callbacks.is_empty() {
        return Ok(());
    }
    if request_id.is_empty() {
        return Err(ServiceError::invalid_argument(
            "cannot attach completion callbacks without a request ID",
        ));
    }
    if has_callbacks_for_request(&ctx.as_context(), host, request_id)? {
        return Ok(());
    }
    if H::lifecycle_state(&ctx.as_context(), host)?.is_closed() {
        return Err(ServiceError::failed_precondition(
            "cannot attach callbacks to a closed execution",
        ));
    }
    validate(Usage::of(H::callback_metadata(ctx, host)?))?;
    attach(ctx, host, request_id, registration_time, callbacks, ids)
}

/// Attaches callbacks that were already accepted, for example those of replicated events. Does nothing
/// if the request already attached them.
pub fn attach<H: Host>(
    ctx: &mut MutableContext<'_>,
    host: Handle<H>,
    request_id: &str,
    registration_time: Option<Timestamp>,
    callbacks: &[common::Callback],
    ids: CallbackRequestId,
) -> Result<(), ServiceError> {
    if callbacks.is_empty() || has_callbacks_for_request(&ctx.as_context(), host, request_id)? {
        return Ok(());
    }
    // An error must not leave some of them attached.
    let converted: Vec<_> = callbacks.iter().map(from_api).collect::<Result<_, _>>()?;
    for (index, callback) in converted.into_iter().enumerate() {
        let id = match ids {
            CallbackRequestId::Unique => uuid::Uuid::new_v4().to_string(),
            CallbackRequestId::Reused => request_id.to_owned(),
        };
        ctx.insert_component(
            host,
            H::COMPLETION_CALLBACKS,
            &completion_callback_id(request_id, index),
            standby(id, registration_time, callback),
        )?;
    }
    let metadata = H::callback_metadata(ctx, host)?;
    metadata.total_callbacks_count += callbacks.len() as i64;
    metadata.total_callbacks_size += callbacks.iter().map(size).sum::<i64>();
    Ok(())
}

/// Starts the delivery of all callbacks that wait. Call this when the holder is closed.
pub fn schedule_completion_callbacks<H: Holder>(
    ctx: &mut MutableContext<'_>,
    holder: Handle<H>,
) -> Result<(), ServiceError> {
    for key in ctx.keys(holder, H::COMPLETION_CALLBACKS)? {
        // Go marks the others as changed as well.
        let Some(callback) = ctx.item(holder, H::COMPLETION_CALLBACKS, &key)? else {
            continue;
        };
        if ctx.data(callback)?.status() == Status::Standby {
            schedule(ctx, callback)?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests;
