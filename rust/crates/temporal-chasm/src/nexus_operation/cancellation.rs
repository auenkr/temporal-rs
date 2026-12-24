//! The request to cancel an operation (`cancellation.go`, `cancellation_statemachine.go`).

use temporal_common::backoff::RetryPolicy;
use temporal_common::error::ServiceError;
use temporal_common::timestamp::to_proto_timestamp;
use temporal_proto::temporal::api::enums::v1::NexusOperationCancellationState as ApiState;
use temporal_proto::temporal::api::failure::v1::Failure;
use temporal_proto::temporal::server::chasm::lib::nexusoperation::proto::v1::{
    CancellationBackoffTask, CancellationState, CancellationStatus as Status, CancellationTask,
};

use super::{Operation, OperationStore, task_destination};
use crate::component::{Component, Handle, LifecycleState};
use crate::context::{Context, MutableContext};
use crate::task::{
    PureTaskHandler, SideEffectTaskHandler, TaskAttributes, TaskHandler, TaskInvocation,
};
use crate::transition;

pub struct Cancellation;

impl Component for Cancellation {
    type Data = CancellationState;

    fn lifecycle_state(
        ctx: &Context<'_>,
        this: Handle<Self>,
    ) -> Result<LifecycleState, ServiceError> {
        Ok(match ctx.data(this)?.status() {
            Status::Succeeded => LifecycleState::Completed,
            Status::Failed | Status::TimedOut => LifecycleState::Failed,
            _ => LifecycleState::Running,
        })
    }
}

fn invoke(
    ctx: &mut MutableContext<'_>,
    this: Handle<Cancellation>,
    endpoint: &str,
) -> Result<(), ServiceError> {
    let state = ctx.data_mut(this)?;
    state.attempt += 1;
    state.set_status(Status::Scheduled);
    let attempt = state.attempt;
    ctx.add_task::<Invocation>(
        this,
        TaskAttributes::to(task_destination(endpoint)),
        CancellationTask { attempt },
    )
}

/// `TransitionCancellationScheduled`: the operation has a token, so the request can be sent.
pub fn schedule(
    ctx: &mut MutableContext<'_>,
    this: Handle<Cancellation>,
    endpoint: &str,
) -> Result<(), ServiceError> {
    transition::check(ctx.data_mut(this)?.status(), &[Status::Unspecified])?;
    invoke(ctx, this, endpoint)
}

fn operation(
    ctx: &mut MutableContext<'_>,
    this: Handle<Cancellation>,
) -> Result<Handle<Operation>, ServiceError> {
    ctx.parent(this)?
        .ok_or_else(|| ServiceError::internal("expect parent component value but got nil"))
}

/// `transitionCancellationRescheduled`.
fn reschedule(
    ctx: &mut MutableContext<'_>,
    this: Handle<Cancellation>,
) -> Result<(), ServiceError> {
    let state = ctx.data_mut(this)?;
    transition::check(state.status(), &[Status::BackingOff])?;
    state.next_attempt_schedule_time = None;
    let operation = operation(ctx, this)?;
    let endpoint = ctx.data(operation)?.endpoint.clone();
    invoke(ctx, this, &endpoint)
}

/// `transitionCancellationAttemptFailed`.
fn attempt_failed(
    ctx: &mut MutableContext<'_>,
    this: Handle<Cancellation>,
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
        CancellationBackoffTask { attempt },
    )
}

/// `TransitionCancellationFailed`.
pub fn fail(
    ctx: &mut MutableContext<'_>,
    this: Handle<Cancellation>,
    failure: Option<Failure>,
) -> Result<(), ServiceError> {
    let now = ctx.now();
    let state = ctx.data_mut(this)?;
    transition::check(state.status(), &[Status::Unspecified, Status::Scheduled])?;
    state.last_attempt_complete_time = Some(to_proto_timestamp(now));
    state.last_attempt_failure = failure;
    state.set_status(Status::Failed);
    Ok(())
}

/// `TransitionCancellationSucceeded`.
pub fn succeed(
    ctx: &mut MutableContext<'_>,
    this: Handle<Cancellation>,
) -> Result<(), ServiceError> {
    let now = ctx.now();
    let state = ctx.data_mut(this)?;
    transition::check(state.status(), &[Status::Scheduled])?;
    state.last_attempt_complete_time = Some(to_proto_timestamp(now));
    state.last_attempt_failure = None;
    state.set_status(Status::Succeeded);
    Ok(())
}

/// The result of an attempt to send the request.
#[derive(Clone, Debug, PartialEq)]
pub enum Outcome {
    Succeeded,
    /// Is tried again.
    AttemptFailed(Failure),
    Failed(Failure),
}

/// `saveResult`. The store of the operation decides what happens, if there is one.
pub fn save_result(
    ctx: &mut MutableContext<'_>,
    this: Handle<Cancellation>,
    outcome: Outcome,
    retry_policy: &dyn RetryPolicy<()>,
) -> Result<(), ServiceError> {
    let failure = match outcome {
        Outcome::Succeeded => None,
        Outcome::Failed(failure) => Some(failure),
        Outcome::AttemptFailed(failure) => {
            return attempt_failed(ctx, this, failure, retry_policy);
        }
    };
    let operation = operation(ctx, this)?;
    let store = ctx.parent_as::<dyn OperationStore, _>(operation)?;
    match (store, failure) {
        (Some((id, store)), None) => store.on_cancellation_completed(ctx, id, operation),
        (Some((id, store)), Some(failure)) => {
            store.on_cancellation_failed(ctx, id, operation, failure)
        }
        (None, None) => succeed(ctx, this),
        (None, failure) => fail(ctx, this, failure),
    }
}

/// `CancellationAPIState`.
pub fn api_state(status: Status) -> ApiState {
    match status {
        Status::Unspecified => ApiState::Unspecified,
        Status::Scheduled => ApiState::Scheduled,
        Status::BackingOff => ApiState::BackingOff,
        Status::Succeeded => ApiState::Succeeded,
        Status::Failed => ApiState::Failed,
        Status::TimedOut => ApiState::TimedOut,
        Status::Blocked => ApiState::Blocked,
    }
}

/// Sends the request to the endpoint.
pub struct Invocation;

impl TaskHandler for Invocation {
    type Component = Cancellation;
    type Task = CancellationTask;
}

impl SideEffectTaskHandler for Invocation {
    fn validate(
        &self,
        ctx: &Context<'_>,
        component: Handle<Cancellation>,
        _invocation: &TaskInvocation,
        task: &CancellationTask,
    ) -> Result<bool, ServiceError> {
        let state = ctx.data(component)?;
        Ok(state.status() == Status::Scheduled && state.attempt == task.attempt)
    }
}

pub struct Backoff;

impl TaskHandler for Backoff {
    type Component = Cancellation;
    type Task = CancellationBackoffTask;
}

impl PureTaskHandler for Backoff {
    fn validate(
        &self,
        ctx: &Context<'_>,
        component: Handle<Cancellation>,
        _invocation: &TaskInvocation,
        task: &CancellationBackoffTask,
    ) -> Result<bool, ServiceError> {
        let state = ctx.data(component)?;
        Ok(state.status() == Status::BackingOff && state.attempt == task.attempt)
    }

    fn execute(
        &self,
        ctx: &mut MutableContext<'_>,
        component: Handle<Cancellation>,
        _attributes: &TaskAttributes,
        _task: &CancellationBackoffTask,
    ) -> Result<(), ServiceError> {
        reschedule(ctx, component)
    }
}
