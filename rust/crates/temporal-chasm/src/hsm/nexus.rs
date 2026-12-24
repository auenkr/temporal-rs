//! Nexus operations of workflows (`hsm/nexusoperations`): the machines and how history events
//! change them. Commands, calls to endpoints and completions are not ported yet.

use chrono::{DateTime, Utc};
use prost::bytes::Bytes;
use temporal_common::backoff::RetryPolicy;
use temporal_common::error::ServiceError;
use temporal_common::go::Duration;
use temporal_common::timestamp::{from_proto_duration, from_proto_timestamp, to_proto_timestamp};
use temporal_proto::temporal::api::enums::v1::{
    EventType, NexusOperationCancellationState as CancellationState,
};
use temporal_proto::temporal::api::failure::v1::Failure;
use temporal_proto::temporal::api::history::v1::{
    HistoryEvent, NexusOperationStartedEventAttributes, history_event::Attributes,
};
use temporal_proto::temporal::server::api::enums::v1::NexusOperationState as State;
use temporal_proto::temporal::server::api::persistence::v1::{
    NexusOperationCancellationInfo as CancellationInfo, NexusOperationInfo as OperationInfo,
};

use super::{Error, Key, Machine, Machines, Path, Progress, Task, Tree, check, data, node};
use crate::transition::{add, next_attempt};

const NOT_STARTED: &[State] = &[State::Scheduled, State::BackingOff];
/// The transitions that close an operation are possible from these.
const OPEN: &[State] = &[State::Scheduled, State::BackingOff, State::Started];

/// Operations have the ID of the event that scheduled them.
pub fn operation_path(scheduled_event_id: i64) -> Path {
    vec![Key::new(
        OperationInfo::TYPE,
        scheduled_event_id.to_string(),
    )]
}

/// Every operation has at most one cancellation.
pub fn cancellation_path(operation: &[Key]) -> Path {
    [operation, &[Key::new(CancellationInfo::TYPE, "")]].concat()
}

/// `MachineCollection(root).Size()`.
pub fn operation_count(machines: &Machines) -> usize {
    machines
        .get(OperationInfo::TYPE)
        .map_or(0, |operations| operations.machines_by_id.len())
}

/// Whether an operation can still be started, which a completion does if it comes first.
pub fn can_start(operation: &OperationInfo) -> bool {
    NOT_STARTED.contains(&operation.state())
}

pub fn is_open(operation: &OperationInfo) -> bool {
    OPEN.contains(&operation.state())
}

impl Machine for OperationInfo {
    const TYPE: &'static str = "nexusoperations.Operation";

    fn regenerate_tasks(&self, _machines: &Machines, _path: &[Key]) -> Result<Vec<Task>, Error> {
        let mut tasks = operation_tasks(self);
        tasks.extend(creation_tasks(self));
        // Like Go this has a timer from 1970 for operations that have not started. It turns out to
        // be obsolete when it runs.
        tasks.extend(start_to_close_task(self));
        Ok(tasks)
    }

    fn progress(&self) -> Result<Progress, ServiceError> {
        Ok(match self.state() {
            State::Unspecified => {
                return Err(ServiceError::invalid_argument(
                    "uninitialized operation state",
                ));
            }
            State::BackingOff => Progress::trying(1, self.attempt, true),
            State::Scheduled => Progress::trying(1, self.attempt, false),
            State::Started => Progress::at(2),
            State::TimedOut | State::Failed | State::Canceled | State::Succeeded => Progress::FINAL,
        })
    }

    fn state_name(&self) -> String {
        format!("{:?}", self.state())
    }
}

impl Machine for CancellationInfo {
    const TYPE: &'static str = "nexusoperations.Cancelation";

    fn regenerate_tasks(&self, machines: &Machines, path: &[Key]) -> Result<Vec<Task>, Error> {
        let parent = path.split_last().map_or(path, |(_, parent)| parent);
        let operation: OperationInfo = data(machines, parent)?;
        Ok(match self.state() {
            CancellationState::Scheduled => vec![Task::Cancellation {
                endpoint: operation.endpoint,
                attempt: self.attempt,
            }],
            CancellationState::BackingOff => vec![Task::CancellationBackoff {
                deadline: from_proto_timestamp(self.next_attempt_schedule_time.as_ref()),
            }],
            _ => Vec::new(),
        })
    }

    fn progress(&self) -> Result<Progress, ServiceError> {
        Ok(match self.state() {
            // It waits for the operation to start.
            CancellationState::Unspecified => Progress::at(0),
            CancellationState::BackingOff => Progress::trying(1, self.attempt, true),
            CancellationState::Scheduled => Progress::trying(1, self.attempt, false),
            CancellationState::Succeeded | CancellationState::Failed => Progress::FINAL,
            _ => {
                return Err(ServiceError::invalid_argument("unknown cancelation state"));
            }
        })
    }

    fn state_name(&self) -> String {
        format!("{:?}", self.state())
    }
}

/// The tasks of the state itself (`transitionTasks`).
fn operation_tasks(operation: &OperationInfo) -> Vec<Task> {
    match operation.state() {
        State::BackingOff => vec![Task::Backoff {
            deadline: from_proto_timestamp(operation.next_attempt_schedule_time.as_ref()),
        }],
        State::Scheduled => vec![Task::Invocation {
            endpoint: operation.endpoint.clone(),
            attempt: operation.attempt,
        }],
        _ => Vec::new(),
    }
}

fn deadline(
    start: Option<&prost_types::Timestamp>,
    timeout: Option<&prost_types::Duration>,
) -> Option<DateTime<Utc>> {
    let timeout = from_proto_duration(timeout);
    (timeout != Duration::ZERO).then(|| add(from_proto_timestamp(start), timeout))
}

fn creation_tasks(operation: &OperationInfo) -> impl Iterator<Item = Task> {
    let start = operation.scheduled_time.as_ref();
    let to_close = deadline(start, operation.schedule_to_close_timeout.as_ref())
        .map(|deadline| Task::ScheduleToCloseTimeout { deadline });
    let to_start = deadline(start, operation.schedule_to_start_timeout.as_ref())
        .map(|deadline| Task::ScheduleToStartTimeout { deadline });
    to_close.into_iter().chain(to_start)
}

fn start_to_close_task(operation: &OperationInfo) -> Option<Task> {
    deadline(
        operation.started_time.as_ref(),
        operation.start_to_close_timeout.as_ref(),
    )
    .map(|deadline| Task::StartToCloseTimeout { deadline })
}

/// Applies `NexusOperationScheduled`: adds an operation. `token` is the one for loading the event
/// later (`GenerateEventLoadToken`).
pub fn schedule(tree: &mut Tree<'_>, event: &HistoryEvent, token: Bytes) -> Result<Path, Error> {
    let Some(Attributes::NexusOperationScheduledEventAttributes(attributes)) = &event.attributes
    else {
        return Err(unexpected(event));
    };
    let operation = OperationInfo {
        endpoint_id: attributes.endpoint_id.clone(),
        endpoint: attributes.endpoint.clone(),
        service: attributes.service.clone(),
        operation: attributes.operation.clone(),
        scheduled_time: event.event_time,
        schedule_to_close_timeout: attributes.schedule_to_close_timeout,
        schedule_to_start_timeout: attributes.schedule_to_start_timeout,
        start_to_close_timeout: attributes.start_to_close_timeout,
        request_id: attributes.request_id.clone(),
        scheduled_event_token: token,
        ..Default::default()
    };
    let path = tree.add_child(&[], event.event_id.to_string(), &operation)?;
    tree.transition(&path, |_, operation: &mut OperationInfo| {
        check(operation.state(), &[State::Unspecified])?;
        operation.set_state(State::Scheduled);
        let mut tasks = operation_tasks(operation);
        tasks.extend(creation_tasks(operation));
        Ok(tasks)
    })?;
    Ok(path)
}

/// Whether an event creates a workflow task (`IsWorkflowTaskTrigger`). `None` if it is not an event
/// of Nexus operations.
pub fn triggers_workflow_task(event_type: EventType) -> Option<bool> {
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

fn unexpected(event: &HistoryEvent) -> Error {
    ServiceError::internal(format!(
        "event {} has type {:?}, which does not change Nexus operations",
        event.event_id,
        event.event_type()
    ))
    .into()
}

/// `findOperationNode`. Events of a run that was reset can have the ID of another operation; then
/// the request ID differs. Older events have none.
fn find(machines: &Machines, scheduled_event_id: i64, request_id: &str) -> Result<Path, Error> {
    let path = operation_path(scheduled_event_id);
    node(machines, &path)?;
    if !request_id.is_empty() {
        let operation: OperationInfo = data(machines, &path)?;
        if operation.request_id != request_id {
            return Err(Error::NotCherryPickable(format!(
                ": event has different request ID ({request_id:?}) than the machine ({:?})",
                operation.request_id
            )));
        }
    }
    Ok(path)
}

/// Applies an event of an existing operation. Use [`schedule`] for `NexusOperationScheduled`.
pub fn apply(tree: &mut Tree<'_>, event: &HistoryEvent) -> Result<(), Error> {
    let time = from_proto_timestamp(event.event_time.as_ref());
    match &event.attributes {
        Some(Attributes::NexusOperationStartedEventAttributes(attributes)) => {
            let path = find(
                tree.machines(),
                attributes.scheduled_event_id,
                &attributes.request_id,
            )?;
            start(tree, &path, time, attributes)
        }
        Some(Attributes::NexusOperationCompletedEventAttributes(attributes)) => close(
            tree,
            State::Succeeded,
            attributes.scheduled_event_id,
            &attributes.request_id,
        ),
        Some(Attributes::NexusOperationFailedEventAttributes(attributes)) => close(
            tree,
            State::Failed,
            attributes.scheduled_event_id,
            &attributes.request_id,
        ),
        Some(Attributes::NexusOperationCanceledEventAttributes(attributes)) => close(
            tree,
            State::Canceled,
            attributes.scheduled_event_id,
            &attributes.request_id,
        ),
        Some(Attributes::NexusOperationTimedOutEventAttributes(attributes)) => close(
            tree,
            State::TimedOut,
            attributes.scheduled_event_id,
            &attributes.request_id,
        ),
        Some(Attributes::NexusOperationCancelRequestedEventAttributes(attributes)) => {
            let path = find(tree.machines(), attributes.scheduled_event_id, "")?;
            request_cancellation(tree, &path, time, event.event_id)
        }
        Some(Attributes::NexusOperationCancelRequestCompletedEventAttributes(attributes)) => {
            let path = find(tree.machines(), attributes.scheduled_event_id, "")?;
            finish_cancellation(tree, &path, time, CancellationState::Succeeded, None)
        }
        Some(Attributes::NexusOperationCancelRequestFailedEventAttributes(attributes)) => {
            let path = find(tree.machines(), attributes.scheduled_event_id, "")?;
            let failure = attributes.failure.clone();
            finish_cancellation(tree, &path, time, CancellationState::Failed, failure)
        }
        _ => Err(unexpected(event)),
    }
}

/// Applies an event from another branch of the history (`CherryPick`). The caller skips the event
/// after [`Error::NotCherryPickable`], [`Error::NotFound`] and [`Error::InvalidTransition`].
/// `exclude_nexus` tells whether the reset excludes these events.
pub fn cherry_pick(
    tree: &mut Tree<'_>,
    event: &HistoryEvent,
    exclude_nexus: bool,
) -> Result<(), Error> {
    // The workflow issues its commands again.
    let command = triggers_workflow_task(event.event_type()) == Some(false);
    if command || exclude_nexus {
        return Err(Error::NotCherryPickable(String::new()));
    }
    apply(tree, event)
}

fn start(
    tree: &mut Tree<'_>,
    path: &[Key],
    time: DateTime<Utc>,
    attributes: &NexusOperationStartedEventAttributes,
) -> Result<(), Error> {
    tree.transition(path, |tree, operation: &mut OperationInfo| {
        check(operation.state(), NOT_STARTED)?;
        operation.set_state(State::Started);
        operation.attempt += 1;
        let time_proto = Some(to_proto_timestamp(time));
        operation.last_attempt_complete_time = time_proto;
        operation.last_attempt_failure = None;
        operation.started_time = time_proto;
        #[allow(deprecated)] // Older histories have only the ID.
        let tokens = [&attributes.operation_token, &attributes.operation_id];
        if let Some(token) = tokens.into_iter().find(|token| !token.is_empty()) {
            operation.operation_token.clone_from(token);
        }
        // A cancellation that was requested earlier had to wait for the token.
        let cancellation = cancellation_path(path);
        match node(tree.machines(), &cancellation) {
            Ok(_) => schedule_cancellation(tree, &cancellation, time)?,
            Err(Error::NotFound(_)) => {}
            Err(error) => return Err(error),
        }
        Ok(start_to_close_task(operation).into_iter().collect())
    })
}

/// The machine is deleted at once. The transition only checks whether it was open.
fn close(
    tree: &mut Tree<'_>,
    state: State,
    scheduled_event_id: i64,
    request_id: &str,
) -> Result<(), Error> {
    let path = find(tree.machines(), scheduled_event_id, request_id)?;
    tree.transition(&path, |_, operation: &mut OperationInfo| {
        check(operation.state(), OPEN)?;
        operation.set_state(state);
        Ok(Vec::new())
    })?;
    tree.delete(&path)
}

/// `Cancel`: adds a cancellation, which waits if the operation has not started.
fn request_cancellation(
    tree: &mut Tree<'_>,
    path: &[Key],
    time: DateTime<Utc>,
    requested_event_id: i64,
) -> Result<(), Error> {
    tree.transition(path, |tree, operation: &mut OperationInfo| {
        let cancellation = CancellationInfo {
            requested_event_id,
            ..Default::default()
        };
        let cancellation = tree.add_child(path, "", &cancellation)?;
        if operation.state() == State::Started {
            schedule_cancellation(tree, &cancellation, time)?;
        }
        Ok(Vec::new())
    })
}

fn schedule_cancellation(
    tree: &mut Tree<'_>,
    path: &[Key],
    time: DateTime<Utc>,
) -> Result<(), Error> {
    tree.transition(path, |tree, cancellation: &mut CancellationInfo| {
        check(cancellation.state(), &[CancellationState::Unspecified])?;
        cancellation.set_state(CancellationState::Scheduled);
        cancellation.requested_time = Some(to_proto_timestamp(time));
        cancellation.regenerate_tasks(tree.machines(), path)
    })
}

fn finish_cancellation(
    tree: &mut Tree<'_>,
    operation: &[Key],
    time: DateTime<Utc>,
    state: CancellationState,
    failure: Option<Failure>,
) -> Result<(), Error> {
    // The operation has a transition too.
    tree.transition(operation, |tree, _: &mut OperationInfo| {
        close_cancellation(tree, &cancellation_path(operation), time, state, failure)?;
        Ok(Vec::new())
    })
}

fn close_cancellation(
    tree: &mut Tree<'_>,
    path: &[Key],
    time: DateTime<Utc>,
    state: CancellationState,
    failure: Option<Failure>,
) -> Result<(), Error> {
    tree.transition(path, |_, cancellation: &mut CancellationInfo| {
        let sources: &[_] = if state == CancellationState::Failed {
            // The endpoint may be unknown before the operation starts.
            &[CancellationState::Unspecified, CancellationState::Scheduled]
        } else {
            &[CancellationState::Scheduled]
        };
        check(cancellation.state(), sources)?;
        cancellation.set_state(state);
        cancellation.attempt += 1;
        cancellation.last_attempt_complete_time = Some(to_proto_timestamp(time));
        cancellation.last_attempt_failure = failure;
        Ok(Vec::new())
    })
}

/// `TransitionCancelationSucceeded`: the handler accepted the request. `path` is that of the
/// cancellation.
pub fn cancellation_succeeded(
    tree: &mut Tree<'_>,
    path: &[Key],
    time: DateTime<Utc>,
) -> Result<(), Error> {
    close_cancellation(tree, path, time, CancellationState::Succeeded, None)
}

/// `TransitionCancelationFailed`: the handler refused the request for good. `path` is that of the
/// cancellation.
pub fn cancellation_failed(
    tree: &mut Tree<'_>,
    path: &[Key],
    time: DateTime<Utc>,
    failure: Failure,
) -> Result<(), Error> {
    close_cancellation(tree, path, time, CancellationState::Failed, Some(failure))
}

/// `TransitionAttemptFailed`: the operation could not be started and is tried again.
pub fn attempt_failed(
    tree: &mut Tree<'_>,
    path: &[Key],
    time: DateTime<Utc>,
    failure: Failure,
    retry_policy: &dyn RetryPolicy<()>,
) -> Result<(), Error> {
    tree.transition(path, |_, operation: &mut OperationInfo| {
        check(operation.state(), &[State::Scheduled])?;
        operation.set_state(State::BackingOff);
        operation.attempt += 1;
        let next = next_attempt(time, operation.attempt, retry_policy, &())?;
        operation.last_attempt_complete_time = Some(to_proto_timestamp(time));
        operation.last_attempt_failure = Some(failure);
        operation.next_attempt_schedule_time = Some(to_proto_timestamp(next));
        Ok(operation_tasks(operation))
    })
}

/// `TransitionRescheduled`: the operation waited long enough after a failed attempt.
pub fn reschedule(tree: &mut Tree<'_>, path: &[Key]) -> Result<(), Error> {
    tree.transition(path, |_, operation: &mut OperationInfo| {
        check(operation.state(), &[State::BackingOff])?;
        operation.set_state(State::Scheduled);
        operation.next_attempt_schedule_time = None;
        Ok(operation_tasks(operation))
    })
}

/// `TransitionCancelationAttemptFailed`. `path` is that of the cancellation.
pub fn cancellation_attempt_failed(
    tree: &mut Tree<'_>,
    path: &[Key],
    time: DateTime<Utc>,
    failure: Failure,
    retry_policy: &dyn RetryPolicy<()>,
) -> Result<(), Error> {
    tree.transition(path, |tree, cancellation: &mut CancellationInfo| {
        check(cancellation.state(), &[CancellationState::Scheduled])?;
        cancellation.set_state(CancellationState::BackingOff);
        cancellation.attempt += 1;
        let next = next_attempt(time, cancellation.attempt, retry_policy, &())?;
        cancellation.last_attempt_complete_time = Some(to_proto_timestamp(time));
        cancellation.last_attempt_failure = Some(failure);
        cancellation.next_attempt_schedule_time = Some(to_proto_timestamp(next));
        cancellation.regenerate_tasks(tree.machines(), path)
    })
}

/// `TransitionCancelationRescheduled`. `path` is that of the cancellation.
pub fn reschedule_cancellation(tree: &mut Tree<'_>, path: &[Key]) -> Result<(), Error> {
    tree.transition(path, |tree, cancellation: &mut CancellationInfo| {
        check(cancellation.state(), &[CancellationState::BackingOff])?;
        cancellation.set_state(CancellationState::Scheduled);
        cancellation.next_attempt_schedule_time = None;
        cancellation.regenerate_tasks(tree.machines(), path)
    })
}
