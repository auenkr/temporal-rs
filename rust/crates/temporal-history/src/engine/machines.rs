//! Tasks of the state machines of a run: access to the machines (`statemachine_environment.go`),
//! their timers, and Nexus operations (`nexusoperations/executors.go`, `completion.go`).
//!
//! The run is not locked during calls to endpoints. The reference in the task is checked again
//! before the outcome is saved.

use std::collections::BTreeMap;

use prost::Message;
use temporal_chasm::hsm::{self, Key as MachineKey, Path, nexus};
use temporal_chasm::transition_history::{StalenessError, check_staleness, compare};
use temporal_common::backoff::Exponential;
use temporal_common::timestamp::from_proto_duration;
use temporal_dynamicconfig::keys::hsm_nexus_operation as keys;
use temporal_proto::temporal::api::common::v1::{
    Link, Payload, Principal,
    link::{
        WorkflowEvent,
        workflow_event::{EventReference, Reference},
    },
};
use temporal_proto::temporal::api::enums::v1::TimeoutType;
use temporal_proto::temporal::api::failure::v1::{
    Failure, NexusOperationFailureInfo, TimeoutFailureInfo, failure::FailureInfo,
};
use temporal_proto::temporal::api::history::v1::{
    HistoryEvent, NexusOperationCancelRequestCompletedEventAttributes,
    NexusOperationCancelRequestFailedEventAttributes, NexusOperationCanceledEventAttributes,
    NexusOperationCompletedEventAttributes, NexusOperationFailedEventAttributes,
    NexusOperationScheduledEventAttributes, NexusOperationStartedEventAttributes,
    NexusOperationTimedOutEventAttributes,
};
use temporal_proto::temporal::server::api::enums::v1::WorkflowExecutionState as State;
use temporal_proto::temporal::server::api::persistence::v1::{
    NexusOperationCancellationInfo as CancellationInfo, NexusOperationInfo as OperationInfo,
    StateMachineRef, StateMachineTaskInfo, VersionedTransition,
};
use temporal_proto::temporal::server::api::token::v1::{HistoryEventRef, NexusOperationCompletion};

use super::*;
use crate::history_builder::EventAttributes;
use crate::tasks::{Task, TaskKind};
use crate::time::{Duration, Time, from_proto_timestamp, sub};
use crate::workflow::event_loader::is_not_found;

/// A machine that a task or a request refers to.
struct Target {
    key: WorkflowKey,
    reference: StateMachineRef,
    path: Path,
    /// The task and its ID. Requests have none.
    task: Option<(hsm::Task, i64)>,
}

impl Target {
    fn of_task(task: &Task) -> Result<Self> {
        let TaskKind::StateMachineOutbound { info, destination } = &task.kind else {
            return Err(Error::NotPorted("not a task of a state machine"));
        };
        let machine_task = hsm::Task::deserialize(
            &info.r#type,
            &info.data,
            crate::time::ZERO,
            destination.clone(),
        )?;
        let reference = info.r#ref.clone().unwrap_or_default();
        Ok(Self {
            key: task.workflow_key.clone(),
            path: hsm::ref_path(&reference),
            reference,
            task: Some((machine_task, task.task_id)),
        })
    }
}

fn count(transition: Option<&VersionedTransition>) -> i64 {
    transition.map_or(0, |transition| transition.transition_count)
}

fn stale_reference(message: impl Into<String>) -> Error {
    StalenessError::StaleReference(message.into()).into()
}

fn check_not_zombie(state: &MutableState) -> Result<()> {
    if state.execution_state().state() == State::Zombie {
        return Err(stale_reference("zombie workflow cannot be updated"));
    }
    Ok(())
}

/// `validateStateMachineRef`. The state may be older than the reference if `maybe_stale`; then the
/// error is [`StalenessError::StaleState`].
fn check_reference(state: &MutableState, target: &Target, maybe_stale: bool) -> Result<()> {
    let info = state.execution_info();
    if let Some((_, task_id)) = target.task {
        let generation = info.task_generation_shard_clock_timestamp;
        if generation != 0 && task_id != 0 && task_id < generation {
            return Err(stale_reference(
                "task was generated before mutable state rebuild",
            ));
        }
    }
    let reference = &target.reference;
    let initial = reference.machine_initial_versioned_transition.as_ref();
    let updated = reference.machine_last_update_versioned_transition.as_ref();
    let seen = reference
        .mutable_state_versioned_transition
        .as_ref()
        .filter(|_| {
            count(initial) != 0
                && updated.is_none_or(|updated| updated.transition_count != 0)
                && !info.transition_history.is_empty()
        });
    let Some(seen) = seen else {
        return check_reference_by_version(state, target, maybe_stale);
    };
    check_staleness(&info.transition_history, seen)?;
    let node = match hsm::node(state.machines(), &target.path) {
        Err(error @ hsm::Error::NotFound(_)) => return Err(stale_reference(error.to_string())),
        node => node?,
    };
    let node_initial = node.initial_versioned_transition.as_ref();
    if count(node_initial) == 0 {
        // The state was rebuilt without transition history.
        return check_reference_by_version(state, target, maybe_stale);
    }
    if compare(initial, node_initial).is_ne() {
        return Err(stale_reference("initial versioned transition mismatch"));
    }
    if count(updated) != 0 && count(node.last_update_versioned_transition.as_ref()) == 0 {
        return check_reference_by_version(state, target, maybe_stale);
    }
    check_task(state, target)
}

/// `validateStateMachineRefWithoutTransitionHistory`.
fn check_reference_by_version(
    state: &MutableState,
    target: &Target,
    maybe_stale: bool,
) -> Result<()> {
    // The cluster that made a task has at least the state of that time.
    let is_task = target.task.as_ref().is_some_and(|(_, id)| *id != 0);
    let stale = |message: String| -> Error {
        if maybe_stale && !is_task {
            StalenessError::StaleState(message).into()
        } else {
            stale_reference(message)
        }
    };
    let node = match hsm::node(state.machines(), &target.path) {
        Err(error @ hsm::Error::NotFound(_)) => return Err(stale(error.to_string())),
        node => node?,
    };
    let version = |transition: Option<&VersionedTransition>| {
        transition.map_or(0, |transition| transition.namespace_failover_version)
    };
    let expected = version(
        target
            .reference
            .machine_initial_versioned_transition
            .as_ref(),
    );
    // A completion that was addressed to a CHASM component has no version.
    if expected != 0 && expected != version(node.initial_versioned_transition.as_ref()) {
        return Err(stale(
            "state machine ref initial failover version mismatch".to_owned(),
        ));
    }
    check_task(state, target)
}

fn check_task(state: &MutableState, target: &Target) -> Result<()> {
    if let Some((task, _)) = &target.task {
        task.validate(state.machines(), &target.path, state.is_running())?;
    }
    Ok(())
}

/// What to send to the endpoint of an operation.
pub struct NexusRequest {
    pub endpoint: String,
    /// Empty if the endpoint did not exist when the operation was scheduled.
    pub endpoint_id: String,
    pub service: String,
    pub operation: String,
    pub request_id: String,
    pub header: BTreeMap<String, String>,
    pub principal: Option<Principal>,
    pub attempt: i32,
    /// How much was left of each timeout when the request was loaded.
    pub schedule_to_close: Option<Duration>,
    pub schedule_to_start: Option<Duration>,
    pub start_to_close: Option<Duration>,
    pub kind: NexusRequestKind,
}

impl NexusRequest {
    #[allow(deprecated)]
    pub fn into_delivery(self) -> Result<super::nexus_cancel::Delivery> {
        use temporal_nexus::{CALLBACK_TOKEN_HEADER, callback_token, client::SYSTEM_CALLBACK_URL};
        use temporal_proto::temporal::api::nexus::v1::{
            CancelOperationRequest, Link, StartOperationRequest, request::Variant,
        };
        let variant = match self.kind {
            NexusRequestKind::Start {
                input,
                completion,
                link,
            } => {
                let link = temporal_nexus::link::NexusLink::from_workflow_event(&link)
                    .ok_or_else(|| Error::internal("invalid Nexus event link"))?;
                Variant::StartOperation(StartOperationRequest {
                    service: self.service,
                    operation: self.operation,
                    request_id: self.request_id,
                    payload: input,
                    callback: SYSTEM_CALLBACK_URL.into(),
                    callback_header: [(
                        CALLBACK_TOKEN_HEADER.into(),
                        callback_token::encode(&completion),
                    )]
                    .into(),
                    links: vec![Link {
                        url: link.url.to_string(),
                        r#type: link.r#type,
                    }],
                })
            }
            NexusRequestKind::Cancel { operation_token } => {
                Variant::CancelOperation(CancelOperationRequest {
                    service: self.service,
                    operation: self.operation,
                    operation_id: operation_token.clone(),
                    operation_token,
                })
            }
        };
        Ok(super::nexus_cancel::Delivery {
            endpoint_id: self.endpoint_id,
            variant,
            header: self.header,
            start_to_close: self.start_to_close,
            schedule_to_start: self.schedule_to_start,
            schedule_to_close: self.schedule_to_close,
        })
    }
}

pub enum NexusRequestKind {
    Start {
        input: Option<Payload>,
        /// Goes into the token of the callback.
        completion: Box<NexusOperationCompletion>,
        /// The event that scheduled the operation.
        link: WorkflowEvent,
    },
    Cancel {
        operation_token: String,
    },
}

pub enum NexusStartOutcome {
    Started {
        operation_token: String,
        links: Vec<Link>,
    },
    Succeeded {
        result: Option<Payload>,
        links: Vec<Link>,
    },
    /// The operation itself failed or was canceled.
    Unsuccessful(Unsuccessful),
    /// The endpoint refused the request for good.
    Rejected(Failure),
    /// Not enough time was left for a request.
    TimedOut(TimeoutType),
    Retry(Failure),
}

pub struct Unsuccessful {
    pub is_canceled: bool,
    pub cause: Failure,
}

pub enum NexusCancelOutcome {
    Accepted,
    Rejected(Failure),
    Retry(Failure),
}

/// An operation that ended after it was started.
pub struct NexusCompletion {
    pub token: NexusOperationCompletion,
    pub operation_token: String,
    pub start_time: Option<prost_types::Timestamp>,
    pub links: Vec<Link>,
    pub result: std::result::Result<Option<Payload>, Unsuccessful>,
}

fn parse_event_token(token: &[u8]) -> Result<HistoryEventRef> {
    HistoryEventRef::decode(token).map_err(|error| Error::internal(error.to_string()))
}

fn scheduled_event_id(operation: &OperationInfo) -> Result<i64> {
    Ok(parse_event_token(&operation.scheduled_event_token)?.event_id)
}

/// `createNexusOperationFailure`.
fn operation_failure(operation: &OperationInfo, event_id: i64, cause: Failure) -> Failure {
    #[allow(deprecated)] // Older servers read the ID.
    let info = NexusOperationFailureInfo {
        endpoint: operation.endpoint.clone(),
        service: operation.service.clone(),
        operation: operation.operation.clone(),
        operation_token: operation.operation_token.clone(),
        operation_id: operation.operation_token.clone(),
        scheduled_event_id: event_id,
    };
    Failure {
        message: "nexus operation completed unsuccessfully".to_owned(),
        failure_info: Some(FailureInfo::NexusOperationExecutionFailureInfo(info)),
        cause: Some(Box::new(cause)),
        ..Default::default()
    }
}

fn add_event(
    state: &mut MutableState,
    attributes: impl EventAttributes,
    prepare: impl FnOnce(&mut HistoryEvent),
) -> Result<()> {
    let (event, batch_id) = state.add_nexus_event(attributes, prepare);
    Ok(state.apply_nexus_event(batch_id, &event)?)
}

fn add_started(
    state: &mut MutableState,
    operation: &OperationInfo,
    operation_token: String,
    start_time: Option<prost_types::Timestamp>,
    links: Vec<Link>,
) -> Result<()> {
    #[allow(deprecated)] // Older servers read the ID.
    let attributes = NexusOperationStartedEventAttributes {
        scheduled_event_id: scheduled_event_id(operation)?,
        operation_id: operation_token.clone(),
        operation_token,
        request_id: operation.request_id.clone(),
    };
    add_event(state, attributes, |event| {
        event.links = links;
        if start_time.is_some() {
            event.event_time = start_time;
        }
    })
}

fn add_completed(
    state: &mut MutableState,
    operation: &OperationInfo,
    result: Option<Payload>,
    links: Vec<Link>,
) -> Result<()> {
    let attributes = NexusOperationCompletedEventAttributes {
        scheduled_event_id: scheduled_event_id(operation)?,
        result,
        request_id: operation.request_id.clone(),
    };
    add_event(state, attributes, |event| event.links = links)
}

fn add_failed(state: &mut MutableState, operation: &OperationInfo, cause: Failure) -> Result<()> {
    let scheduled_event_id = scheduled_event_id(operation)?;
    let attributes = NexusOperationFailedEventAttributes {
        scheduled_event_id,
        failure: Some(operation_failure(operation, scheduled_event_id, cause)),
        request_id: operation.request_id.clone(),
    };
    add_event(state, attributes, |_| {})
}

fn add_unsuccessful(
    state: &mut MutableState,
    operation: &OperationInfo,
    outcome: Unsuccessful,
) -> Result<()> {
    if !outcome.is_canceled {
        return add_failed(state, operation, outcome.cause);
    }
    let scheduled_event_id = scheduled_event_id(operation)?;
    let mut cause = outcome.cause;
    // Other handlers than those of Temporal send a plain failure.
    if !matches!(
        cause.failure_info,
        Some(FailureInfo::CanceledFailureInfo(_))
    ) {
        cause.failure_info = Some(FailureInfo::CanceledFailureInfo(Default::default()));
    }
    let attributes = NexusOperationCanceledEventAttributes {
        scheduled_event_id,
        failure: Some(operation_failure(operation, scheduled_event_id, cause)),
        request_id: operation.request_id.clone(),
    };
    add_event(state, attributes, |_| {})
}

fn add_timed_out(state: &mut MutableState, path: &[MachineKey], kind: TimeoutType) -> Result<()> {
    let operation: OperationInfo = hsm::data(state.machines(), path)?;
    let scheduled_event_id = scheduled_event_id(&operation)?;
    let cause = Failure {
        message: "operation timed out".to_owned(),
        failure_info: Some(FailureInfo::TimeoutFailureInfo(TimeoutFailureInfo {
            timeout_type: kind as i32,
            ..Default::default()
        })),
        ..Default::default()
    };
    let attributes = NexusOperationTimedOutEventAttributes {
        scheduled_event_id,
        failure: Some(operation_failure(&operation, scheduled_event_id, cause)),
        request_id: operation.request_id.clone(),
    };
    add_event(state, attributes, |_| {})
}

/// `executeSingleStateMachineTimer`.
fn fire_timer(
    state: &mut MutableState,
    key: &WorkflowKey,
    deadline: Time,
    info: &StateMachineTaskInfo,
) -> Result<()> {
    let task = hsm::Task::deserialize(&info.r#type, &info.data, deadline, String::new())?;
    let reference = info.r#ref.clone().unwrap_or_default();
    let target = Target {
        key: key.clone(),
        path: hsm::ref_path(&reference),
        reference,
        // Go does not compare the generation of these tasks, which the state keeps itself.
        task: Some((task, 0)),
    };
    check_reference(state, &target, false)?;
    let path = &target.path;
    match target.task.as_ref().map(|(task, _)| task) {
        Some(hsm::Task::Backoff { .. }) => {
            state.change_machines(|tree| nexus::reschedule(tree, path))?;
        }
        Some(hsm::Task::CancellationBackoff { .. }) => {
            state.change_machines(|tree| nexus::reschedule_cancellation(tree, path))?;
        }
        Some(hsm::Task::CallbackBackoff { .. }) => {
            state.change_machines(|tree| hsm::callback::reschedule(tree, path))?;
        }
        Some(hsm::Task::ScheduleToCloseTimeout { .. }) => {
            add_timed_out(state, path, TimeoutType::ScheduleToClose)?;
        }
        Some(hsm::Task::ScheduleToStartTimeout { .. }) => {
            add_timed_out(state, path, TimeoutType::ScheduleToStart)?;
        }
        Some(hsm::Task::StartToCloseTimeout { .. }) => {
            add_timed_out(state, path, TimeoutType::StartToClose)?;
        }
        _ => return Err(Error::internal("state machine task is not a timer")),
    }
    Ok(())
}

fn is_gone(error: &Error) -> bool {
    matches!(error, Error::Stale(StalenessError::StaleReference(_))) || is_not_found(error)
}

/// Applies the outcome of a request to start an operation.
fn save_start(
    state: &mut MutableState,
    path: &[MachineKey],
    outcome: NexusStartOutcome,
    retry_policy: &Exponential,
) -> Result<()> {
    let operation: OperationInfo = hsm::data(state.machines(), path)?;
    match outcome {
        NexusStartOutcome::Started {
            operation_token,
            links,
        } => add_started(state, &operation, operation_token, None, links),
        NexusStartOutcome::Succeeded { result, links } => {
            add_completed(state, &operation, result, links)
        }
        NexusStartOutcome::Unsuccessful(outcome) => add_unsuccessful(state, &operation, outcome),
        NexusStartOutcome::Rejected(cause) => add_failed(state, &operation, cause),
        NexusStartOutcome::TimedOut(kind) => add_timed_out(state, path, kind),
        NexusStartOutcome::Retry(failure) => {
            let now = state.now();
            state.change_machines(|tree| {
                nexus::attempt_failed(tree, path, now, failure, retry_policy)
            })?;
            Ok(())
        }
    }
}

impl WorkflowApi {
    fn nexus_retry_policy(&self) -> Exponential {
        let initial = keys::RETRY_POLICY_INITIAL_INTERVAL.get(&self.dynamic).get();
        Exponential::new(initial)
            .maximum(keys::RETRY_POLICY_MAXIMUM_INTERVAL.get(&self.dynamic).get())
            .expiration(Duration::ZERO)
    }

    pub(super) async fn load_target(
        &self,
        shard: &Arc<dyn ShardContext>,
        key: &WorkflowKey,
    ) -> Result<Lease> {
        let archetype = workflow_archetype_id();
        let mut lease = self
            .cache
            .acquire_run(shard.as_ref(), key.clone(), archetype, Priority::Low)
            .await?
            .load_ready(shard.clone(), (self.settings)(&key.namespace_id))
            .await?;
        let state = lease.state().expect("loaded");
        if key.run_id.is_empty() && !state.is_running() {
            // A newer run can have started before this one was locked.
            let run_id = state.workflow_key().run_id;
            let current = self
                .cache
                .current_run_id(shard.as_ref(), key.clone(), archetype, Priority::Low)
                .await?;
            if run_id != current {
                lease.release()?;
                return Err(Error::unavailable(
                    "unable to locate current workflow execution",
                ));
            }
        }
        Ok(lease)
    }

    /// Locks a run whose machine is still the one that `target` means.
    async fn target_lease(&self, shard: &Arc<dyn ShardContext>, target: &Target) -> Result<Lease> {
        let check = |lease: &mut Lease, maybe_stale| {
            let state = lease.state().expect("loaded");
            super::child::require_active(state, shard.as_ref())?;
            check_not_zombie(state)?;
            check_reference(state, target, maybe_stale)
        };
        let mut lease = self.load_target(shard, &target.key).await?;
        let mut checked = check(&mut lease, true);
        if matches!(checked, Err(Error::Stale(StalenessError::StaleState(_)))) {
            lease.clear();
            lease = lease
                .load_ready(shard.clone(), (self.settings)(&target.key.namespace_id))
                .await?;
            checked = check(&mut lease, false);
        }
        match checked {
            Ok(()) => Ok(lease),
            Err(error) => {
                lease.release()?;
                Err(error)
            }
        }
    }

    /// The timers of all machines of a run that are due.
    pub async fn process_machine_timers(&self, task: &Task) -> Result<()> {
        let shard = self.shard()?;
        let mut lease = self.load_target(&shard, &task.workflow_key).await?;
        let state = lease.state().expect("loaded");
        super::child::require_active(state, shard.as_ref())?;
        if check_not_zombie(state).is_err() {
            return lease.release();
        }
        let now = state.now().max(task.visibility_time).timestamp_millis();
        let due: Vec<_> = state
            .execution_info()
            .state_machine_timers
            .iter()
            .map(|group| (from_proto_timestamp(group.deadline.as_ref()), group))
            .take_while(|(deadline, _)| deadline.timestamp_millis() <= now)
            .map(|(deadline, group)| (deadline, group.infos.clone()))
            .collect();
        if due.is_empty() {
            return lease.release();
        }
        for (deadline, infos) in &due {
            for info in infos {
                match fire_timer(state, &task.workflow_key, *deadline, info) {
                    Err(error) if is_gone(&error) => {
                        tracing::info!(%error, "Skipped state machine timer");
                    }
                    result => result?,
                }
            }
        }
        state.remove_machine_timers(due.len());
        super::callback::persist(lease, shard.as_ref()).await
    }

    /// The event that scheduled an operation.
    async fn scheduled_event(
        &self,
        shard: &dyn ShardContext,
        state: &MutableState,
        operation: &OperationInfo,
    ) -> Result<Arc<HistoryEvent>> {
        let token = parse_event_token(&operation.scheduled_event_token)?;
        super::updates::loader(shard)
            .event(state, token.event_id, token.event_batch_id)
            .await
    }

    /// What the task has to send to the endpoint of a Nexus operation. `None` if the task is
    /// obsolete.
    pub async fn load_nexus_request(&self, task: &Task) -> Result<Option<NexusRequest>> {
        let target = Target::of_task(task)?;
        let attempt = match target.task {
            Some((
                hsm::Task::Invocation { attempt, .. } | hsm::Task::Cancellation { attempt, .. },
                _,
            )) => attempt,
            _ => return Err(Error::NotPorted("callback of a state machine")),
        };
        let shard = self.shard()?;
        let mut lease = match self.target_lease(&shard, &target).await {
            Err(error) if is_gone(&error) => return Ok(None),
            lease => lease?,
        };
        let state = lease.state().expect("loaded");
        let is_start = matches!(target.task, Some((hsm::Task::Invocation { .. }, _)));
        let path = if is_start {
            target.path.as_slice()
        } else {
            &target.path[..target.path.len() - 1]
        };
        let operation: OperationInfo = hsm::data(state.machines(), path)?;
        if !is_start && !nexus::is_open(&operation) {
            lease.release()?;
            return Ok(None);
        }
        let event = self
            .scheduled_event(shard.as_ref(), state, &operation)
            .await?;
        let scheduled = NexusOperationScheduledEventAttributes::of(&event)?;
        let now = state.now();
        let left = |timeout: Option<&prost_types::Duration>, since: Option<_>| {
            let timeout = from_proto_duration(timeout);
            (timeout > Duration::ZERO).then(|| timeout - sub(now, from_proto_timestamp(since)))
        };
        let schedule_time = operation.scheduled_time.as_ref();
        let start_to_close = if is_start {
            // It has not begun.
            Some(from_proto_duration(
                operation.start_to_close_timeout.as_ref(),
            ))
            .filter(|timeout| *timeout > Duration::ZERO)
        } else {
            left(
                operation.start_to_close_timeout.as_ref(),
                operation.started_time.as_ref(),
            )
        };
        let kind = if is_start {
            let initial = target.reference.machine_initial_versioned_transition;
            let workflow = state.workflow_key();
            NexusRequestKind::Start {
                input: scheduled.input.clone(),
                link: WorkflowEvent {
                    namespace: state.namespace().name().to_owned(),
                    workflow_id: workflow.workflow_id.clone(),
                    run_id: workflow.run_id.clone(),
                    reference: Some(Reference::EventRef(EventReference {
                        event_id: event.event_id,
                        event_type: event.event_type,
                    })),
                },
                completion: Box::new(NexusOperationCompletion {
                    namespace_id: workflow.namespace_id,
                    workflow_id: workflow.workflow_id,
                    run_id: workflow.run_id,
                    // The operation can move on, and the run to another branch, before it ends.
                    r#ref: Some(StateMachineRef {
                        machine_transition_count: 0,
                        mutable_state_versioned_transition: initial,
                        ..target.reference.clone()
                    }),
                    request_id: operation.request_id.clone(),
                    ..Default::default()
                }),
            }
        } else {
            NexusRequestKind::Cancel {
                operation_token: operation.operation_token.clone(),
            }
        };
        let request = NexusRequest {
            schedule_to_close: left(operation.schedule_to_close_timeout.as_ref(), schedule_time),
            schedule_to_start: left(operation.schedule_to_start_timeout.as_ref(), schedule_time),
            start_to_close,
            endpoint: operation.endpoint,
            endpoint_id: operation.endpoint_id,
            service: operation.service,
            operation: operation.operation,
            request_id: operation.request_id,
            header: scheduled.nexus_header.clone(),
            principal: event.principal.clone(),
            attempt,
            kind,
        };
        lease.release()?;
        Ok(Some(request))
    }

    pub async fn save_workflow_nexus_delivery(
        &self,
        task: &Task,
        outcome: super::nexus_cancel::Outcome,
    ) -> Result<()> {
        use super::nexus_cancel::{CancelResult, InvocationResult, Outcome};
        match outcome {
            Outcome::Cancel(result) => {
                let outcome = match result {
                    CancelResult::Succeeded => NexusCancelOutcome::Accepted,
                    CancelResult::AttemptFailed(err) => NexusCancelOutcome::Retry(err),
                    CancelResult::Failed(err) => NexusCancelOutcome::Rejected(err),
                };
                self.save_nexus_cancel(task, outcome).await
            }
            Outcome::Start(result) => {
                let outcome = match result {
                    InvocationResult::Started { token, links } => NexusStartOutcome::Started {
                        operation_token: token,
                        links,
                    },
                    InvocationResult::Succeeded { result, links } => {
                        NexusStartOutcome::Succeeded { result, links }
                    }
                    InvocationResult::Canceled(cause) => {
                        NexusStartOutcome::Unsuccessful(Unsuccessful {
                            is_canceled: true,
                            cause,
                        })
                    }
                    InvocationResult::Failed(cause) => NexusStartOutcome::Rejected(cause),
                    InvocationResult::AttemptFailed(err) => NexusStartOutcome::Retry(err),
                    InvocationResult::TimedOut(err) => {
                        let Some(FailureInfo::TimeoutFailureInfo(info)) = err.failure_info else {
                            return Err(Error::internal("missing Nexus timeout info"));
                        };
                        NexusStartOutcome::TimedOut(info.timeout_type())
                    }
                };
                self.save_nexus_start(task, outcome).await
            }
        }
    }

    pub async fn save_nexus_start(&self, task: &Task, outcome: NexusStartOutcome) -> Result<()> {
        let target = Target::of_task(task)?;
        let shard = self.shard()?;
        let mut lease = self.target_lease(&shard, &target).await?;
        let state = lease.state().expect("loaded");
        save_start(state, &target.path, outcome, &self.nexus_retry_policy())?;
        super::callback::persist(lease, shard.as_ref()).await
    }

    pub async fn save_nexus_cancel(&self, task: &Task, outcome: NexusCancelOutcome) -> Result<()> {
        let target = Target::of_task(task)?;
        let shard = self.shard()?;
        let mut lease = self.target_lease(&shard, &target).await?;
        let state = lease.state().expect("loaded");
        let path = &target.path;
        let cancellation: CancellationInfo = hsm::data(state.machines(), path)?;
        let operation: OperationInfo = hsm::data(state.machines(), &path[..path.len() - 1])?;
        let scheduled_event_id = scheduled_event_id(&operation)?;
        let requested_event_id = cancellation.requested_event_id;
        let records_events = keys::RECORD_CANCEL_REQUEST_COMPLETION_EVENTS
            .get(&self.dynamic)
            .get();
        // Older SDKs do not know these events.
        let ignorable = |event: &mut HistoryEvent| event.worker_may_ignore = true;
        let now = state.now();
        match outcome {
            NexusCancelOutcome::Accepted => {
                if records_events {
                    let attributes = NexusOperationCancelRequestCompletedEventAttributes {
                        scheduled_event_id,
                        requested_event_id,
                        ..Default::default()
                    };
                    state.add_nexus_event(attributes, ignorable);
                }
                state.change_machines(|tree| nexus::cancellation_succeeded(tree, path, now))?;
            }
            NexusCancelOutcome::Rejected(failure) => {
                if records_events {
                    let attributes = NexusOperationCancelRequestFailedEventAttributes {
                        scheduled_event_id,
                        requested_event_id,
                        failure: Some(failure.clone()),
                        ..Default::default()
                    };
                    state.add_nexus_event(attributes, ignorable);
                }
                state
                    .change_machines(|tree| nexus::cancellation_failed(tree, path, now, failure))?;
            }
            NexusCancelOutcome::Retry(failure) => {
                let policy = self.nexus_retry_policy();
                state.change_machines(|tree| {
                    nexus::cancellation_attempt_failed(tree, path, now, failure, &policy)
                })?;
            }
        }
        super::callback::persist(lease, shard.as_ref()).await
    }

    /// Ends an operation that the handler finished after it had started it.
    pub async fn complete_nexus_operation(&self, completion: NexusCompletion) -> Result<()> {
        let token = &completion.token;
        if token.request_id.is_empty() {
            return Err(Error::not_found("operation not found"));
        }
        let reference = token.r#ref.clone().unwrap_or_default();
        let mut target = Target {
            key: WorkflowKey::new(
                token.namespace_id.clone(),
                token.workflow_id.clone(),
                token.run_id.clone(),
            ),
            path: hsm::ref_path(&reference),
            reference,
            task: None,
        };
        let shard = self.shard()?;
        let lease = match self
            .completion_lease(&shard, &target, &token.request_id)
            .await
        {
            // A reset can have moved the operation to another run, with other transitions.
            Err(error) if is_gone(&error) && !target.key.run_id.is_empty() => {
                target.key.run_id.clear();
                let reference = &mut target.reference;
                reference.mutable_state_versioned_transition = None;
                let transitions = [
                    &mut reference.machine_initial_versioned_transition,
                    &mut reference.machine_last_update_versioned_transition,
                ];
                for transition in transitions.into_iter().flatten() {
                    transition.transition_count = 0;
                }
                self.completion_lease(&shard, &target, &token.request_id)
                    .await?
            }
            lease => lease?,
        };
        let Some((mut lease, mut operation)) = lease else {
            return Err(Error::not_found("operation not found"));
        };
        let state = lease.state().expect("loaded");
        if nexus::can_start(&operation) {
            // The operation ended before the response to its start arrived.
            add_started(
                state,
                &operation,
                completion.operation_token,
                completion.start_time,
                completion.links,
            )?;
            // Go's cached operation reflects the start transition. Refresh our
            // snapshot so an early failure carries the newly recorded token.
            if completion.result.is_err() {
                operation = hsm::data(state.machines(), &target.path)?;
            }
        }
        match completion.result {
            Ok(result) => add_completed(state, &operation, result, Vec::new())?,
            Err(outcome) => add_unsuccessful(state, &operation, outcome)?,
        }
        super::callback::persist(lease, shard.as_ref()).await
    }

    /// `None` if the machine belongs to another operation or has ended. That is final, while other
    /// `NotFound` errors are a reason to look at the current run.
    async fn completion_lease(
        &self,
        shard: &Arc<dyn ShardContext>,
        target: &Target,
        request_id: &str,
    ) -> Result<Option<(Lease, OperationInfo)>> {
        let mut lease = self.target_lease(shard, target).await?;
        let state = lease.state().expect("loaded");
        if !state.is_running() {
            lease.release()?;
            return Err(hsm::Error::WorkflowCompleted.into());
        }
        let operation: OperationInfo = hsm::data(state.machines(), &target.path)?;
        if operation.request_id != request_id || !nexus::is_open(&operation) {
            lease.release()?;
            return Ok(None);
        }
        Ok(Some((lease, operation)))
    }
}
