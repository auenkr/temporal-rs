use super::*;
use crate::workflow::retry::{is_retryable, retry_start_to_close};
use temporal_proto::temporal::api::common::v1::RetryPolicy;
use temporal_proto::temporal::api::enums::v1::{
    ContinueAsNewInitiator, ParentClosePolicy, RetryState,
    SignalExternalWorkflowExecutionFailedCause as SignalCause, TimeoutType,
    WorkflowExecutionStatus, WorkflowTaskFailedCause,
};
use temporal_proto::temporal::api::failure::v1::{Failure, failure::FailureInfo};
use temporal_proto::temporal::api::history::v1::{
    ActivityTaskCancelRequestedEventAttributes, ActivityTaskCompletedEventAttributes,
    ActivityTaskFailedEventAttributes, ActivityTaskScheduledEventAttributes,
    ActivityTaskStartedEventAttributes, ActivityTaskTimedOutEventAttributes,
    ChildWorkflowExecutionStartedEventAttributes,
    ExternalWorkflowExecutionSignaledEventAttributes,
    SignalExternalWorkflowExecutionFailedEventAttributes,
    SignalExternalWorkflowExecutionInitiatedEventAttributes,
    StartChildWorkflowExecutionInitiatedEventAttributes, TimerCanceledEventAttributes,
    TimerFiredEventAttributes, TimerStartedEventAttributes,
    WorkflowExecutionCancelRequestedEventAttributes, WorkflowExecutionCanceledEventAttributes,
    WorkflowExecutionSignaledEventAttributes, WorkflowExecutionTerminatedEventAttributes,
    WorkflowExecutionTimedOutEventAttributes, WorkflowExecutionUpdateAcceptedEventAttributes,
    WorkflowExecutionUpdateCompletedEventAttributes, WorkflowTaskCompletedEventAttributes,
    WorkflowTaskFailedEventAttributes, WorkflowTaskScheduledEventAttributes,
    WorkflowTaskStartedEventAttributes,
};
use temporal_proto::temporal::server::api::adminservice::v1::GetWorkflowExecutionRawHistoryV2Request;
use temporal_proto::temporal::server::api::persistence::v1::WorkflowMutableState;

#[derive(Clone, Copy, Debug, PartialEq)]
enum RootBatch {
    Start,
    ChildStart,
    DelayedSchedule,
    TaskStart,
    InputReceived(i64),
    InputCompletion(i64),
    TaskCompletion,
    ActivityStart(i64),
    Parallel(Option<i64>),
    ParallelTask(i64),
    ActivityCompletion(i64, i64),
    Termination,
    RunTimeout,
    ForceClose(i64),
    DeadlineTimeout,
    NonRetryable,
    Exhausted,
    CronFailure,
    CronTimeout,
    CronExhausted,
    CronNonRetryable,
    OutgoingResult,
    PendingTimeout,
    OutgoingClosed,
    PendingTermination,
    WorkTaskStart,
    ChildStarted,
    WorkTaskCompletion,
    TimerFire,
    TimerCompletion,
    PendingClosed,
    Closed,
}

impl RootBatch {
    fn task_input(request: &HistoryEvent, status: WorkflowExecutionStatus) -> Result<()> {
        match (status, request.event_type()) {
            (WorkflowExecutionStatus::Canceled, EventType::WorkflowExecutionCancelRequested) => {
                Self::cancel_request(request)
            }
            (
                WorkflowExecutionStatus::Completed
                | WorkflowExecutionStatus::Failed
                | WorkflowExecutionStatus::ContinuedAsNew,
                EventType::WorkflowExecutionSignaled,
            ) => {
                let signal = WorkflowExecutionSignaledEventAttributes::of(request)?;
                if signal.signal_name.is_empty() {
                    return Err(Error::unavailable("missing signal name"));
                }
                if let Some(sender) = &signal.external_workflow_execution {
                    let valid = |id: &str| uuid::Uuid::parse_str(id).is_ok_and(|id| !id.is_nil());
                    if signal.identity != "history-service"
                        || sender.workflow_id.is_empty()
                        || !valid(&sender.run_id)
                        || !valid(&signal.request_id)
                    {
                        return Err(Error::unavailable("invalid workflow signal origin"));
                    }
                }
                Ok(())
            }
            _ => Err(Error::unavailable("unexpected snapshot task input")),
        }
    }

    fn cancel_request(request: &HistoryEvent) -> Result<()> {
        let attrs = WorkflowExecutionCancelRequestedEventAttributes::of(request)?;
        match &attrs.external_workflow_execution {
            None if attrs.external_initiated_event_id == 0 => Ok(()),
            Some(sender)
                if (attrs.external_initiated_event_id >= 5
                    || (attrs.external_initiated_event_id == 0 && attrs.cause.is_empty()))
                    && attrs.identity == "history-service"
                    && !sender.workflow_id.is_empty()
                    && uuid::Uuid::parse_str(&sender.run_id).is_ok_and(|id| !id.is_nil()) =>
            {
                Ok(())
            }
            _ => Err(Error::unavailable("invalid cancellation origin")),
        }
    }

    fn after_schedule(status: WorkflowExecutionStatus) -> Self {
        match status {
            WorkflowExecutionStatus::Terminated => Self::Termination,
            WorkflowExecutionStatus::TimedOut => Self::RunTimeout,
            _ => Self::TaskStart,
        }
    }

    fn check_completion(self, done: &HistoryEvent) -> Result<()> {
        let task = WorkflowTaskCompletedEventAttributes::of(done)?;
        let schedule = match self {
            Self::InputCompletion(id) => id,
            _ => done.event_id - 2,
        };
        let started = done.event_id - 1;
        if task.scheduled_event_id != schedule || task.started_event_id != started {
            return Err(Error::unavailable("unexpected snapshot task chain"));
        }
        Ok(())
    }

    fn check_activity_schedule(schedule: &HistoryEvent, task: i64) -> Result<()> {
        let attrs = ActivityTaskScheduledEventAttributes::of(schedule)?;
        if attrs.workflow_task_completed_event_id != task
            || attrs.activity_id.is_empty()
            || attrs
                .activity_type
                .as_ref()
                .is_none_or(|ty| ty.name.is_empty())
            || attrs.session_options.is_some()
            || attrs.use_workflow_build_id
        {
            return Err(Error::invalid_argument(
                "invalid completed activity schedule",
            ));
        }
        Ok(())
    }

    fn check_attempt(
        attrs: &ActivityTaskStartedEventAttributes,
        policy: Option<&RetryPolicy>,
        heartbeat: bool,
    ) -> Result<()> {
        match (attrs.attempt, attrs.last_failure.as_ref(), policy) {
            (1, None, _) => Ok(()),
            (attempt, Some(failure), Some(policy))
                if attempt > 1
                    && (policy.maximum_attempts == 0 || policy.maximum_attempts >= attempt)
                    && is_retryable(Some(failure), &policy.non_retryable_error_types)
                    && (application_failure(Some(failure))
                        || (heartbeat && matches!(
                            failure.failure_info.as_ref(),
                            Some(FailureInfo::TimeoutFailureInfo(info))
                                if info.timeout_type() == TimeoutType::Heartbeat
                                    && info.last_heartbeat_details.is_none()
                        ))) =>
            {
                Ok(())
            }
            _ => Err(Error::invalid_argument(
                "invalid completed activity attempt",
            )),
        }
    }

    fn parallel_result(
        start: &HistoryEvent,
        done: &HistoryEvent,
        outstanding: &mut std::collections::BTreeMap<i64, (Option<RetryPolicy>, bool)>,
    ) -> Result<()> {
        let picked = ActivityTaskStartedEventAttributes::of(start)?;
        let result = ActivityTaskCompletedEventAttributes::of(done)?;
        if start.event_type() != EventType::ActivityTaskStarted
            || done.event_type() != EventType::ActivityTaskCompleted
            || result.scheduled_event_id != picked.scheduled_event_id
            || result.started_event_id != start.event_id
        {
            return Err(Error::invalid_argument("invalid parallel activity result"));
        }
        let (policy, heartbeat) = outstanding
            .remove(&picked.scheduled_event_id)
            .ok_or_else(|| Error::invalid_argument("unknown parallel activity schedule"))?;
        Self::check_attempt(picked, policy.as_ref(), heartbeat)
    }

    fn parallel_flush(
        events: &[Stored<HistoryEvent>],
        next: &HistoryEvent,
        completed: &mut i64,
        outstanding: &mut std::collections::BTreeMap<i64, (Option<RetryPolicy>, bool)>,
    ) -> Result<Self> {
        let invalid = || Error::invalid_argument("invalid buffered activity results");
        WorkflowTaskScheduledEventAttributes::of(next)?;
        // The history builder moves completions behind starts on flush.
        // Match by schedule and assigned start ID, independent of order.
        let split = events
            .iter()
            .position(|event| event.event_type() == EventType::ActivityTaskCompleted)
            .ok_or_else(invalid)?;
        let (inputs, results) = events.split_at(split);
        let mut picked = std::collections::BTreeMap::new();
        for start in inputs {
            if start.event_type() == EventType::WorkflowExecutionSignaled {
                Self::task_input(start, WorkflowExecutionStatus::Completed)?;
                continue;
            }
            let id = ActivityTaskStartedEventAttributes::of(start)?.scheduled_event_id;
            if !outstanding.contains_key(&id) || picked.insert(id, start).is_some() {
                return Err(invalid());
            }
        }
        if picked.len() != results.len() {
            return Err(invalid());
        }
        for result in results {
            let id = ActivityTaskCompletedEventAttributes::of(result)?.scheduled_event_id;
            let start = picked.remove(&id).ok_or_else(invalid)?;
            Self::parallel_result(start, result, outstanding)?;
            *completed += 1;
        }
        if outstanding.is_empty() {
            Ok(Self::InputReceived(next.event_id))
        } else {
            Ok(Self::Parallel(Some(next.event_id)))
        }
    }

    // A retry-enabled activity can persist its start together with its
    // result. Retain the schedule across batches in either representation.
    fn completed_activity(
        self,
        batch: &[Stored<HistoryEvent>],
        previous: Option<&Stored<HistoryEvent>>,
        last: i64,
        completed: &mut i64,
        outstanding: &mut std::collections::BTreeMap<i64, (Option<RetryPolicy>, bool)>,
    ) -> Result<Self> {
        let invalid = || Error::invalid_argument("invalid completed activity chain");
        match (self, batch) {
            (Self::TaskCompletion, [done, schedules @ ..])
                if schedules.len() > 1 && done.event_type() == EventType::WorkflowTaskCompleted =>
            {
                self.check_completion(done)?;
                let mut names = std::collections::BTreeSet::new();
                for schedule in schedules {
                    if schedule.event_type() != EventType::ActivityTaskScheduled {
                        return Err(invalid());
                    }
                    Self::check_activity_schedule(schedule, done.event_id)?;
                    let attrs = ActivityTaskScheduledEventAttributes::of(schedule)?;
                    let heartbeat = attrs
                        .heartbeat_timeout
                        .as_ref()
                        .is_some_and(|d| d.seconds > 0 || (d.seconds == 0 && d.nanos > 0));
                    if !names.insert(&attrs.activity_id)
                        || outstanding
                            .insert(schedule.event_id, (attrs.retry_policy.clone(), heartbeat))
                            .is_some()
                    {
                        return Err(invalid());
                    }
                }
                Ok(Self::Parallel(None))
            }
            // A result schedules a task only when there isn't one pending.
            // More results can arrive before that task starts or after it finishes.
            (Self::Parallel(pending), [start, done, tail @ ..])
                if start.event_type() == EventType::ActivityTaskStarted =>
            {
                Self::parallel_result(start, done, outstanding)?;
                let task = match (pending, tail) {
                    (None, [task]) if task.event_type() == EventType::WorkflowTaskScheduled => {
                        WorkflowTaskScheduledEventAttributes::of(task)?;
                        task.event_id
                    }
                    (Some(id), []) => id,
                    _ => return Err(invalid()),
                };
                *completed += 1;
                if outstanding.is_empty() {
                    Ok(Self::InputReceived(task))
                } else {
                    Ok(Self::Parallel(Some(task)))
                }
            }
            (Self::Parallel(Some(task)), [start])
                if start.event_type() == EventType::WorkflowTaskStarted =>
            {
                if WorkflowTaskStartedEventAttributes::of(start)?.scheduled_event_id != task {
                    return Err(invalid());
                }
                Ok(Self::ParallelTask(task))
            }
            (Self::ParallelTask(task), [done, events @ .., next])
                if done.event_type() == EventType::WorkflowTaskCompleted
                    && next.event_type() == EventType::WorkflowTaskScheduled =>
            {
                Self::InputCompletion(task).check_completion(done)?;
                Self::parallel_flush(events, next, completed, outstanding)
            }
            (Self::ParallelTask(task), [done])
                if done.event_type() == EventType::WorkflowTaskCompleted =>
            {
                Self::InputCompletion(task).check_completion(done)?;
                Ok(Self::Parallel(None))
            }
            (Self::TaskCompletion, [done, schedule])
                if done.event_type() == EventType::WorkflowTaskCompleted
                    && schedule.event_type() == EventType::ActivityTaskScheduled =>
            {
                self.check_completion(done)?;
                Self::check_activity_schedule(schedule, done.event_id)?;
                Ok(Self::ActivityStart(schedule.event_id))
            }
            (Self::ActivityStart(schedule), [start, rest @ ..])
                if start.event_type() == EventType::ActivityTaskStarted =>
            {
                let attrs = ActivityTaskStartedEventAttributes::of(start)?;
                if attrs.scheduled_event_id != schedule {
                    return Err(invalid());
                }
                let event = previous
                    .filter(|e| e.event_id == schedule)
                    .ok_or_else(invalid)?;
                let policy = ActivityTaskScheduledEventAttributes::of(event)?
                    .retry_policy
                    .as_ref();
                Self::check_attempt(attrs, policy, false)?;
                // Exhaustion persists the final start and failure together.
                // The workflow may handle that failure and still complete.
                if let [failed, task] = rest
                    && failed.event_type() == EventType::ActivityTaskFailed
                    && task.event_type() == EventType::WorkflowTaskScheduled
                {
                    let policy = policy.ok_or_else(invalid)?;
                    let terminal = ActivityTaskFailedEventAttributes::of(failed)?;
                    if attrs.attempt < 2
                        || attrs.attempt != policy.maximum_attempts
                        || terminal.retry_state() != RetryState::MaximumAttemptsReached
                        || terminal.scheduled_event_id != schedule
                        || terminal.started_event_id != start.event_id
                        || !application_failure(terminal.failure.as_ref())
                        || !is_retryable(
                            terminal.failure.as_ref(),
                            &policy.non_retryable_error_types,
                        )
                    {
                        return Err(invalid());
                    }
                    WorkflowTaskScheduledEventAttributes::of(task)?;
                    *completed += 1;
                    return Ok(Self::TaskStart);
                }
                let next = Self::ActivityCompletion(schedule, start.event_id);
                if rest.is_empty() {
                    Ok(next)
                } else {
                    next.completed_activity(rest, None, last, completed, outstanding)
                }
            }
            (Self::ActivityCompletion(schedule, started), [done, next])
                if done.event_type() == EventType::ActivityTaskCompleted
                    && next.event_type() == EventType::WorkflowTaskScheduled =>
            {
                let attrs = ActivityTaskCompletedEventAttributes::of(done)?;
                if attrs.scheduled_event_id != schedule || attrs.started_event_id != started {
                    return Err(invalid());
                }
                WorkflowTaskScheduledEventAttributes::of(next)?;
                *completed += 1;
                Ok(Self::TaskStart)
            }
            (Self::Start, [_, _])
            | (Self::TaskStart | Self::InputReceived(_), [_])
            | (Self::TaskCompletion | Self::InputCompletion(_), [_, _]) => {
                let next = self.validate(batch, WorkflowExecutionStatus::Completed, last, "")?;
                if matches!(
                    next,
                    Self::TaskStart
                        | Self::TaskCompletion
                        | Self::InputCompletion(_)
                        | Self::Closed
                ) {
                    Ok(next)
                } else {
                    Err(invalid())
                }
            }
            _ => Err(invalid()),
        }
    }

    fn propagated_activity(
        prior: &[Vec<Stored<HistoryEvent>>],
        batch: &[Stored<HistoryEvent>],
        last: i64,
        successor: &str,
    ) -> Result<Self> {
        let invalid = || Error::invalid_argument("invalid propagated activity failure");
        let [.., commands, outcome, _] = prior else {
            return Err(invalid());
        };
        let ([_, schedule], [_, failed, _], [_, close]) =
            (commands.as_slice(), outcome.as_slice(), batch)
        else {
            return Err(invalid());
        };
        let scheduled = ActivityTaskScheduledEventAttributes::of(schedule)?;
        let activity = ActivityTaskFailedEventAttributes::of(failed)?;
        let end = WorkflowExecutionFailedEventAttributes::of(close)?;
        let failure = end.failure.as_ref().ok_or_else(invalid)?;
        let Some(FailureInfo::ActivityFailureInfo(link)) = failure.failure_info.as_ref() else {
            return Err(invalid());
        };
        let retry = if successor.is_empty() {
            RetryState::RetryPolicyNotSet
        } else {
            RetryState::InProgress
        };
        if end.retry_state() != retry
            || failure.cause.as_deref() != activity.failure.as_ref()
            || link.scheduled_event_id != schedule.event_id
            || link.started_event_id != activity.started_event_id
            || link.activity_id != scheduled.activity_id
            || link.activity_type != scheduled.activity_type
            || link.identity != activity.identity
            || link.retry_state != activity.retry_state
        {
            return Err(invalid());
        }
        Self::TaskCompletion.validate(batch, WorkflowExecutionStatus::Failed, last, successor)
    }

    fn closed_update(
        batch: &[Stored<HistoryEvent>],
        prior: &[Vec<Stored<HistoryEvent>>],
        last: i64,
        info: &WorkflowExecutionInfo,
    ) -> Result<Self> {
        let count = info.update_infos.len();
        let invalid = || Error::invalid_argument("invalid snapshot update chain");
        let [done, events @ .., close] = batch else {
            return Err(invalid());
        };
        if done.event_type() != EventType::WorkflowTaskCompleted {
            return Err(invalid());
        }
        Self::TaskCompletion.check_completion(done)?;
        if close.event_type() == EventType::WorkflowTaskScheduled {
            let first_close = 8 + count as i64;
            if done.event_id != 4
                || !(1..=2 * count).contains(&events.len())
                || !(first_close..=first_close + count as i64).contains(&last)
                || events.iter().any(|event| {
                    !matches!(
                        event.event_type(),
                        EventType::WorkflowExecutionUpdateAccepted
                            | EventType::WorkflowExecutionUpdateCompleted
                    )
                })
            {
                return Err(invalid());
            }
            WorkflowTaskScheduledEventAttributes::of(close)?;
            return Ok(Self::TaskStart);
        }
        if close.event_id != last {
            return Err(invalid());
        }
        let earlier: &[Stored<HistoryEvent>] = if done.event_id == 4 {
            &[]
        } else {
            let [.., first, start] = prior else {
                return Err(invalid());
            };
            let [task, updates @ .., schedule] = first.as_slice() else {
                return Err(invalid());
            };
            if done.event_id != 7 + updates.len() as i64
                || task.event_id != 4
                || !(1..=2 * count).contains(&updates.len())
                || schedule.event_type() != EventType::WorkflowTaskScheduled
                || start.len() != 1
                || start[0].event_type() != EventType::WorkflowTaskStarted
            {
                return Err(invalid());
            }
            updates
        };
        let (completion, next) = match close.event_type() {
            EventType::WorkflowExecutionCompleted if info.new_execution_run_id.is_empty() => {
                let end = WorkflowExecutionCompletedEventAttributes::of(close)?;
                (
                    end.workflow_task_completed_event_id,
                    &end.new_execution_run_id,
                )
            }
            EventType::WorkflowExecutionContinuedAsNew if !info.new_execution_run_id.is_empty() => {
                let end = WorkflowExecutionContinuedAsNewEventAttributes::of(close)?;
                (
                    end.workflow_task_completed_event_id,
                    &end.new_execution_run_id,
                )
            }
            _ => return Err(invalid()),
        };
        if completion != done.event_id || next != &info.new_execution_run_id {
            return Err(invalid());
        }
        let mut pending = std::collections::HashMap::new();
        let mut ids = std::collections::HashSet::new();
        // Keep one set of pending acceptances across both tasks. A completion
        // consumes its own acceptance exactly once, even across the boundary.
        for event in earlier.iter().chain(events) {
            match event.event_type() {
                EventType::WorkflowExecutionUpdateAccepted if ids.len() < count => {
                    let acceptance = WorkflowExecutionUpdateAcceptedEventAttributes::of(event)?;
                    let request = acceptance.accepted_request.as_ref().ok_or_else(invalid)?;
                    let meta = request.meta.as_ref().ok_or_else(invalid)?;
                    let input = request.input.as_ref().ok_or_else(invalid)?;
                    let sequence = if event.event_id < done.event_id {
                        2
                    } else {
                        done.event_id - 2
                    };
                    if meta.update_id.is_empty()
                        || meta.update_id != acceptance.protocol_instance_id
                        || !ids.insert(&meta.update_id)
                        || acceptance.accepted_request_message_id.is_empty()
                        || acceptance.accepted_request_sequencing_event_id != sequence
                        || input.name.is_empty()
                        || !request.completion_callbacks.is_empty()
                        || !request.request_id.is_empty()
                        || request.propagated_nexus_serialization_context.is_some()
                    {
                        return Err(invalid());
                    }
                    pending.insert(event.event_id, meta);
                }
                EventType::WorkflowExecutionUpdateCompleted => {
                    let result = WorkflowExecutionUpdateCompletedEventAttributes::of(event)?;
                    let outcome = result.outcome.as_ref().ok_or_else(invalid)?;
                    let meta = pending
                        .remove(&result.accepted_event_id)
                        .ok_or_else(invalid)?;
                    if result.meta.as_ref() != Some(meta) || outcome.value.is_none() {
                        return Err(invalid());
                    }
                }
                _ => return Err(invalid()),
            }
        }
        if ids.len() != count {
            return Err(invalid());
        }
        Ok(Self::Closed)
    }

    fn outgoing_signal(
        done: &HistoryEvent,
        initiated: &HistoryEvent,
        info: &WorkflowExecutionInfo,
        namespace: &str,
    ) -> Result<()> {
        let invalid = || Error::invalid_argument("invalid outgoing signal snapshot");
        if done.event_type() != EventType::WorkflowTaskCompleted
            || initiated.event_type() != EventType::SignalExternalWorkflowExecutionInitiated
        {
            return Err(invalid());
        }
        Self::TaskCompletion.check_completion(done)?;
        let signal = SignalExternalWorkflowExecutionInitiatedEventAttributes::of(initiated)?;
        let target = signal.workflow_execution.as_ref().ok_or_else(invalid)?;
        if signal.workflow_task_completed_event_id != done.event_id
            || signal.namespace_id != info.namespace_id
            || signal.namespace != namespace
            || signal.signal_name.is_empty()
            || signal.child_workflow_only
            || target.workflow_id.is_empty()
            || target.workflow_id == info.workflow_id
            || target.run_id == info.original_execution_run_id
            || !uuid::Uuid::parse_str(&target.run_id).is_ok_and(|id| !id.is_nil())
        {
            return Err(invalid());
        }
        Ok(())
    }

    fn outgoing_close(
        self,
        batch: &[Stored<HistoryEvent>],
        info: &WorkflowExecutionInfo,
        namespace: &str,
    ) -> Result<Self> {
        let invalid = || Error::invalid_argument("invalid outgoing signal close");
        let [done, signals @ .., close] = batch else {
            return Err(invalid());
        };
        let count = match done.event_id {
            4 => 1,
            9 | 14 => 2,
            _ => return Err(invalid()),
        };
        if self != Self::TaskCompletion || signals.len() != count {
            return Err(invalid());
        }
        for signal in signals {
            Self::outgoing_signal(done, signal, info, namespace)?;
        }
        if info.has_retry_policy && !info.new_execution_run_id.is_empty() {
            let end = WorkflowExecutionFailedEventAttributes::of(close)?;
            if close.event_type() != EventType::WorkflowExecutionFailed
                || end.workflow_task_completed_event_id != done.event_id
                || end.new_execution_run_id != info.new_execution_run_id
                || end.retry_state() != RetryState::InProgress
                || !application_failure(end.failure.as_ref())
            {
                return Err(invalid());
            }
            return Ok(Self::OutgoingClosed);
        }
        if !info.new_execution_run_id.is_empty() {
            let end = WorkflowExecutionContinuedAsNewEventAttributes::of(close)?;
            if close.event_type() != EventType::WorkflowExecutionContinuedAsNew
                || end.workflow_task_completed_event_id != done.event_id
                || end.new_execution_run_id != info.new_execution_run_id
            {
                return Err(invalid());
            }
            return Ok(Self::OutgoingClosed);
        }
        let end = WorkflowExecutionCompletedEventAttributes::of(close)?;
        if close.event_type() != EventType::WorkflowExecutionCompleted
            || end.workflow_task_completed_event_id != done.event_id
            || !end.new_execution_run_id.is_empty()
        {
            return Err(invalid());
        }
        Ok(Self::OutgoingClosed)
    }

    fn validate(
        self,
        batch: &[Stored<HistoryEvent>],
        status: WorkflowExecutionStatus,
        last: i64,
        expected_successor: &str,
    ) -> Result<Self> {
        let invalid = || Error::unavailable("unexpected snapshot task chain");
        match (self, batch) {
            (Self::ChildStart, [start])
                if start.event_type() == EventType::WorkflowExecutionStarted =>
            {
                let attrs = WorkflowExecutionStartedEventAttributes::of(start)?;
                if attrs.parent_workflow_execution.is_none()
                    || !attrs.continued_execution_run_id.is_empty()
                    || crate::time::from_proto_duration(attrs.first_workflow_task_backoff.as_ref())
                        != crate::time::Duration::ZERO
                {
                    return Err(invalid());
                }
                Ok(Self::DelayedSchedule)
            }
            (Self::Start, [start]) if start.event_type() == EventType::WorkflowExecutionStarted => {
                let attrs = WorkflowExecutionStartedEventAttributes::of(start)?;
                let retry_tail = match status {
                    WorkflowExecutionStatus::TimedOut => timeout_retry_start(attrs),
                    WorkflowExecutionStatus::Canceled => child_retry_start(attrs),
                    _ => false,
                };
                let cron_root = matches!(
                    status,
                    WorkflowExecutionStatus::Completed
                        | WorkflowExecutionStatus::Failed
                        | WorkflowExecutionStatus::TimedOut
                ) && !expected_successor.is_empty()
                    && cron_start(attrs);
                let cron_tail = status == WorkflowExecutionStatus::Canceled
                    && (cron_start(attrs)
                        || unlimited_cron_retry(attrs)
                        || (attrs.parent_workflow_execution.is_some() && cron_run(attrs)));
                if (attrs.continued_execution_run_id.is_empty() && !cron_root)
                    || crate::time::from_proto_duration(attrs.first_workflow_task_backoff.as_ref())
                        <= crate::time::Duration::ZERO
                    || (expected_successor.is_empty()
                        && status != WorkflowExecutionStatus::Completed
                        && !retry_tail
                        && !cron_tail
                        && !(matches!(
                            status,
                            WorkflowExecutionStatus::Failed
                                | WorkflowExecutionStatus::Canceled
                                | WorkflowExecutionStatus::Terminated
                                | WorkflowExecutionStatus::TimedOut
                        ) && attrs.initiator() == ContinueAsNewInitiator::Workflow))
                {
                    return Err(invalid());
                }
                if status == WorkflowExecutionStatus::Terminated && last == 2 {
                    return Ok(Self::Termination);
                }
                Ok(Self::DelayedSchedule)
            }
            (Self::DelayedSchedule, [signal])
                if signal.event_type() == EventType::WorkflowExecutionSignaled =>
            {
                Self::task_input(signal, status)?;
                Ok(Self::DelayedSchedule)
            }
            (Self::DelayedSchedule, [schedule])
                if schedule.event_type() == EventType::WorkflowTaskScheduled =>
            {
                WorkflowTaskScheduledEventAttributes::of(schedule)?;
                Ok(Self::after_schedule(status))
            }
            (Self::Start, [start, schedule])
                if start.event_type() == EventType::WorkflowExecutionStarted
                    && schedule.event_type() == EventType::WorkflowTaskScheduled =>
            {
                WorkflowExecutionStartedEventAttributes::of(start)?;
                WorkflowTaskScheduledEventAttributes::of(schedule)?;
                Ok(Self::after_schedule(status))
            }
            (Self::RunTimeout | Self::Termination, [start])
                if last == 5
                    && start.event_id == 3
                    && start.event_type() == EventType::WorkflowTaskStarted =>
            {
                if WorkflowTaskStartedEventAttributes::of(start)?.scheduled_event_id != 2 {
                    return Err(invalid());
                }
                Ok(Self::ForceClose(2))
            }
            (Self::ForceClose(scheduled), [failed, close])
                if failed.event_type() == EventType::WorkflowTaskFailed =>
            {
                let task = WorkflowTaskFailedEventAttributes::of(failed)?;
                if task.scheduled_event_id != scheduled
                    || task.started_event_id != scheduled + 1
                    || failed.event_id != scheduled + 2
                    || task.cause() != WorkflowTaskFailedCause::ForceCloseCommand
                {
                    return Err(invalid());
                }
                Self::after_schedule(status).validate(
                    std::slice::from_ref(close),
                    status,
                    last,
                    expected_successor,
                )
            }
            (Self::RunTimeout, [close])
                if close.event_id == last
                    && close.event_type() == EventType::WorkflowExecutionTimedOut =>
            {
                let attrs = WorkflowExecutionTimedOutEventAttributes::of(close)?;
                if attrs.retry_state() == RetryState::NonRetryableFailure
                    && !expected_successor.is_empty()
                    && attrs.new_execution_run_id == expected_successor
                {
                    return Ok(Self::CronNonRetryable);
                }
                if attrs.retry_state() == RetryState::MaximumAttemptsReached
                    && !expected_successor.is_empty()
                    && attrs.new_execution_run_id == expected_successor
                {
                    return Ok(Self::CronExhausted);
                }
                if attrs.retry_state() == RetryState::RetryPolicyNotSet
                    && !expected_successor.is_empty()
                    && attrs.new_execution_run_id == expected_successor
                {
                    return Ok(Self::CronTimeout);
                }
                if attrs.retry_state() == RetryState::NonRetryableFailure
                    && expected_successor.is_empty()
                    && attrs.new_execution_run_id.is_empty()
                {
                    return Ok(Self::NonRetryable);
                }
                if attrs.retry_state() == RetryState::Timeout
                    && expected_successor.is_empty()
                    && attrs.new_execution_run_id.is_empty()
                {
                    return Ok(Self::DeadlineTimeout);
                }
                if attrs.retry_state() == RetryState::MaximumAttemptsReached
                    && expected_successor.is_empty()
                    && attrs.new_execution_run_id.is_empty()
                {
                    return Ok(Self::Exhausted);
                }
                let retry = if expected_successor.is_empty() {
                    RetryState::RetryPolicyNotSet
                } else {
                    RetryState::InProgress
                };
                let successor = &attrs.new_execution_run_id;
                if attrs.retry_state() != retry || successor != expected_successor {
                    return Err(invalid());
                }
                Ok(Self::Closed)
            }
            (Self::Termination, [close])
                if close.event_id == last
                    && expected_successor.is_empty()
                    && close.event_type() == EventType::WorkflowExecutionTerminated =>
            {
                WorkflowExecutionTerminatedEventAttributes::of(close)?;
                Ok(Self::Closed)
            }
            (Self::TaskStart | Self::InputReceived(_), [request])
                if request.event_type() == EventType::WorkflowExecutionSignaled
                    || (status == WorkflowExecutionStatus::Canceled
                        && last == 6
                        && request.event_id == 3
                        && request.event_type() == EventType::WorkflowExecutionCancelRequested) =>
            {
                Self::task_input(request, status)?;
                let scheduled = match self {
                    Self::InputReceived(id) => id,
                    _ => request.event_id - 1,
                };
                Ok(Self::InputReceived(scheduled))
            }
            (Self::InputReceived(scheduled), [start])
                if start.event_type() == EventType::WorkflowTaskStarted =>
            {
                if WorkflowTaskStartedEventAttributes::of(start)?.scheduled_event_id != scheduled {
                    return Err(invalid());
                }
                Ok(Self::InputCompletion(scheduled))
            }
            (Self::TaskStart, [start]) if start.event_type() == EventType::WorkflowTaskStarted => {
                let task = WorkflowTaskStartedEventAttributes::of(start)?;
                if task.scheduled_event_id != start.event_id - 1 {
                    return Err(invalid());
                }
                Ok(Self::TaskCompletion)
            }
            (Self::TaskCompletion | Self::InputCompletion(_), [done, inputs @ .., schedule])
                if !inputs.is_empty()
                    && expected_successor.is_empty()
                    && done.event_type() == EventType::WorkflowTaskCompleted
                    && schedule.event_type() == EventType::WorkflowTaskScheduled =>
            {
                self.check_completion(done)?;
                if status == WorkflowExecutionStatus::Canceled
                    && (last != 9 || done.event_id != 4 || inputs.len() != 1)
                {
                    return Err(invalid());
                }
                for input in inputs {
                    Self::task_input(input, status)?;
                }
                WorkflowTaskScheduledEventAttributes::of(schedule)?;
                Ok(Self::TaskStart)
            }
            (Self::TaskCompletion | Self::InputCompletion(_), [done, next])
                if done.event_type() == EventType::WorkflowTaskCompleted =>
            {
                self.check_completion(done)?;
                if next.event_id < last && next.event_type() == EventType::WorkflowTaskScheduled {
                    WorkflowTaskScheduledEventAttributes::of(next)?;
                    return Ok(Self::TaskStart);
                }
                if next.event_id != last {
                    return Err(invalid());
                }
                if status == WorkflowExecutionStatus::Canceled
                    && next.event_type() == EventType::WorkflowExecutionCanceled
                {
                    let close = WorkflowExecutionCanceledEventAttributes::of(next)?;
                    if !expected_successor.is_empty()
                        || close.workflow_task_completed_event_id != done.event_id
                    {
                        return Err(invalid());
                    }
                    return Ok(Self::Closed);
                }
                let (completion, successor) = match (status, next.event_type()) {
                    (WorkflowExecutionStatus::Completed, EventType::WorkflowExecutionCompleted) => {
                        let close = WorkflowExecutionCompletedEventAttributes::of(next)?;
                        (
                            close.workflow_task_completed_event_id,
                            &close.new_execution_run_id,
                        )
                    }
                    (WorkflowExecutionStatus::Failed, EventType::WorkflowExecutionFailed) => {
                        let close = WorkflowExecutionFailedEventAttributes::of(next)?;
                        if !expected_successor.is_empty()
                            && close.new_execution_run_id == expected_successor
                            && close.workflow_task_completed_event_id == done.event_id
                            && close.failure.is_some()
                        {
                            match close.retry_state() {
                                RetryState::RetryPolicyNotSet => return Ok(Self::CronFailure),
                                RetryState::NonRetryableFailure => {
                                    return Ok(Self::CronNonRetryable);
                                }
                                RetryState::MaximumAttemptsReached => {
                                    return Ok(Self::CronExhausted);
                                }
                                _ => {}
                            }
                        }
                        if (close.retry_state() == RetryState::InProgress)
                            == expected_successor.is_empty()
                        {
                            return Err(invalid());
                        }
                        (
                            close.workflow_task_completed_event_id,
                            &close.new_execution_run_id,
                        )
                    }
                    (
                        WorkflowExecutionStatus::ContinuedAsNew,
                        EventType::WorkflowExecutionContinuedAsNew,
                    ) if !expected_successor.is_empty() => {
                        let close = WorkflowExecutionContinuedAsNewEventAttributes::of(next)?;
                        (
                            close.workflow_task_completed_event_id,
                            &close.new_execution_run_id,
                        )
                    }
                    _ => return Err(invalid()),
                };
                if completion != done.event_id || successor != expected_successor {
                    return Err(invalid());
                }
                Ok(Self::Closed)
            }
            _ => Err(invalid()),
        }
    }
}

fn valid_cancel_parent(
    info: &WorkflowExecutionInfo,
    start: &WorkflowExecutionStartedEventAttributes,
    request: &WorkflowExecutionCancelRequestedEventAttributes,
) -> bool {
    request.external_initiated_event_id == 0
        && request.identity == "history-service"
        && request.cause.is_empty()
        && request.external_workflow_execution == start.parent_workflow_execution
        && valid_child_parent(info, start)
}

fn valid_child_parent(
    info: &WorkflowExecutionInfo,
    start: &WorkflowExecutionStartedEventAttributes,
) -> bool {
    let Some(sender) = start.parent_workflow_execution.as_ref() else {
        return false;
    };
    let Some(root) = start.root_workflow_execution.as_ref() else {
        return false;
    };
    let valid_ancestor = |ancestor: &WorkflowExecution| {
        !ancestor.workflow_id.is_empty()
            && ancestor.workflow_id != start.workflow_id
            && uuid::Uuid::parse_str(&ancestor.run_id).is_ok_and(|id| !id.is_nil())
            && ancestor.run_id != start.original_execution_run_id
            && ancestor.run_id != start.continued_execution_run_id
            && ancestor.run_id != start.first_execution_run_id
            && ancestor.run_id != info.new_execution_run_id
    };
    valid_ancestor(sender)
        && valid_ancestor(root)
        && (root.workflow_id == sender.workflow_id) == (root.run_id == sender.run_id)
        && start.parent_workflow_namespace_id == info.namespace_id
        && info.parent_namespace_id == info.namespace_id
        && info.parent_workflow_id == sender.workflow_id
        && info.parent_run_id == sender.run_id
        && info.root_workflow_id == root.workflow_id
        && info.root_run_id == root.run_id
        && info.parent_initiated_id >= 5
        && info.parent_initiated_id == start.parent_initiated_event_id
        && info.parent_initiated_version == start.parent_initiated_event_version
}

fn application_failure(failure: Option<&Failure>) -> bool {
    matches!(
        failure.and_then(|failure| failure.failure_info.as_ref()),
        Some(FailureInfo::ApplicationFailureInfo(_))
    )
}

fn child_retry_start(start: &WorkflowExecutionStartedEventAttributes) -> bool {
    start.parent_workflow_execution.is_some() && retry_start(start)
}

fn pending_retry_start(start: &WorkflowExecutionStartedEventAttributes, timeout: bool) -> bool {
    start.parent_workflow_execution.is_none()
        && timeout_retry_start(start) == timeout
        && retry_start(start)
}

fn retry_start(start: &WorkflowExecutionStartedEventAttributes) -> bool {
    let follows_first = start.continued_execution_run_id == start.first_execution_run_id;
    start.initiator() == ContinueAsNewInitiator::Retry
        && start.attempt >= 2
        && follows_first == (start.attempt == 2)
        && start.cron_schedule.is_empty()
        && (application_failure(start.continued_failure.as_ref()) || timeout_retry_start(start))
        && start.retry_policy.as_ref().is_some_and(|policy| {
            (policy.maximum_attempts == 0 || start.attempt <= policy.maximum_attempts)
                && is_retryable(
                    start.continued_failure.as_ref(),
                    &policy.non_retryable_error_types,
                )
        })
        && crate::time::from_proto_duration(start.first_workflow_task_backoff.as_ref())
            > crate::time::Duration::ZERO
}

fn matching_retry_policy(
    info: &WorkflowExecutionInfo,
    start: &WorkflowExecutionStartedEventAttributes,
) -> bool {
    info.has_retry_policy
        && start.retry_policy.as_ref().is_some_and(|policy| {
            policy.maximum_attempts == info.retry_maximum_attempts
                && policy.initial_interval == info.retry_initial_interval
                && policy.maximum_interval == info.retry_maximum_interval
                && policy.backoff_coefficient == info.retry_backoff_coefficient
                && policy.non_retryable_error_types == info.retry_non_retryable_error_types
        })
}

fn timeout_retry_start(start: &WorkflowExecutionStartedEventAttributes) -> bool {
    start.initiator() == ContinueAsNewInitiator::Retry
        && start.attempt >= 2
        && start
            .retry_policy
            .as_ref()
            .is_some_and(|policy| retry_start_to_close(&policy.non_retryable_error_types))
        && matches!(
            start.continued_failure.as_ref().and_then(|f| f.failure_info.as_ref()),
            Some(FailureInfo::TimeoutFailureInfo(info)) if info.timeout_type() == TimeoutType::StartToClose
        )
}

fn valid_timeout_attempt(
    start: &WorkflowExecutionStartedEventAttributes,
    info: &WorkflowExecutionInfo,
) -> bool {
    let Some(policy) = &start.retry_policy else {
        return false;
    };
    policy.maximum_attempts == info.retry_maximum_attempts
        && (start.initiator() == ContinueAsNewInitiator::Workflow
            || (timeout_retry_start(start)
                && (start.continued_execution_run_id != info.first_execution_run_id
                    || start.attempt == 2)))
}

fn valid_timeout_root(
    start: &WorkflowExecutionStartedEventAttributes,
    info: &WorkflowExecutionInfo,
) -> bool {
    start.attempt == 1
        && info.attempt == 1
        && start.initiator() == ContinueAsNewInitiator::Unspecified
        && start.continued_failure.is_none()
        && start.continued_execution_run_id.is_empty()
        && start.cron_schedule.is_empty()
        && match &start.retry_policy {
            Some(policy) => {
                info.has_retry_policy && policy.maximum_attempts == info.retry_maximum_attempts
            }
            None => !info.has_retry_policy,
        }
}

fn retry_after_timeout(
    previous: &WorkflowExecutionInfo,
    start: &WorkflowExecutionStartedEventAttributes,
) -> bool {
    let Some(policy) = &start.retry_policy else {
        return false;
    };
    previous.has_retry_policy
        && previous.attempt.checked_add(1) == Some(start.attempt)
        && (previous.first_execution_run_id != start.continued_execution_run_id
            || previous.attempt == 1)
        && timeout_retry_start(start)
        && policy.maximum_attempts == previous.retry_maximum_attempts
        && policy.non_retryable_error_types == previous.retry_non_retryable_error_types
}

fn before_execution_deadline(info: &WorkflowExecutionInfo) -> bool {
    use crate::time::{EPOCH, is_zero, time_value};

    let run = time_value(info.workflow_run_expiration_time.as_ref());
    let close = time_value(info.close_time.as_ref());
    let deadline = time_value(info.workflow_execution_expiration_time.as_ref());
    run > EPOCH && close >= run && (is_zero(deadline) || close < deadline)
}

fn execution_expired(info: &WorkflowExecutionInfo) -> bool {
    let Some(deadline) = info.workflow_execution_expiration_time.as_ref() else {
        return false;
    };
    let Some(close) = info.close_time.as_ref() else {
        return false;
    };
    deadline.seconds > 0
        && info.workflow_run_expiration_time.as_ref() == Some(deadline)
        && (close.seconds, close.nanos) >= (deadline.seconds, deadline.nanos)
}

fn early_retry_cutoff(
    info: &WorkflowExecutionInfo,
    start: &WorkflowExecutionStartedEventAttributes,
) -> bool {
    use crate::time::{Duration, EPOCH, add, time_value};

    let Some(policy) = &start.retry_policy else {
        return false;
    };
    let run = time_value(info.workflow_run_expiration_time.as_ref());
    let close = time_value(info.close_time.as_ref());
    let deadline = time_value(info.workflow_execution_expiration_time.as_ref());
    if !info.has_retry_policy
        || info.attempt < 1
        || start.attempt != info.attempt
        || start.workflow_execution_expiration_time != info.workflow_execution_expiration_time
        || policy.maximum_attempts != info.retry_maximum_attempts
        || policy.initial_interval != info.retry_initial_interval
        || policy.maximum_interval != info.retry_maximum_interval
        || policy.backoff_coefficient != info.retry_backoff_coefficient
        || policy.non_retryable_error_types != info.retry_non_retryable_error_types
        || !retry_start_to_close(&policy.non_retryable_error_types)
        || run <= EPOCH
        || close < run
        || close >= deadline
    {
        return false;
    }
    // Compute the capped interval without a deadline first. A bare TIMEOUT
    // can also mean an unusable interval, which is not a deadline cutoff.
    crate::workflow::retry::next_backoff(close, info.attempt, policy, None, None)
        .is_ok_and(|delay| delay > Duration::ZERO && add(close, delay) > deadline)
}

fn missing_timeout_retry(
    incoming: &WorkflowExecutionInfo,
    owner: &WorkflowExecutionInfo,
    start: &WorkflowExecutionStartedEventAttributes,
) -> bool {
    incoming.new_execution_run_id == start.continued_execution_run_id
        && incoming.attempt.checked_add(2) == Some(owner.attempt)
        && incoming.last_running_clock > 0
        && incoming.last_running_clock < owner.last_running_clock
        && incoming.retry_maximum_attempts == owner.retry_maximum_attempts
        && (owner.attempt == owner.retry_maximum_attempts
            || execution_expired(owner)
            || early_retry_cutoff(owner, start))
        && owner.has_retry_policy
        && owner.new_execution_run_id.is_empty()
        && start.attempt == owner.attempt
        && timeout_retry_start(start)
        && valid_timeout_attempt(start, owner)
}

fn missing_cron_retry(
    incoming: &WorkflowExecutionInfo,
    start: &WorkflowExecutionStartedEventAttributes,
    owner: &WorkflowExecutionInfo,
    tail: &WorkflowExecutionStartedEventAttributes,
) -> bool {
    let limit = incoming.retry_maximum_attempts;
    let Some(missing) = incoming.attempt.checked_add(1) else {
        return false;
    };
    if limit < 0 || (limit > 0 && missing > limit) {
        return false;
    }
    let reset = missing == limit;
    let expected = if reset {
        1
    } else if let Some(next) = missing.checked_add(1) {
        next
    } else {
        return false;
    };
    let child_root = incoming.attempt == 1 && !incoming.parent_workflow_id.is_empty();
    (incoming.attempt > 1 || child_root)
        && incoming.new_execution_run_id == tail.continued_execution_run_id
        && incoming.last_running_clock > 0
        && incoming.last_running_clock < owner.last_running_clock
        && owner.attempt == expected
        && tail.attempt == expected
        && owner.has_retry_policy
        && owner.retry_maximum_attempts == limit
        && (limit == 0 || owner.new_execution_run_id.is_empty() == reset)
        && cron_run(tail)
        && tail.continued_failure.is_some()
        && tail.retry_policy == start.retry_policy
        && tail.cron_schedule == start.cron_schedule
        && tail.last_completion_result == start.last_completion_result
}

// A run timer supplies a start-to-close failure without serializing it on the close.
fn cron_retry_state(
    start: &WorkflowExecutionStartedEventAttributes,
    failure: Option<&Failure>,
) -> RetryState {
    let Some(policy) = &start.retry_policy else {
        return RetryState::RetryPolicyNotSet;
    };
    let types = &policy.non_retryable_error_types;
    let retryable = match failure {
        Some(failure) => is_retryable(Some(failure), types),
        None => retry_start_to_close(types),
    };
    if !retryable {
        RetryState::NonRetryableFailure
    } else if policy.maximum_attempts == 0 || start.attempt < policy.maximum_attempts {
        RetryState::InProgress
    } else {
        RetryState::MaximumAttemptsReached
    }
}

fn unlimited_cron_retry(start: &WorkflowExecutionStartedEventAttributes) -> bool {
    start.initiator() == ContinueAsNewInitiator::Retry
        && start
            .retry_policy
            .as_ref()
            .is_some_and(|policy| policy.maximum_attempts == 0)
        && cron_run(start)
}

fn cron_run(start: &WorkflowExecutionStartedEventAttributes) -> bool {
    cron_start(start)
        || (start.initiator() == ContinueAsNewInitiator::Retry
            && start.attempt > 1
            && start.continued_failure.is_some()
            && !start.continued_execution_run_id.is_empty()
            && !start.cron_schedule.is_empty()
            && start.retry_policy.as_ref().is_some_and(|policy| {
                (policy.maximum_attempts == 0 || start.attempt <= policy.maximum_attempts)
                    && is_retryable(
                        start.continued_failure.as_ref(),
                        &policy.non_retryable_error_types,
                    )
            })
            && crate::time::from_proto_duration(start.first_workflow_task_backoff.as_ref())
                > crate::time::Duration::ZERO)
}

fn follows_cron_failure(
    prior: &WorkflowExecutionStartedEventAttributes,
    child: &WorkflowExecutionStartedEventAttributes,
) -> bool {
    let state = cron_retry_state(prior, child.continued_failure.as_ref());
    let retry = state == RetryState::InProgress;
    cron_run(child)
        && (child.initiator() == ContinueAsNewInitiator::Retry) == retry
        && (!retry || prior.attempt.checked_add(1) == Some(child.attempt))
        && child.retry_policy == prior.retry_policy
        && child.cron_schedule == prior.cron_schedule
        && child.last_completion_result == prior.last_completion_result
        && child.continued_failure.is_some()
}

fn follows_cron_timeout(
    prior: &WorkflowExecutionStartedEventAttributes,
    child: &WorkflowExecutionStartedEventAttributes,
) -> bool {
    let Some(failure) = &child.continued_failure else {
        return false;
    };
    follows_cron_failure(prior, child)
        && matches!(
            &failure.failure_info,
            Some(FailureInfo::TimeoutFailureInfo(info)) if info.timeout_type() == TimeoutType::StartToClose
        )
}

fn cron_start(start: &WorkflowExecutionStartedEventAttributes) -> bool {
    start.initiator() == ContinueAsNewInitiator::CronSchedule
        && start.attempt == 1
        && !start.cron_schedule.is_empty()
        && (start.continued_failure.is_none() || !start.continued_execution_run_id.is_empty())
        && crate::time::from_proto_duration(start.first_workflow_task_backoff.as_ref())
            > crate::time::Duration::ZERO
}

fn follows_cron_completion(
    info: &WorkflowExecutionInfo,
    close: &HistoryEvent,
    next: &WorkflowExecutionStartedEventAttributes,
) -> bool {
    let policy_matches = if info.has_retry_policy {
        matching_retry_policy(info, next)
    } else {
        next.retry_policy.is_none()
    };
    cron_start(next)
        && next.cron_schedule == info.cron_schedule
        && policy_matches
        && next.continued_execution_run_id == info.original_execution_run_id
        && next.continued_failure.is_none()
        && WorkflowExecutionCompletedEventAttributes::of(close)
            .is_ok_and(|completed| completed.result == next.last_completion_result)
}

fn direct_workflow_continuation(
    close: &WorkflowExecutionContinuedAsNewEventAttributes,
    start: &WorkflowExecutionStartedEventAttributes,
) -> bool {
    start.initiator() == ContinueAsNewInitiator::Workflow
        && start.attempt == 1
        && start.continued_execution_run_id == start.first_execution_run_id
        && !start.continued_execution_run_id.is_empty()
        && start.parent_workflow_execution.is_none()
        && start.retry_policy.is_none()
        && start.cron_schedule.is_empty()
        && start.continued_failure.is_none()
        && close.failure.is_none()
        && close.new_execution_run_id == start.original_execution_run_id
        && close.input == start.input
        && close.workflow_type == start.workflow_type
        && close.task_queue == start.task_queue
}

fn valid_successor(
    start: &WorkflowExecutionStartedEventAttributes,
    info: &WorkflowExecutionInfo,
    run: &str,
) -> bool {
    let previous = &start.continued_execution_run_id;
    if uuid::Uuid::parse_str(previous).is_err()
        || previous == run
        || previous == &info.new_execution_run_id
        || start.attempt != info.attempt
    {
        return false;
    }
    match start.initiator() {
        ContinueAsNewInitiator::Retry => start.attempt >= 2 && start.continued_failure.is_some(),
        ContinueAsNewInitiator::Workflow => start.attempt == 1,
        ContinueAsNewInitiator::CronSchedule => cron_start(start),
        _ => false,
    }
}

// When the terminal snapshot arrives first, prove the missing middle link
// without installing another run or publishing any of its update pointers.
async fn predecessor_events(
    remote: &dyn temporal_client::AdminClient,
    info: &WorkflowExecutionInfo,
    previous: &str,
    version: i64,
) -> Result<Vec<Vec<Stored<HistoryEvent>>>> {
    let invalid = || Error::invalid_argument("invalid remote predecessor");
    let mut request = GetWorkflowExecutionRawHistoryV2Request {
        namespace_id: info.namespace_id.clone(),
        execution: Some(WorkflowExecution {
            workflow_id: info.workflow_id.clone(),
            run_id: previous.to_owned(),
        }),
        start_event_version: version,
        maximum_page_size: 16,
        ..Default::default()
    };
    let mut history = None;
    let mut batches = Vec::new();
    let mut count = 0;
    // Up to four accepts, four completions and two tasks, plus a final empty page.
    for page_index in 0..=16 {
        let page = remote
            .get_workflow_execution_raw_history_v2(tonic::Request::new(request.clone()))
            .await
            .map_err(|status| {
                // The incoming run exists. Its predecessor may not be readable yet.
                if status.code() == tonic::Code::NotFound {
                    ServiceError::unavailable("predecessor history not yet available")
                } else {
                    ServiceError::from(status)
                }
            })?
            .into_inner();
        let branch = page.version_history.ok_or_else(invalid)?;
        if let Some(saved) = &history {
            if saved != &branch {
                return Err(invalid());
            }
        } else {
            let tree = temporal_persistence::manager::history_branch::parse_history_branch(
                &branch.branch_token,
            )?;
            if tree.tree_id != previous
                || !tree.ancestors.is_empty()
                || branch.items.len() != 1
                || branch.items[0].version != version
                || !(5..=16).contains(&branch.items[0].event_id)
            {
                return Err(invalid());
            }
            history = Some(branch);
        }
        for blob in page.history_batches {
            let batch = deserialize_stored_events(&blob.try_into()?)?;
            for event in &batch {
                if count >= 16 || event.version != version || event.event_id != count + 1 {
                    return Err(invalid());
                }
                count += 1;
            }
            batches.push(batch);
        }
        if page.next_page_token.is_empty() {
            break;
        }
        if page_index == 16 {
            return Err(invalid());
        }
        request.next_page_token = page.next_page_token;
    }
    if count != history.ok_or_else(invalid)?.items[0].event_id {
        return Err(invalid());
    }
    Ok(batches)
}

// A third attempt can arrive before either failed run. Read the missing
// second attempt without creating it or advancing the current pointer.
async fn retry_middle_start(
    remote: &dyn temporal_client::AdminClient,
    info: &WorkflowExecutionInfo,
    tail: &WorkflowExecutionStartedEventAttributes,
    version: i64,
) -> Result<WorkflowExecutionStartedEventAttributes> {
    let invalid = || Error::invalid_argument("invalid remote retry middle");
    let id = &tail.continued_execution_run_id;
    let batches = predecessor_events(remote, info, id, version).await?;
    let mut phase = RootBatch::Start;
    for batch in &batches {
        phase = phase.validate(
            batch,
            WorkflowExecutionStatus::Failed,
            5,
            &tail.original_execution_run_id,
        )?;
    }
    let first = batches
        .first()
        .and_then(|b| b.first())
        .ok_or_else(invalid)?;
    let last = batches.last().and_then(|b| b.last()).ok_or_else(invalid)?;
    let start = WorkflowExecutionStartedEventAttributes::of(first)?;
    let close = WorkflowExecutionFailedEventAttributes::of(last)?;
    if phase != RootBatch::Closed
        || last.event_id != 5
        || start.workflow_id != info.workflow_id
        || start.original_execution_run_id != *id
        || start.first_execution_run_id != info.first_execution_run_id
        || start.continued_execution_run_id != info.first_execution_run_id
        || start.parent_workflow_execution.is_some()
        || !start.cron_schedule.is_empty()
        || start.attempt != 2
        || start.initiator() != ContinueAsNewInitiator::Retry
        || start.retry_policy != tail.retry_policy
        || start.first_workflow_task_backoff != info.retry_initial_interval
        || close.retry_state() != RetryState::InProgress
        || close.failure != tail.continued_failure
        || !application_failure(close.failure.as_ref())
        || !is_retryable(
            close.failure.as_ref(),
            &info.retry_non_retryable_error_types,
        )
    {
        return Err(invalid());
    }
    Ok(start.clone())
}

async fn verify_activity_head(
    remote: &dyn temporal_client::AdminClient,
    info: &WorkflowExecutionInfo,
    tail: &WorkflowExecutionStartedEventAttributes,
    version: i64,
) -> Result<()> {
    let previous = &tail.continued_execution_run_id;
    let batches = predecessor_events(remote, info, previous, version).await?;
    validate_activity_head(&batches, info, tail)
}

fn validate_activity_head(
    batches: &[Vec<Stored<HistoryEvent>>],
    info: &WorkflowExecutionInfo,
    tail: &WorkflowExecutionStartedEventAttributes,
) -> Result<()> {
    let invalid = || Error::invalid_argument("invalid remote activity predecessor");
    let previous = &tail.continued_execution_run_id;
    let (terminal, prior) = batches.split_last().ok_or_else(invalid)?;
    let first = prior.first().and_then(|b| b.first()).ok_or_else(invalid)?;
    let last = terminal.last().ok_or_else(invalid)?;
    let start = WorkflowExecutionStartedEventAttributes::of(first)?;
    if start.workflow_id != info.workflow_id
        || *previous != info.first_execution_run_id
        || start.original_execution_run_id != *previous
        || start.first_execution_run_id != *previous
        || !start.continued_execution_run_id.is_empty()
        || start.parent_workflow_execution.is_some()
        || start.attempt != 1
        || start.initiator() != ContinueAsNewInitiator::Unspecified
        || start.continued_failure.is_some()
        || !start.cron_schedule.is_empty()
        || start.retry_policy != tail.retry_policy
    {
        return Err(invalid());
    }
    // Reuse local replay for the entire activity prefix. Only the terminal
    // task differs between a propagated retry and a workflow continuation.
    let mut phase = RootBatch::Start;
    let mut count = 0;
    let mut outstanding = std::collections::BTreeMap::new();
    let mut previous_event = None;
    for batch in prior {
        phase = phase.completed_activity(
            batch,
            previous_event,
            last.event_id,
            &mut count,
            &mut outstanding,
        )?;
        previous_event = batch.last();
    }
    if phase != RootBatch::TaskCompletion || count != 1 || !outstanding.is_empty() {
        return Err(invalid());
    }
    let closed = match tail.initiator() {
        ContinueAsNewInitiator::Retry => {
            let close = WorkflowExecutionFailedEventAttributes::of(last)?;
            if close.failure != tail.continued_failure {
                return Err(invalid());
            }
            RootBatch::propagated_activity(
                prior,
                terminal,
                last.event_id,
                &tail.original_execution_run_id,
            )?
        }
        ContinueAsNewInitiator::Workflow => {
            let close = WorkflowExecutionContinuedAsNewEventAttributes::of(last)?;
            if !direct_workflow_continuation(close, tail)
                || prior.iter().flatten().any(|event| {
                    event.event_type() == EventType::WorkflowExecutionSignaled
                })
            {
                return Err(invalid());
            }
            phase.validate(
                terminal,
                WorkflowExecutionStatus::ContinuedAsNew,
                last.event_id,
                &tail.original_execution_run_id,
            )?
        }
        _ => return Err(invalid()),
    };
    if closed != RootBatch::Closed {
        return Err(invalid());
    }
    Ok(())
}

async fn verify_update_middle(
    remote: &dyn temporal_client::AdminClient,
    info: &WorkflowExecutionInfo,
    previous: &str,
    version: i64,
) -> Result<()> {
    let invalid = || Error::invalid_argument("invalid remote update predecessor");
    let batches = predecessor_events(remote, info, previous, version).await?;
    let events: Vec<_> = batches.into_iter().flatten().collect();
    let first = events.first().ok_or_else(invalid)?;
    let last = events.last().ok_or_else(invalid)?;
    let start = WorkflowExecutionStartedEventAttributes::get(first).ok_or_else(invalid)?;
    let close = WorkflowExecutionContinuedAsNewEventAttributes::get(last).ok_or_else(invalid)?;
    if first.event_type() != EventType::WorkflowExecutionStarted
        || last.event_type() != EventType::WorkflowExecutionContinuedAsNew
        || start.attempt != 1
        || start.root_workflow_execution.is_some()
        || start.continued_failure.is_some()
        || start.workflow_id != info.workflow_id
        || start.original_execution_run_id != previous
        || start.first_execution_run_id != info.first_execution_run_id
        || start.continued_execution_run_id != info.first_execution_run_id
        || start.initiator() != ContinueAsNewInitiator::Workflow
        || start.parent_workflow_execution.is_some()
        || start.retry_policy.is_some()
        || !start.cron_schedule.is_empty()
        || close.new_execution_run_id != info.original_execution_run_id
    {
        return Err(invalid());
    }
    Ok(())
}

async fn newer_snapshot_owner(
    shard: &dyn ShardContext,
    info: &WorkflowExecutionInfo,
    version: i64,
    namespace_version: i64,
) -> Result<bool> {
    let mut key = WorkflowKeyRequest {
        shard_id: shard.shard_id(),
        namespace_id: info.namespace_id.clone(),
        workflow_id: info.workflow_id.clone(),
        run_id: String::new(),
        archetype_id: workflow_archetype_id(),
    };
    key.run_id = match shard.get_current_execution(key.clone()).await {
        Ok(owner) => owner.run_id,
        Err(error) if is_not_found(&error) => return Ok(false),
        Err(error) => return Err(error),
    };
    let record = shard.get_workflow_execution(key).await?;
    let owner = &record.state.execution_info;
    let branch = current(owner)?;
    let owner_version = version_history::last_item(branch)?.version;
    let execution = &record.state.execution_state;
    let running = execution.state() == State::Running
        && execution.status() == WorkflowExecutionStatus::Running
        && owner_version == namespace_version
        && owner.new_execution_run_id.is_empty();
    if (execution.state() != State::Completed && !running)
        || owner.base_execution_info.is_some()
        || branch.items.len() != 1
        || owner_version > namespace_version
        || info.last_running_clock <= 0
        || (version, info.last_running_clock) >= (owner_version, owner.last_running_clock)
    {
        return Err(Error::NotPorted("unsupported competing snapshot owner"));
    }
    Ok(true)
}

// Retain timing evidence across raw pages without cloning activity inputs.
struct ActivityDeadlines {
    scheduled: prost_types::Timestamp,
    heartbeat: crate::time::Duration,
    limit: crate::time::Duration,
    budget: crate::time::Duration,
}

// Delayed standalone closes can span several task cycles. Track
// links across source batches, including page boundaries, without changing
// the batches handed to mutable-state replay.
#[derive(Default)]
struct TerminalReplay {
    parallel_timeout_seen: bool,
    requested: bool,
    timers: i64,
    activities: i64,
    pending: usize,
    results: std::collections::BTreeMap<i64, (Option<RetryPolicy>, bool)>,
    deadlines: std::collections::BTreeMap<i64, ActivityDeadlines>,
}

impl TerminalReplay {
    fn parallel_timeout(&mut self, start: &HistoryEvent, end: &HistoryEvent) -> Result<()> {
        use crate::time::{Duration, add, from_proto_timestamp};
        use crate::workflow::retry::{next_backoff, requested_delay};

        let invalid = || Error::invalid_argument("invalid parallel activity timeout");
        let picked = ActivityTaskStartedEventAttributes::of(start)?;
        let result = ActivityTaskTimedOutEventAttributes::of(end)?;
        let id = picked.scheduled_event_id;
        let (policy, _) = self.results.remove(&id).ok_or_else(invalid)?;
        let policy = policy.ok_or_else(invalid)?;
        let times = self.deadlines.remove(&id).ok_or_else(invalid)?;
        let failure = result.failure.as_ref().ok_or_else(invalid)?;
        let prior = failure.cause.as_deref();
        let Some(FailureInfo::TimeoutFailureInfo(timeout)) = failure.failure_info.as_ref() else {
            return Err(invalid());
        };
        if result.scheduled_event_id != id
            || result.started_event_id != start.event_id
            || result.retry_state() != RetryState::MaximumAttemptsReached
            || picked.attempt < 1
            || picked.attempt != policy.maximum_attempts
            || picked.last_failure.as_ref() != prior
            || (picked.attempt == 1) != prior.is_none()
            || !is_retryable(Some(failure), &policy.non_retryable_error_types)
            || times.limit <= Duration::ZERO
            || times.budget <= Duration::ZERO
        {
            return Err(invalid());
        }
        let scheduled = from_proto_timestamp(Some(&times.scheduled));
        let started = from_proto_timestamp(Some(start.event_time.as_ref().ok_or_else(invalid)?));
        let ended = from_proto_timestamp(Some(end.event_time.as_ref().ok_or_else(invalid)?));
        let expires = add(scheduled, times.budget);
        if started < scheduled || ended >= expires {
            return Err(invalid());
        }
        // Transient earlier attempts are absent. Only the immediately
        // preceding failure and its backoff give a reliable lower bound.
        if let Some(prior) = prior {
            if prior.cause.is_some() || !is_retryable(Some(prior), &policy.non_retryable_error_types) {
                return Err(invalid());
            }
            let prior_end = match prior.failure_info.as_ref() {
                Some(FailureInfo::ApplicationFailureInfo(_)) => scheduled,
                Some(FailureInfo::TimeoutFailureInfo(info))
                    if info.last_heartbeat_details.is_none() => match info.timeout_type() {
                    TimeoutType::StartToClose => add(scheduled, times.limit),
                    TimeoutType::Heartbeat if times.heartbeat > Duration::ZERO => {
                        add(scheduled, times.heartbeat)
                    }
                    _ => return Err(invalid()),
                },
                _ => return Err(invalid()),
            };
            let delay = match requested_delay(Some(prior)) {
                Some(delay) => delay,
                None => next_backoff(prior_end, picked.attempt - 1, &policy, Some(expires), None)
                    .map_err(|_| invalid())?,
            };
            if delay <= Duration::ZERO || started < add(prior_end, delay) {
                return Err(invalid());
            }
        }
        match timeout.timeout_type() {
            TimeoutType::Heartbeat
                if times.heartbeat > Duration::ZERO
                    && ended >= add(started, times.heartbeat)
                    && ended < add(started, times.limit)
                    && timeout
                        .last_heartbeat_details
                        .as_ref()
                        .is_none_or(|d| !d.payloads.is_empty()) =>
            {
                Ok(())
            }
            TimeoutType::StartToClose
                if ended >= add(started, times.limit) && timeout.last_heartbeat_details.is_none() =>
            {
                Ok(())
            }
            _ => Err(invalid()),
        }
    }

    // Go flushes transient starts ahead of results. A second timeout can
    // also arrive in a later batch while the first task remains scheduled.
    fn timeout_batch(
        &mut self,
        events: &[Stored<HistoryEvent>],
        pending: Option<i64>,
    ) -> Result<RootBatch> {
        let invalid = || Error::invalid_argument("invalid parallel timeout batch");
        let (events, task) = match (events, pending) {
            ([body @ .., next], None) if next.event_type() == EventType::WorkflowTaskScheduled => {
                WorkflowTaskScheduledEventAttributes::of(next)?;
                (body, next.event_id)
            }
            (body, Some(task)) => (body, task),
            _ => return Err(invalid()),
        };
        let mut starts = std::collections::BTreeMap::new();
        let mut resolving = false;
        for event in events {
            let id = match event.event_type() {
                EventType::ActivityTaskStarted if !resolving => {
                    let id = ActivityTaskStartedEventAttributes::of(event)?.scheduled_event_id;
                    if !self.results.contains_key(&id) || starts.insert(id, event).is_some() {
                        return Err(invalid());
                    }
                    continue;
                }
                EventType::ActivityTaskTimedOut => {
                    ActivityTaskTimedOutEventAttributes::of(event)?.scheduled_event_id
                }
                EventType::ActivityTaskCompleted => {
                    ActivityTaskCompletedEventAttributes::of(event)?.scheduled_event_id
                }
                _ => return Err(invalid()),
            };
            resolving = true;
            let start = starts.remove(&id).ok_or_else(invalid)?;
            if event.event_type() == EventType::ActivityTaskTimedOut {
                self.parallel_timeout(start, event)?;
                self.parallel_timeout_seen = true;
            } else {
                RootBatch::parallel_result(start, event, &mut self.results)?;
            }
        }
        if !resolving || !starts.is_empty() {
            return Err(invalid());
        }
        Ok(if self.results.is_empty() {
            RootBatch::InputReceived(task)
        } else {
            RootBatch::Parallel(Some(task))
        })
    }

    // Earlier transient starts disappear on retry. Only the final claimed
    // attempt has a start in history. An unclaimed retry expires without one.
    fn terminal_timeout(
        schedule: &HistoryEvent,
        start: Option<&HistoryEvent>,
        end: &HistoryEvent,
    ) -> Result<()> {
        use crate::time::{Duration, add, from_proto_duration, from_proto_timestamp};
        use crate::workflow::retry::next_backoff;

        let invalid = || Error::invalid_argument("invalid delayed activity timeout");
        let attrs = ActivityTaskScheduledEventAttributes::of(schedule)?;
        let policy = attrs.retry_policy.as_ref().ok_or_else(invalid)?;
        let result = ActivityTaskTimedOutEventAttributes::of(end)?;
        let failure = result.failure.as_ref().ok_or_else(invalid)?;
        let prior = failure.cause.as_deref().ok_or_else(invalid)?;
        let timeout = |failure: &Failure| match failure.failure_info.as_ref() {
            Some(FailureInfo::TimeoutFailureInfo(info)) if info.last_heartbeat_details.is_none() => {
                Ok(info.timeout_type())
            }
            _ => Err(invalid()),
        };
        let time = |event: &HistoryEvent| {
            event
                .event_time
                .as_ref()
                .map(|t| from_proto_timestamp(Some(t)))
                .ok_or_else(invalid)
        };
        let scheduled = time(schedule)?;
        let ended = time(end)?;
        let limit = from_proto_duration(attrs.start_to_close_timeout.as_ref());
        let budget = from_proto_duration(attrs.schedule_to_close_timeout.as_ref());
        let expires = add(scheduled, budget);
        if result.scheduled_event_id != schedule.event_id
            || result.started_event_id != start.map_or(0, |event| event.event_id)
            || limit <= Duration::ZERO
            || budget <= Duration::ZERO
            || timeout(prior)? != TimeoutType::StartToClose
            || prior.cause.is_some()
            || !is_retryable(Some(prior), &policy.non_retryable_error_types)
        {
            return Err(invalid());
        }
        let first = add(scheduled, limit);
        let delay = next_backoff(first, 1, policy, Some(expires), None).map_err(|_| invalid())?;
        if delay <= Duration::ZERO {
            return Err(invalid());
        }
        let kind = timeout(failure)?;
        let Some(start) = start else {
            if kind != TimeoutType::ScheduleToClose
                || result.retry_state() != RetryState::Timeout
                || ended < expires
            {
                return Err(invalid());
            }
            return Ok(());
        };
        let picked = ActivityTaskStartedEventAttributes::of(start)?;
        let started = time(start)?;
        if picked.scheduled_event_id != schedule.event_id
            || picked.attempt < 2
            || (policy.maximum_attempts > 0 && picked.attempt > policy.maximum_attempts)
            || picked.last_failure.as_ref() != Some(prior)
            || started < add(first, delay)
            || ended < add(started, limit)
            || ended >= expires
        {
            return Err(invalid());
        }
        match (kind, result.retry_state()) {
            (TimeoutType::StartToClose, RetryState::MaximumAttemptsReached)
                if picked.attempt == policy.maximum_attempts =>
            {
                Ok(())
            }
            (TimeoutType::ScheduleToClose, RetryState::Timeout) => {
                let next = next_backoff(ended, picked.attempt, policy, None, None)
                    .map_err(|_| invalid())?;
                if add(ended, next) <= expires {
                    return Err(invalid());
                }
                Ok(())
            }
            _ => Err(invalid()),
        }
    }

    // Go records worker failures before computing the retry. The timeout
    // executor calls RetryActivity directly and leaves completion time unset.
    fn check_backoff(
        row: &temporal_proto::temporal::server::api::persistence::v1::ActivityInfo,
        schedule: &HistoryEvent,
        info: &WorkflowExecutionInfo,
    ) -> Result<()> {
        use crate::time::{Duration, add, from_proto_duration, from_proto_timestamp};
        use crate::workflow::retry::{next_backoff, requested_delay};

        let invalid = || Error::invalid_argument("invalid cancellation retry evidence");
        let attrs = ActivityTaskScheduledEventAttributes::of(schedule)?;
        let policy = attrs.retry_policy.as_ref().ok_or_else(invalid)?;
        let timestamp = |time: Option<prost_types::Timestamp>| {
            time.as_ref()
                .map(|value| from_proto_timestamp(Some(value)))
                .ok_or_else(invalid)
        };
        let first = timestamp(schedule.event_time)?;
        let close = timestamp(info.close_time)?;
        let due = timestamp(row.scheduled_time)?;
        let failure = row.retry_last_failure.as_ref().ok_or_else(invalid)?;
        let heartbeat = match (
            row.last_heartbeat_update_time.as_ref(),
            &row.last_heartbeat_details,
        ) {
            (Some(time), Some(_)) => from_proto_timestamp(Some(time)),
            (None, None) => first,
            _ => return Err(invalid()),
        };
        let earliest = match failure.failure_info.as_ref() {
            Some(FailureInfo::ApplicationFailureInfo(_)) => {
                timestamp(row.last_attempt_complete_time)?
            }
            Some(FailureInfo::TimeoutFailureInfo(timeout))
                if timeout.timeout_type() == TimeoutType::StartToClose
                    && timeout.last_heartbeat_details.is_none()
                    && row.attempt == 2
                    && row.last_attempt_complete_time.is_none() =>
            {
                let limit = from_proto_duration(attrs.start_to_close_timeout.as_ref());
                if limit <= Duration::ZERO {
                    return Err(invalid());
                }
                add(first, limit)
            }
            _ => return Err(invalid()),
        };
        let delay = match requested_delay(Some(failure)) {
            Some(delay) => delay,
            None => next_backoff(earliest, row.attempt - 1, policy, None, None)
                .map_err(|_| invalid())?,
        };
        if !is_retryable(Some(failure), &policy.non_retryable_error_types)
            || delay <= Duration::ZERO
            || heartbeat < first
            || heartbeat > earliest
            || due <= close
            || due < add(earliest, delay)
            || due > add(close, delay)
            || row.retry_expiration_time.as_ref().is_some_and(|expiration| {
                due > from_proto_timestamp(Some(expiration))
            })
        {
            return Err(invalid());
        }
        Ok(())
    }

    // The transient start of a retry-enabled activity is not in history.
    // Require heartbeat evidence for a live start and failure evidence
    // with a bounded deadline for a cleared retry. The rebuilt row must
    // also match the full snapshot before persistence.
    fn pending_activity(
        row: &temporal_proto::temporal::server::api::persistence::v1::ActivityInfo,
        schedule: &HistoryEvent,
        batch_id: i64,
        closing: bool,
        info: &WorkflowExecutionInfo,
    ) -> Result<()> {
        let invalid = || Error::invalid_argument("invalid pending cancellation activity");
        if row.scheduled_event_id != schedule.event_id
            || row.scheduled_event_batch_id != batch_id
            || row.version != schedule.version
            || row.cancel_requested
            || row.last_update_versioned_transition.is_some()
        {
            return Err(invalid());
        }
        if row.attempt > 1 && row.started_event_id == 0 {
            use crate::workflow::activity::timer_task_status::SCHEDULE_TO_CLOSE;
            let first = schedule.event_time.ok_or_else(invalid)?;
            if closing
                || !row.has_retry_policy
                || (row.retry_maximum_attempts != 0 && row.attempt > row.retry_maximum_attempts)
                || row.first_scheduled_time != Some(first)
                || row.start_version != crate::constants::EMPTY_VERSION
                || row.started_time.is_some()
                || row.started_clock.is_some()
                || !row.request_id.is_empty()
                || row.timer_task_status & !SCHEDULE_TO_CLOSE != 0
                || row.started_identity.is_empty()
                || row.retry_last_worker_identity != row.started_identity
                || (row.stamp != 0 && row.stamp != row.attempt - 1)
            {
                return Err(invalid());
            }
            return Self::check_backoff(row, schedule, info);
        }
        if row.attempt != 1
            || row.retry_last_failure.is_some()
            || row.last_attempt_complete_time.is_some()
            || row.stamp != 0
        {
            return Err(invalid());
        }
        if row.started_event_id == 0 {
            if (closing && row.timer_task_status != 0)
                || row.timer_task_status & !6 != 0
                || row.started_time.is_some()
                || row.started_clock.is_some()
                || !row.request_id.is_empty()
                || row.last_heartbeat_update_time.is_some()
                || row.last_heartbeat_details.is_some()
            {
                return Err(invalid());
            }
            return Ok(());
        }
        let scheduled = row.scheduled_time.ok_or_else(invalid)?;
        let started = row.started_time.ok_or_else(invalid)?;
        let heartbeat = row.last_heartbeat_update_time.ok_or_else(invalid)?;
        let close = info.close_time.ok_or_else(invalid)?;
        if closing
            || row.started_event_id != crate::constants::TRANSIENT_EVENT_ID
            || !row.has_retry_policy
            || row.start_version != schedule.version
            || row.first_scheduled_time != Some(scheduled)
            || schedule.event_time != Some(scheduled)
            || row.timer_task_status & !7 != 0
            || row.started_identity.is_empty()
            || row.retry_last_worker_identity != row.started_identity
            || !uuid::Uuid::parse_str(&row.request_id).is_ok_and(|id| !id.is_nil())
            || row.last_heartbeat_details.is_none()
            || ![scheduled, started, heartbeat, close]
                .is_sorted_by_key(|time| (time.seconds, time.nanos))
        {
            return Err(invalid());
        }
        Ok(())
    }

    fn advance(
        &mut self,
        phase: RootBatch,
        batch: &[Stored<HistoryEvent>],
        previous: Option<&Stored<HistoryEvent>>,
        snapshot: &WorkflowMutableState,
        status: WorkflowExecutionStatus,
    ) -> Result<RootBatch> {
        use RootBatch::*;
        let invalid = || Error::invalid_argument("invalid delayed terminal history");
        let last = snapshot.next_event_id - 1;
        match (phase, batch) {
            (TaskStart | InputReceived(_), [request])
                if request.event_type() == EventType::WorkflowExecutionCancelRequested =>
            {
                RootBatch::cancel_request(request)?;
                if self.requested {
                    return Err(invalid());
                }
                self.requested = true;
                Ok(InputReceived(match phase {
                    InputReceived(id) => id,
                    _ => request.event_id - 1,
                }))
            }
            (TaskCompletion | InputCompletion(_) | ParallelTask(_), [done, commands @ .., end])
                if done.event_type() == EventType::WorkflowTaskCompleted =>
            {
                let closing = matches!(
                    end.event_type(),
                    EventType::WorkflowExecutionCanceled
                        | EventType::WorkflowExecutionCompleted
                        | EventType::WorkflowExecutionFailed
                );
                let (work, flush) = if let ParallelTask(task) = phase {
                    InputCompletion(task).check_completion(done)?;
                    if end.event_type() != EventType::WorkflowTaskScheduled {
                        return Err(invalid());
                    }
                    let split = commands
                        .iter()
                        .position(|e| e.event_type() == EventType::ActivityTaskStarted)
                        .ok_or_else(invalid)?;
                    let (work, results) = commands.split_at(split);
                    if !work.iter().all(|e| {
                        matches!(
                            e.event_type(),
                            EventType::TimerStarted | EventType::ActivityTaskScheduled
                        )
                    }) || results
                        .iter()
                        .any(|e| e.event_type() == EventType::WorkflowExecutionSignaled)
                    {
                        return Err(invalid());
                    }
                    (work, Some(results))
                } else {
                    phase.check_completion(done)?;
                    self.deadlines.clear();
                    (if closing { commands } else { &batch[1..] }, None)
                };
                if !closing
                    && work.first().is_some_and(|e| {
                        e.event_type() == EventType::WorkflowExecutionCancelRequested
                    })
                {
                    // A cancellation buffered behind a running workflow task.
                    let [request, schedule] = work else {
                        return Err(invalid());
                    };
                    if self.requested
                        || request.event_type() != EventType::WorkflowExecutionCancelRequested
                        || schedule.event_type() != EventType::WorkflowTaskScheduled
                    {
                        return Err(invalid());
                    }
                    RootBatch::cancel_request(request)?;
                    WorkflowTaskScheduledEventAttributes::of(schedule)?;
                    self.requested = true;
                    return Ok(TaskStart);
                }
                let mut names = std::collections::HashSet::new();
                for event in work {
                    match event.event_type() {
                        EventType::WorkflowTaskScheduled
                            if !closing
                                && event.event_id == end.event_id
                                && self.results.is_empty() =>
                        {
                            WorkflowTaskScheduledEventAttributes::of(event)?;
                            return Ok(TaskStart);
                        }
                        EventType::TimerStarted => {
                            let timer = TimerStartedEventAttributes::of(event)?;
                            if timer.workflow_task_completed_event_id != done.event_id
                                || timer.timer_id.is_empty()
                                || event.event_time.is_none()
                                || crate::time::from_proto_duration(
                                    timer.start_to_fire_timeout.as_ref(),
                                ) <= crate::time::Duration::ZERO
                            {
                                return Err(invalid());
                            }
                            self.timers += 1;
                            if !closing
                                && flush.is_none()
                                && work.len() == 1
                                && !snapshot.timer_infos.contains_key(&timer.timer_id)
                            {
                                return Ok(TimerFire);
                            }
                            if snapshot.timer_infos.get(&timer.timer_id).is_none_or(|row| {
                                row.started_event_id != event.event_id
                                    || row.version != event.version
                            }) {
                                return Err(invalid());
                            }
                            self.pending += 1;
                        }
                        EventType::ActivityTaskScheduled => {
                            RootBatch::check_activity_schedule(event, done.event_id)?;
                            self.activities += 1;
                            let attrs = ActivityTaskScheduledEventAttributes::of(event)?;
                            if !names.insert(&attrs.activity_id) {
                                return Err(invalid());
                            }
                            if let Some(row) = snapshot.activity_infos.get(&event.event_id) {
                                let info = snapshot.execution_info.as_ref().ok_or_else(invalid)?;
                                if flush.is_some() && (row.attempt != 1 || row.started_event_id != 0) {
                                    return Err(invalid());
                                }
                                Self::pending_activity(row, event, done.event_id, closing, info)?;
                                self.pending += 1;
                            } else if closing || flush.is_some() {
                                return Err(invalid());
                            } else if work.len() == 1 {
                                return Ok(ActivityStart(event.event_id));
                            } else {
                                let heartbeat = attrs.heartbeat_timeout.as_ref().is_some_and(|d| {
                                    d.seconds > 0 || (d.seconds == 0 && d.nanos > 0)
                                });
                                self.results.insert(
                                    event.event_id,
                                    (attrs.retry_policy.clone(), heartbeat),
                                );
                                if let Some(scheduled) = event.event_time {
                                    use crate::time::from_proto_duration;
                                    self.deadlines.insert(
                                        event.event_id,
                                        ActivityDeadlines {
                                            scheduled,
                                            heartbeat: from_proto_duration(
                                                attrs.heartbeat_timeout.as_ref(),
                                            ),
                                            limit: from_proto_duration(
                                                attrs.start_to_close_timeout.as_ref(),
                                            ),
                                            budget: from_proto_duration(
                                                attrs.schedule_to_close_timeout.as_ref(),
                                            ),
                                        },
                                    );
                                }
                            }
                        }
                        _ => return Err(invalid()),
                    }
                }
                if let Some(results) = flush {
                    if results
                        .iter()
                        .any(|e| e.event_type() == EventType::ActivityTaskTimedOut)
                    {
                        return self.timeout_batch(&batch[1 + work.len()..], None);
                    }
                    let mut completed = 0;
                    return RootBatch::parallel_flush(results, end, &mut completed, &mut self.results);
                }
                if !closing && !self.results.is_empty() {
                    return Ok(Parallel(None));
                }
                let info = snapshot.execution_info.as_ref().ok_or_else(invalid)?;
                if !closing
                    || !self.results.is_empty()
                    || end.event_id != last
                    || self.requested != info.cancel_requested
                    || self.activities != info.activity_count
                    || self.timers != info.user_timer_count
                    || self.pending != snapshot.activity_infos.len() + snapshot.timer_infos.len()
                {
                    return Err(invalid());
                }
                if status == WorkflowExecutionStatus::Canceled {
                    let close = WorkflowExecutionCanceledEventAttributes::of(end)?;
                    if end.event_type() != EventType::WorkflowExecutionCanceled
                        || close.workflow_task_completed_event_id != done.event_id
                    {
                        return Err(invalid());
                    }
                } else {
                    if self.requested || !self.parallel_timeout_seen || !commands.is_empty()
                        || phase.validate(batch, status, last, "")? != Closed
                    {
                        return Err(invalid());
                    }
                    if status == WorkflowExecutionStatus::Failed {
                        let close = WorkflowExecutionFailedEventAttributes::of(end)?;
                        if close.retry_state() != RetryState::RetryPolicyNotSet || close.failure.is_none() {
                            return Err(invalid());
                        }
                    }
                }
                Ok(if self.pending == 0 {
                    Closed
                } else {
                    PendingClosed
                })
            }
            (TimerFire, [fire, schedule])
                if fire.event_type() == EventType::TimerFired
                    && schedule.event_type() == EventType::WorkflowTaskScheduled =>
            {
                let prior = previous.ok_or_else(invalid)?;
                let timer = TimerStartedEventAttributes::of(prior)?;
                let fired = TimerFiredEventAttributes::of(fire)?;
                if fired.started_event_id != prior.event_id || fired.timer_id != timer.timer_id {
                    return Err(invalid());
                }
                WorkflowTaskScheduledEventAttributes::of(schedule)?;
                Ok(TaskStart)
            }
            (ActivityStart(id), [starts @ .., end, next])
                if end.event_type() == EventType::ActivityTaskTimedOut
                    && next.event_type() == EventType::WorkflowTaskScheduled =>
            {
                let schedule = previous
                    .filter(|event| event.event_id == id)
                    .ok_or_else(invalid)?;
                let start = match starts {
                    [] => None,
                    [event] if event.event_type() == EventType::ActivityTaskStarted => {
                        Some(&**event)
                    }
                    _ => return Err(invalid()),
                };
                Self::terminal_timeout(schedule, start, end)?;
                WorkflowTaskScheduledEventAttributes::of(next)?;
                Ok(InputReceived(next.event_id))
            }
            (Parallel(pending), _)
                if batch
                    .iter()
                    .any(|e| e.event_type() == EventType::ActivityTaskTimedOut) =>
            {
                self.timeout_batch(batch, pending)
            }
            // A pending workflow task can start before all results arrive.
            // Reuse the schedule map through the task and its buffered flush.
            (ActivityStart(_) | ActivityCompletion(_, _) | Parallel(_) | ParallelTask(_), _)
                if !batch
                    .iter()
                    .any(|event| event.event_type() == EventType::WorkflowExecutionSignaled) =>
            {
                let mut completed = 0;
                phase.completed_activity(batch, previous, last, &mut completed, &mut self.results)
            }
            (Start, [_, _]) | (TaskStart | InputReceived(_), [_])
                if batch.last().is_some_and(|e| {
                    matches!(
                        e.event_type(),
                        EventType::WorkflowTaskScheduled | EventType::WorkflowTaskStarted
                    )
                }) =>
            {
                phase.validate(batch, status, last, "")
            }
            _ => Err(invalid()),
        }
    }
}

impl WorkflowApi {
    pub(super) async fn backfill_snapshot(
        &self,
        mut lease: Lease,
        source: String,
        snapshot: WorkflowMutableState,
        fork: bool,
        forced: bool,
    ) -> Result<api::ReplicateWorkflowStateResponse> {
        let info = snapshot.execution_info.as_ref().expect("validated");
        let execution = snapshot.execution_state.as_ref().expect("validated");
        let history = current(info)?.clone();
        let last = version_history::last_item(&history)?;
        let successor = info.first_execution_run_id != execution.run_id;
        let linked = !info.new_execution_run_id.is_empty();
        if !info.successor_run_id.is_empty() && info.successor_run_id != info.new_execution_run_id {
            return Err(Error::NotPorted("unsupported snapshot successor identity"));
        }
        let status = execution.status();
        let timeout_root = status == WorkflowExecutionStatus::TimedOut && !successor;
        let timed_out = status == WorkflowExecutionStatus::TimedOut;
        let expired = timed_out && !linked && execution_expired(info);
        let timed_attempt = status == WorkflowExecutionStatus::TimedOut && info.has_retry_policy;
        let listed = timed_attempt
            && info.cron_schedule.is_empty()
            && !retry_start_to_close(&info.retry_non_retryable_error_types);
        if listed && (linked || info.attempt != 1) {
            return Err(Error::invalid_argument("invalid listed timeout retry"));
        }
        let non_retryable = listed && !expired;
        let attempts_left =
            info.retry_maximum_attempts == 0 || info.retry_maximum_attempts > info.attempt;
        let cutoff = timed_attempt && !linked && !expired && !listed && attempts_left;
        let deadline_timeout = expired || cutoff;
        let exhausted = timed_attempt
            && !linked
            && info.attempt >= 2
            && info.attempt == info.retry_maximum_attempts;
        let timeout_retry = timed_attempt && linked && attempts_left;
        let cron_close = matches!(
            status,
            WorkflowExecutionStatus::Completed | WorkflowExecutionStatus::Failed
        );
        let child = !info.parent_workflow_id.is_empty();
        let cron_cancel = child
            && !info.cron_schedule.is_empty()
            && (info.attempt == 1 || (info.has_retry_policy && info.attempt > 1))
            && successor
            && !linked
            && info.cancel_requested
            && status == WorkflowExecutionStatus::Canceled
            && matches!(last.event_id, 6 | 9);
        let outgoing_cron = !info.cron_schedule.is_empty()
            && !info.has_retry_policy
            && info.signal_external_count == 1
            && last.event_id == 6;
        let activity = !snapshot.activity_infos.is_empty();
        let timers = !snapshot.timer_infos.is_empty();
        let pending_child = !snapshot.child_execution_infos.is_empty();
        let pending_work = activity || timers || pending_child;
        let timer_policy = timers
            && info.has_retry_policy
            && !info.cron_schedule.is_empty()
            && (info.retry_maximum_attempts == 0 || info.retry_maximum_attempts > 1);
        let work_cron = pending_work
            && !info.cron_schedule.is_empty()
            && (!info.has_retry_policy || timer_policy)
            && ((timed_out && last.event_id == 6) || (!timed_out && last.event_id == 9));
        let pending_cron = outgoing_cron || work_cron;
        let cron_task = cron_cancel
            || ((last.event_id == 5 || pending_cron)
                && ((linked && cron_close)
                    || (!linked && successor && status == WorkflowExecutionStatus::Canceled)));
        let cron_timer = timed_out && linked && (matches!(last.event_id, 3 | 5) || pending_cron);
        let scheduled = !info.cron_schedule.is_empty();
        let combined = scheduled && info.has_retry_policy;
        let retry_attempt = combined && successor && info.attempt > 1;
        let cron = scheduled && (info.attempt == 1 || retry_attempt) && (cron_task || cron_timer);
        let limit = info.retry_maximum_attempts;
        if combined && (!cron || limit < 0 || (limit > 0 && info.attempt > limit)) {
            return Err(Error::NotPorted("unsupported cron retry policy"));
        }
        let cron_timeout = cron && cron_timer;
        let linked_status = cron
            || timeout_retry
            || matches!(
                status,
                WorkflowExecutionStatus::Failed | WorkflowExecutionStatus::ContinuedAsNew
            );
        let chain = linked || successor || status == WorkflowExecutionStatus::ContinuedAsNew;
        let standalone_timeout = timeout_root
            && !linked
            && (!info.has_retry_policy || deadline_timeout || non_retryable);
        let workflow_tail = successor
            && !linked
            && matches!(
                status,
                WorkflowExecutionStatus::Failed
                    | WorkflowExecutionStatus::Canceled
                    | WorkflowExecutionStatus::Terminated
                    | WorkflowExecutionStatus::TimedOut
            );
        if (chain || standalone_timeout)
            && (fork
                || (!linked
                    && !standalone_timeout
                    && !workflow_tail
                    && status != WorkflowExecutionStatus::Completed)
                || !info.transition_history.is_empty()
                || execution.first_execution_run_id != info.first_execution_run_id
                || info.original_execution_run_id != execution.run_id
                || uuid::Uuid::parse_str(&info.first_execution_run_id).is_err()
                || (linked
                    && (uuid::Uuid::parse_str(&info.new_execution_run_id).is_err()
                        || info.new_execution_run_id == execution.run_id
                        || info.new_execution_run_id == info.first_execution_run_id
                        || !linked_status)))
        {
            return Err(Error::NotPorted("unsupported snapshot successor chain"));
        }
        let timeout_close = timeout_retry
            || cron_timeout
            || non_retryable
            || deadline_timeout
            || exhausted
            || standalone_timeout
            || (workflow_tail && !info.has_retry_policy);
        let child_retry = child
            && !scheduled
            && !fork
            && info.has_retry_policy
            && info.attempt > 0
            && (limit == 0 || info.attempt <= limit)
            && successor == (info.attempt > 1);
        let retry_cancel = child_retry && successor && info.cancel_requested;
        let outgoing_retry = info.signal_external_count != 0 && info.has_retry_policy;
        let outgoing_timeout = info.signal_external_count != 0 && timed_out;
        let mixed_signal = snapshot.activity_infos.len() == 1
            && snapshot.timer_infos.len() == 1
            && (info.signal_external_count != 0 || !snapshot.signal_infos.is_empty())
            && last.event_id == 8
            && status == WorkflowExecutionStatus::Completed
            && !chain
            && !scheduled
            && !info.has_retry_policy;
        let outgoing = if info.signal_external_count != 0 || !snapshot.signal_infos.is_empty() {
            let continued = linked && status == WorkflowExecutionStatus::ContinuedAsNew;
            let completed = !linked && status == WorkflowExecutionStatus::Completed;
            let valid_run = if scheduled {
                outgoing_cron && cron && !info.cancel_requested
            } else if outgoing_timeout {
                last.event_id == 6
                    && before_execution_deadline(info)
                    && ((!info.has_retry_policy && !chain && info.attempt == 1)
                        || (limit > 1
                            && info.attempt > 0
                            && successor == (info.attempt > 1)
                            && (timeout_retry || exhausted)))
            } else if outgoing_retry {
                (limit == 0 || limit > 1)
                    && info.attempt > 0
                    && (limit == 0 || info.attempt <= limit)
                    && successor == (info.attempt > 1)
                    && ((linked && status == WorkflowExecutionStatus::Failed && attempts_left)
                        || (completed && successor))
            } else {
                !info.has_retry_policy && info.attempt == 1 && (continued || completed)
            };
            if fork
                || (chain && last.event_id != 6)
                || child
                || !valid_run
                || info.cancel_requested
                || info.signal_count != 0
                || !snapshot.signal_requested_ids.is_empty()
                || (!mixed_signal && !matches!(last.event_id, 6 | 12 | 17))
            {
                return Err(Error::NotPorted("unsupported outgoing signal snapshot"));
            }
            let invalid = || Error::invalid_argument("invalid outgoing signal evidence");
            let (batch, total, end) = match last.event_id {
                6 | 8 => (4, 1, 6),
                12 => (9, 3, 12),
                17 => (14, 4, 17),
                _ => return Err(invalid()),
            };
            let mut ids = std::collections::HashSet::new();
            for event in batch + 1..end {
                let signal = snapshot.signal_infos.get(&event).ok_or_else(invalid)?;
                let id = uuid::Uuid::parse_str(&signal.request_id).map_err(|_| invalid())?;
                if signal.initiated_event_id != event
                    || signal.initiated_event_batch_id != batch
                    || signal.version != last.version
                    || signal.last_update_versioned_transition.is_some()
                    || id.is_nil()
                    || !ids.insert(id)
                {
                    return Err(invalid());
                }
            }
            if info.signal_external_count != total || snapshot.signal_infos.len() != ids.len() {
                return Err(invalid());
            }
            Some(&snapshot.signal_infos)
        } else {
            None
        };
        let mixed_work = timers && activity;
        let shard = self.shard()?;
        let services = shard.services();
        let namespace = services.namespaces.by_id(&info.namespace_id).await?;
        // Resolved activities leave no pending rows. The activity counter
        // selects candidates even when the workflow never used a timer.
        let terminal_status = matches!(
            status,
            WorkflowExecutionStatus::Completed | WorkflowExecutionStatus::Failed
        );
        let drained_work = terminal_status && !pending_work && info.activity_count > 1;
        let delayed_work = forced
            && (status == WorkflowExecutionStatus::Canceled
                || (terminal_status
                    && (activity || drained_work)
                    && !timers
                    && !info.cancel_requested
                    && info.activity_count > snapshot.activity_infos.len() as i64))
            && !fork
            && !chain
            && !child
            && !pending_child
            && !scheduled
            && !info.has_retry_policy
            && info.attempt == 1
            && outgoing.is_none()
            && info.signal_count == 0
            && snapshot.signal_requested_ids.is_empty()
            && info.child_execution_count == 0
            && info.update_count == 0
            && info.update_infos.is_empty()
            && namespace.active_cluster_name() == services.clusters.current_cluster_name()
            && namespace.immediately_follows_version(last.version);
        if mixed_work && (chain || scheduled || info.has_retry_policy) {
            return Err(Error::NotPorted("unsupported linked mixed pending work"));
        }
        let terminated_parent =
            status == WorkflowExecutionStatus::Terminated && matches!(last.event_id, 8 | 10);
        let started_child = pending_child && (terminated_parent || last.event_id == 10);
        if pending_child {
            if fork
                || chain
                || child
                || scheduled
                || info.has_retry_policy
                || info.cancel_requested
                || info.attempt != 1
                || info.signal_count != 0
                || !snapshot.signal_requested_ids.is_empty()
                || outgoing.is_some()
                || activity
                || timers
                || info.activity_count != 0
                || info.user_timer_count != 0
                || (!terminated_parent && status != WorkflowExecutionStatus::Completed)
                || (!started_child && last.event_id != 6)
            {
                return Err(Error::NotPorted("unsupported pending child snapshot"));
            }
            let invalid = || Error::invalid_argument("invalid child initiation");
            let row = snapshot.child_execution_infos.get(&5).ok_or_else(invalid)?;
            if snapshot.child_execution_infos.len() != 1
                || info.child_execution_count != 1
                || info.root_workflow_id != info.workflow_id
                || info.root_run_id != execution.run_id
                || !info.parent_run_id.is_empty()
                || !info.parent_namespace_id.is_empty()
                || row.initiated_event_id != 5
                || row.initiated_event_batch_id != 4
                || row.version != last.version
                || row.clock.is_some()
                || row.namespace_id != info.namespace_id
                || row.started_workflow_id.is_empty()
                || row.started_workflow_id == info.workflow_id
                || row.workflow_type_name.is_empty()
                || !matches!(
                    row.parent_close_policy(),
                    ParentClosePolicy::Terminate
                        | ParentClosePolicy::RequestCancel
                        | ParentClosePolicy::Abandon
                )
            {
                return Err(invalid());
            }
            if started_child {
                if row.started_event_id != 6
                    || row.started_run_id == execution.run_id
                    || !uuid::Uuid::parse_str(&row.started_run_id).is_ok_and(|id| !id.is_nil())
                {
                    return Err(invalid());
                }
            } else if row.started_event_id != 0 || !row.started_run_id.is_empty() {
                return Err(invalid());
            }
        }
        let schedule_count = snapshot.activity_infos.len()
            + snapshot.timer_infos.len()
            + snapshot.child_execution_infos.len();
        let first_schedule = if mixed_signal { 6 } else { 5 };
        let pending_close_id = schedule_count as i64 + first_schedule;
        let mixed_timers = timers
            && !activity
            && status == WorkflowExecutionStatus::Completed
            && info.user_timer_count.checked_add(10) == Some(last.event_id);
        let terminated_work = pending_work && status == WorkflowExecutionStatus::Terminated;
        let work_chain = pending_work
            && !info.has_retry_policy
            && last.event_id == 9
            && ((linked && status == WorkflowExecutionStatus::ContinuedAsNew)
                || (successor && !linked && status == WorkflowExecutionStatus::Completed));
        let work_timeout = pending_work && timed_out;
        let work_retry = pending_work
            && !scheduled
            && info.has_retry_policy
            && limit > 1
            && (1..=limit).contains(&info.attempt)
            && successor == (info.attempt > 1)
            && if work_timeout {
                last.event_id == 6
                    && before_execution_deadline(info)
                    && (timeout_retry || exhausted)
            } else {
                last.event_id == 9
                    && ((linked && status == WorkflowExecutionStatus::Failed && attempts_left)
                        || (!linked && successor && status == WorkflowExecutionStatus::Completed))
            };
        if timers && !delayed_work {
            let linked_timer = work_chain || work_retry || work_cron;
            if fork
                || (chain && !linked_timer)
                || child
                || (scheduled && !(work_cron && cron))
                || info.has_retry_policy != (work_retry || timer_policy)
                || (!info.has_retry_policy && info.attempt != 1)
                || info.cancel_requested
                || info.signal_count != 0
                || !snapshot.signal_requested_ids.is_empty()
                || (outgoing.is_some() && !mixed_signal)
                || (!activity && info.activity_count != 0)
                || (!linked_timer
                    && !terminated_work
                    && status != WorkflowExecutionStatus::Completed)
            {
                return Err(Error::NotPorted("unsupported pending timer snapshot"));
            }
            let count = snapshot.timer_infos.len() as i64;
            let ended = if mixed_timers { 2 } else { 0 };
            let wrong_close = if linked_timer {
                count != 1
            } else {
                !mixed_timers && last.event_id != pending_close_id
            };
            if count + ended != info.user_timer_count || wrong_close {
                return Err(Error::invalid_argument("invalid pending timer count"));
            }
        }
        let cancel_activity = activity
            && !timers
            && status == WorkflowExecutionStatus::Completed
            && last.event_id == 10;
        let pending_retry = outgoing_retry || work_retry;
        let pending_timeout = outgoing_timeout || work_timeout;
        let recurring_task = (work_retry || work_cron) && !timed_out;
        let second_task = cancel_activity || work_chain || recurring_task;
        let require_started = second_task || work_timeout;
        if activity && !delayed_work {
            if fork
                || (chain && !work_chain && !work_retry && !work_cron)
                || (work_timeout && !work_retry && !work_cron)
                || child
                || (scheduled && !(work_cron && cron))
                || info.has_retry_policy != work_retry
                || info.cancel_requested
                || (!work_retry && info.attempt != 1)
                || info.signal_count != 0
                || (outgoing.is_some() && !mixed_signal)
                || !snapshot.signal_requested_ids.is_empty()
                || (!terminated_work
                    && !require_started
                    && (status != WorkflowExecutionStatus::Completed
                        || (!mixed_work && last.event_id != 6)))
            {
                return Err(Error::NotPorted("unsupported pending activity snapshot"));
            }
            let invalid = || Error::invalid_argument("invalid pending activity evidence");
            let count = snapshot.activity_infos.len() as i64;
            if info.activity_count != count
                || (second_task && count != 1)
                || (!second_task && last.event_id != pending_close_id)
            {
                return Err(invalid());
            }
            let mut ids = std::collections::HashSet::new();
            for (&id, pending) in &snapshot.activity_infos {
                if !(first_schedule..pending_close_id).contains(&id) {
                    return Err(invalid());
                }
                let queued = terminated_work
                    && count > 1
                    && pending.attempt == 1
                    && pending.started_event_id == 0;
                let transient = pending.started_event_id == crate::constants::TRANSIENT_EVENT_ID;
                if (require_started && !transient)
                    || (cancel_activity && pending.cancel_request_id != 9)
                {
                    return Err(invalid());
                }
                if (terminated_work || require_started) && !queued {
                    let first = pending.first_scheduled_time.ok_or_else(invalid)?;
                    let scheduled = pending.scheduled_time.ok_or_else(invalid)?;
                    let heartbeat = pending.last_heartbeat_update_time.ok_or_else(invalid)?;
                    let close = info.close_time.ok_or_else(invalid)?;
                    let failure = pending.retry_last_failure.as_ref();
                    let previous = pending.last_attempt_complete_time;
                    let completed = previous.unwrap_or(first);
                    if pending.started_event_id == 0 {
                        use crate::workflow::activity::timer_task_status::SCHEDULE_TO_CLOSE;
                        if pending.attempt <= 1
                            || pending.start_version != crate::constants::EMPTY_VERSION
                            || pending.started_time.is_some()
                            || pending.started_clock.is_some()
                            || !pending.request_id.is_empty()
                            || pending.timer_task_status & !SCHEDULE_TO_CLOSE != 0
                            || pending.retry_last_worker_identity != pending.started_identity
                            || ![first, heartbeat, completed, close, scheduled]
                                .is_sorted_by_key(|time| (time.seconds, time.nanos))
                            || scheduled == close
                        {
                            return Err(invalid());
                        }
                    } else {
                        let started = pending.started_time.ok_or_else(invalid)?;
                        if pending.started_event_id != crate::constants::TRANSIENT_EVENT_ID
                            || pending.start_version != last.version
                            || !uuid::Uuid::parse_str(&pending.request_id)
                                .is_ok_and(|id| !id.is_nil())
                            || pending.timer_task_status & !7 != 0
                            || ![first, completed, scheduled, started, heartbeat, close]
                                .is_sorted_by_key(|time| (time.seconds, time.nanos))
                        {
                            return Err(invalid());
                        }
                    }
                    if !pending.has_retry_policy
                        || !(1..=pending.retry_maximum_attempts).contains(&pending.attempt)
                        || pending.started_identity.is_empty()
                        || pending.last_heartbeat_details.is_none()
                        || pending.retry_last_worker_identity.is_empty()
                        || (pending.attempt == 1
                            && (scheduled != first
                                || failure.is_some()
                                || previous.is_some()
                                || pending.stamp != 0))
                        || (pending.attempt > 1
                            && (scheduled == first
                                || !application_failure(failure)
                                || !is_retryable(
                                    failure,
                                    &pending.retry_non_retryable_error_types,
                                )
                                || previous.is_none()
                                || pending.stamp != 0 && pending.stamp != pending.attempt - 1))
                    {
                        return Err(invalid());
                    }
                } else if pending.attempt != 1
                    || pending.started_event_id != 0
                    || (!queued && pending.timer_task_status != 0)
                    || pending.timer_task_status & !6 != 0
                {
                    return Err(invalid());
                }
                if pending.scheduled_event_id != id
                    || !ids.insert(&pending.activity_id)
                    || pending.scheduled_event_batch_id != 4
                    || pending.version != last.version
                    || pending.cancel_requested != cancel_activity
                    || pending.activity_id.is_empty()
                    || pending.task_queue.is_empty()
                    || pending.last_update_versioned_transition.is_some()
                {
                    return Err(invalid());
                }
            }
        }
        let signaled = !fork
            && ((linked && status == WorkflowExecutionStatus::ContinuedAsNew)
                || (!linked && cron_close))
            && !child
            && !scheduled
            && !info.has_retry_policy
            && !info.cancel_requested
            && info.attempt == 1
            && info.signal_count > 0
            && last.event_id > info.signal_count
            && last.event_id - info.signal_count >= 5
            && (last.event_id - info.signal_count) % 3 == 2;
        let cancellation = (delayed_work && status == WorkflowExecutionStatus::Canceled)
            || (status == WorkflowExecutionStatus::Canceled
                && !fork
                && !linked
                && (!scheduled || cron_cancel)
                && (cron_cancel || retry_cancel || (!info.has_retry_policy && info.attempt == 1))
                && matches!(last.event_id, 5 | 6 | 9)
                && info.cancel_requested == (last.event_id != 5));
        let update = !info.update_infos.is_empty() || info.update_count != 0;
        let continued_update =
            update && linked && status == WorkflowExecutionStatus::ContinuedAsNew;
        let update_successor = update && successor;
        if update {
            if fork
                || (linked && !continued_update)
                || scheduled
                || child
                || pending_work
                || outgoing.is_some()
                || info.has_retry_policy
                || info.attempt != 1
                || info.cancel_requested
                || info.signal_count != 0
                || info.activity_count != 0
                || info.user_timer_count != 0
                || info.child_execution_count != 0
                || !snapshot.signal_requested_ids.is_empty()
                || (!continued_update && status != WorkflowExecutionStatus::Completed)
            {
                return Err(Error::NotPorted("unsupported update snapshot"));
            }
            // One task has one acceptance and at most one completion per ID.
            // A second task adds a schedule, start and completion.
            let count = info.update_infos.len() as i64;
            let split = (8 + count..=8 + 2 * count).contains(&last.event_id);
            if !(1..=4).contains(&count)
                || (!split && !(5 + count..=5 + 2 * count).contains(&last.event_id))
                || info.update_infos.len() != info.update_count as usize
                || info.root_workflow_id != info.workflow_id
                || info.root_run_id != execution.run_id
                || !info.parent_run_id.is_empty()
                || !info.parent_namespace_id.is_empty()
            {
                return Err(Error::invalid_argument("invalid snapshot update evidence"));
            }
        }
        let propagated = status == WorkflowExecutionStatus::Failed
            && info.activity_count == 1
            && info.signal_count == 0
            && snapshot.signal_requested_ids.is_empty();
        let retry_head = propagated && linked && info.has_retry_policy && attempts_left;
        let successor_task = successor
            && !child
            && !scheduled
            && !pending_work
            && !update
            && outgoing.is_none()
            && !info.cancel_requested
            && info.activity_count == 0
            && info.signal_count == 0
            && snapshot.signal_requested_ids.is_empty()
            && info.user_timer_count == 0
            && info.child_execution_count == 0
            && last.event_id == 5;
        let retry_task = successor_task && info.has_retry_policy;
        let retry_end = retry_task
            && !linked
            && status == WorkflowExecutionStatus::Completed
            && (info.attempt == 2 || (info.attempt == 3 && limit == 3));
        let retry_middle = retry_task
            && linked
            && status == WorkflowExecutionStatus::Failed
            && info.attempt == 2
            && limit == 3;
        let promoted = forced
            && !fork
            && namespace.active_cluster_name() == services.clusters.current_cluster_name()
            && namespace.immediately_follows_version(last.version);
        let continuation = promoted
            && linked
            && status == WorkflowExecutionStatus::ContinuedAsNew
            && info.activity_count == 1
            && info.signal_count == 0
            && snapshot.signal_requested_ids.is_empty();
        let continued_end = promoted
            && successor_task
            && !linked
            && !info.has_retry_policy
            && info.attempt == 1
            && status == WorkflowExecutionStatus::Completed;
        let completed_activities = (status == WorkflowExecutionStatus::Completed
            || propagated
            || continuation)
            && info.activity_count > 0
            && !pending_work
            && !fork
            && !child
            && !successor
            && (!linked || retry_head || continuation)
            && !scheduled
            && !update
            && (!info.has_retry_policy || retry_head)
            && info.attempt == 1
            && !info.cancel_requested
            && info.signal_count >= 0
            && info.user_timer_count == 0
            && info.child_execution_count == 0
            && outgoing.is_none();
        match execution.status() {
            _ if update || completed_activities || (delayed_work && drained_work) => {}
            _ if signaled || outgoing.is_some() || pending_work => {}
            WorkflowExecutionStatus::Terminated if !successor && last.event_id == 3 => {}
            WorkflowExecutionStatus::Terminated
                if !fork
                    && !scheduled
                    && !info.has_retry_policy
                    && info.attempt == 1
                    && (matches!(last.event_id, 3 | 5) || (successor && last.event_id == 2)) => {}
            WorkflowExecutionStatus::TimedOut if last.event_id == 3 && timeout_close => {}
            WorkflowExecutionStatus::TimedOut
                if last.event_id == 5 && timeout_close && (cron_timeout || !scheduled) => {}
            WorkflowExecutionStatus::Canceled if cancellation => {}
            WorkflowExecutionStatus::Canceled
                if workflow_tail && last.event_id >= 5 && last.event_id % 3 == 2 => {}
            WorkflowExecutionStatus::Completed
            | WorkflowExecutionStatus::Failed
            | WorkflowExecutionStatus::ContinuedAsNew
                if !fork && last.event_id >= 5 && last.event_id % 3 == 2 => {}
            _ => return Err(Error::NotPorted("unsupported remote snapshot close")),
        }
        let branch = temporal_persistence::manager::history_branch::parse_history_branch(
            &history.branch_token,
        )?;
        if namespace.is_global() && namespace.failover_version() < last.version {
            return Err(Error::unavailable(
                "snapshot namespace version not yet observed",
            ));
        }
        let parent_close = child && cancellation && info.cancel_requested;
        let recurring_child = child
            && cron
            && linked
            && (cron_close || cron_timeout)
            && !info.cancel_requested
            && last.version == namespace.failover_version();
        let retrying_child = child_retry
            && linked
            && !info.cancel_requested
            && attempts_left
            && ((status == WorkflowExecutionStatus::Failed && last.event_id == 5)
                || (timeout_retry && matches!(last.event_id, 3 | 5)))
            && last.version == namespace.failover_version();
        let failed_child = retrying_child && !timeout_retry;
        let continued_child = child
            && status == WorkflowExecutionStatus::ContinuedAsNew
            && linked
            && !info.cancel_requested
            && !scheduled
            && !info.has_retry_policy
            && info.attempt == 1
            && last.event_id == 5
            && last.version == namespace.failover_version();
        let linked_child = continued_child || retrying_child || recurring_child;
        // A plain terminal workflow task can also fail or cancel its run.
        // Keep linked runs and outstanding work on their own ancestry paths.
        let plain_terminal = delayed_work
            || (!successor
                && !linked
                && !scheduled
                && !info.has_retry_policy
                && info.attempt == 1
                && !pending_work
                && !update
                && outgoing.is_none()
                && info.signal_count == 0
                && info.activity_count == 0
                && info.user_timer_count == 0
                && info.child_execution_count == 0
                && status == WorkflowExecutionStatus::Failed
                && !info.cancel_requested
                && last.event_id == 5);
        // A LOW snapshot may be the first delivery of a closed root after
        // promotion. Never use this exception to replace a current owner.
        let delayed_root = promoted
            && (!linked || ((retry_head || continuation) && completed_activities) || retry_middle)
            && !child
            && (!successor || retry_end || retry_middle || continued_end)
            && (completed_activities
                || plain_terminal
                || retry_end
                || retry_middle
                || matches!(
                    (status, last.event_id),
                    (WorkflowExecutionStatus::Terminated, 3)
                        | (WorkflowExecutionStatus::Completed, 5)
                ));
        if !namespace.is_global()
            || (namespace.active_cluster_name() != source && !delayed_root)
            || services.clusters.current_cluster_name() == source
            || !namespace.cluster_names().iter().any(|name| name == &source)
            || !namespace
                .cluster_names()
                .iter()
                .any(|name| name == services.clusters.current_cluster_name())
            || (!delayed_root
                && last.version != namespace.failover_version()
                && (!linked || successor))
            || services
                .clusters
                .cluster_name_for_failover_version(true, last.version)
                != source
            || branch.tree_id != execution.run_id
            || !branch.ancestors.is_empty()
            || (child && !parent_close && !linked_child)
            || info.base_execution_info.is_some()
            || info.time_skipping_info.is_some()
            || !info.sub_state_machines_by_type.is_empty()
            || !snapshot.buffered_events.is_empty()
            || !snapshot.request_cancel_infos.is_empty()
            || snapshot.chasm_nodes.keys().any(|path| !path.is_empty())
            || last.event_id.checked_add(1) != Some(snapshot.next_event_id)
            || history.items.len() != if fork { 2 } else { 1 }
        {
            return Err(Error::NotPorted(
                "unsupported remote snapshot shape or ownership",
            ));
        }
        let mut gap_owner = None;
        if delayed_root {
            let key = WorkflowKeyRequest {
                shard_id: shard.shard_id(),
                namespace_id: info.namespace_id.clone(),
                workflow_id: info.workflow_id.clone(),
                run_id: String::new(),
                archetype_id: workflow_archetype_id(),
            };
            match shard.get_current_execution(key.clone()).await {
                Err(error) if is_not_found(&error) && !retry_middle => {}
                Err(error) => return Err(error),
                Ok(owner)
                    if retry_head
                        || ((retry_middle || continuation) && owner.run_id == info.new_execution_run_id) =>
                {
                    let gap = owner.run_id != info.new_execution_run_id;
                    let record = shard
                        .get_workflow_execution(WorkflowKeyRequest {
                            run_id: owner.run_id,
                            ..key
                        })
                        .await?;
                    let tail = &record.state.execution_info;
                    let attempt = if continuation {
                        1
                    } else if gap || retry_middle {
                        3
                    } else {
                        2
                    };
                    if record.state.execution_state.status() != WorkflowExecutionStatus::Completed
                        || record.state.execution_state.state() != State::Completed
                        || tail.first_execution_run_id != info.first_execution_run_id
                        || tail.attempt != attempt
                        || (continuation && (tail.has_retry_policy || !tail.cron_schedule.is_empty()))
                        || (gap && limit != 3)
                        || !tail.new_execution_run_id.is_empty()
                        || tail.base_execution_info.is_some()
                    {
                        return Err(Error::invalid_argument("invalid delayed activity owner"));
                    }
                    if gap {
                        let state = MutableState::from_record(
                            shard.clone(),
                            (self.settings)(&info.namespace_id),
                            namespace.clone(),
                            record.state,
                            record.db_record_version,
                        )?;
                        let first = crate::engine::updates::loader(shard.as_ref())
                            .start_event(&state)
                            .await?;
                        let tail = WorkflowExecutionStartedEventAttributes::of(&first)?;
                        if tail.continued_execution_run_id != info.new_execution_run_id
                            || tail.attempt != 3
                            || tail.initiator() != ContinueAsNewInitiator::Retry
                            || tail.parent_workflow_execution.is_some()
                            || !tail.cron_schedule.is_empty()
                            || tail.first_workflow_task_backoff != info.retry_initial_interval
                        {
                            return Err(Error::invalid_argument("invalid retry gap owner"));
                        }
                        gap_owner = Some(tail.clone());
                    }
                }
                Ok(_) => return Err(Error::NotPorted("delayed snapshot with current owner")),
            }
        }
        let local = if fork {
            let old = lease.state().expect("loaded");
            old.check_backfill_root()?;
            let local = current(old.execution_info())?.clone();
            if old.execution_state().status() != WorkflowExecutionStatus::Terminated
                || old.next_event_id() != 4
                || local.items.len() != 1
                || local.items[0].event_id != 3
                || history.items[0].event_id != 2
                || local.items[0].version != history.items[0].version
                || last.version <= local.items[0].version
                || info.transition_history.len() != 1
                || info.transition_history[0].namespace_failover_version != last.version
                || info.transition_history[0].transition_count <= 0
                || !old.execution_info().sub_state_machines_by_type.is_empty()
                || !old.execution_info().parent_workflow_id.is_empty()
                || !old.execution_info().new_execution_run_id.is_empty()
                || old.execution_info().base_execution_info.is_some()
            {
                return Err(Error::NotPorted("unsupported remote snapshot fork"));
            }
            Some(local)
        } else {
            None
        };
        let remote = self
            .replication_clients
            .as_ref()
            .ok_or(Error::NotPorted("workflow snapshot replication client"))?
            .admin(&source)?;
        let mut request = GetWorkflowExecutionRawHistoryV2Request {
            namespace_id: info.namespace_id.clone(),
            execution: Some(WorkflowExecution {
                workflow_id: info.workflow_id.clone(),
                run_id: execution.run_id.clone(),
            }),
            end_event_id: snapshot.next_event_id,
            end_event_version: last.version,
            maximum_page_size: 32,
            ..Default::default()
        };
        let mut batches: Vec<Vec<Stored<HistoryEvent>>> = Vec::new();
        let mut completed_count = 0;
        let mut terminal_replay = TerminalReplay::default();
        // A timer-free completion can also be an ordinary activity history.
        // Resolve that overlap from the events after reading all raw pages.
        let ambiguous_completion = delayed_work && completed_activities;
        let mut outstanding = std::collections::BTreeMap::new();
        let mut expected = 1;
        let mut phase = if child && !successor && !recurring_child {
            RootBatch::ChildStart
        } else {
            RootBatch::Start
        };
        loop {
            let page = remote
                .get_workflow_execution_raw_history_v2(tonic::Request::new(request.clone()))
                .await
                .map_err(ServiceError::from)?
                .into_inner();
            if page.version_history.as_ref() != Some(&history)
                || (page.history_batches.is_empty() && !page.next_page_token.is_empty())
            {
                return Err(Error::unavailable("snapshot history changed or incomplete"));
            }
            for blob in page.history_batches {
                let batch = deserialize_stored_events(&blob.try_into()?)?;
                for event in &batch {
                    if event.event_id != expected
                        || expected > last.event_id
                        || event.version != version_history::event_version(&history, expected)?
                    {
                        return Err(Error::unavailable("unexpected snapshot event sequence"));
                    }
                    expected += 1;
                }
                if ambiguous_completion {
                    batches.push(batch);
                    continue;
                }
                phase = if delayed_work {
                    terminal_replay.advance(
                        phase,
                        &batch,
                        batches.last().and_then(|prior| prior.last()),
                        &snapshot,
                        status,
                    )?
                } else if completed_activities
                    && propagated
                    && phase == RootBatch::TaskCompletion
                    && batch
                        .last()
                        .is_some_and(|event| event.event_id == last.event_id)
                {
                    RootBatch::propagated_activity(
                        &batches,
                        &batch,
                        last.event_id,
                        &info.new_execution_run_id,
                    )?
                } else if continuation && completed_activities && expected > last.event_id {
                    phase.validate(&batch, status, last.event_id, &info.new_execution_run_id)?
                } else if completed_activities {
                    phase.completed_activity(
                        &batch,
                        batches.last().and_then(|prior| prior.last()),
                        last.event_id,
                        &mut completed_count,
                        &mut outstanding,
                    )?
                } else if update && phase == RootBatch::TaskCompletion {
                    RootBatch::closed_update(&batch, &batches, last.event_id, info)?
                } else if update_successor
                    && phase == RootBatch::DelayedSchedule
                    && batch.len() == 2
                    && batch[0].event_id == 2
                    && batch[0].event_type() == EventType::WorkflowTaskScheduled
                    && batch[1].event_type() == EventType::WorkflowTaskStarted
                {
                    // A committed speculative task persists schedule and start together.
                    // Validate both links without changing the stored batch boundary.
                    phase
                        .validate(&batch[..1], status, last.event_id, "")?
                        .validate(&batch[1..], status, last.event_id, "")?
                } else if phase == RootBatch::ChildStarted {
                    let invalid = || Error::invalid_argument("invalid child start batch");
                    let [started, schedule] = batch.as_slice() else {
                        return Err(invalid());
                    };
                    let attrs = ChildWorkflowExecutionStartedEventAttributes::of(started)?;
                    let run = attrs.workflow_execution.as_ref().ok_or_else(invalid)?;
                    let row = snapshot.child_execution_infos.get(&5).ok_or_else(invalid)?;
                    let kind = attrs.workflow_type.as_ref().ok_or_else(invalid)?;
                    if started.event_type() != EventType::ChildWorkflowExecutionStarted
                        || schedule.event_type() != EventType::WorkflowTaskScheduled
                        || started.event_id != row.started_event_id
                        || attrs.initiated_event_id != row.initiated_event_id
                        || attrs.namespace_id != row.namespace_id
                        || attrs.namespace != row.namespace
                        || kind.name != row.workflow_type_name
                        || run.workflow_id != row.started_workflow_id
                        || run.run_id != row.started_run_id
                    {
                        return Err(invalid());
                    }
                    WorkflowTaskScheduledEventAttributes::of(schedule)?;
                    if terminated_parent && last.event_id == 8 {
                        RootBatch::PendingTermination
                    } else {
                        RootBatch::WorkTaskStart
                    }
                } else if phase == RootBatch::TimerFire {
                    let invalid = || Error::invalid_argument("invalid timer fire batch");
                    let [fire, schedule] = batch.as_slice() else {
                        return Err(invalid());
                    };
                    if fire.event_type() != EventType::TimerFired
                        || schedule.event_type() != EventType::WorkflowTaskScheduled
                    {
                        return Err(invalid());
                    }
                    TimerFiredEventAttributes::of(fire)?;
                    WorkflowTaskScheduledEventAttributes::of(schedule)?;
                    RootBatch::WorkTaskStart
                } else if phase == RootBatch::TimerCompletion {
                    let invalid = || Error::invalid_argument("invalid timer cancellation");
                    let [done, cancel, close] = batch.as_slice() else {
                        return Err(invalid());
                    };
                    let request = TimerCanceledEventAttributes::of(cancel)?;
                    let end = WorkflowExecutionCompletedEventAttributes::of(close)?;
                    if done.event_type() != EventType::WorkflowTaskCompleted
                        || cancel.event_type() != EventType::TimerCanceled
                        || request.workflow_task_completed_event_id != done.event_id
                        || close.event_type() != EventType::WorkflowExecutionCompleted
                        || end.workflow_task_completed_event_id != done.event_id
                        || !end.new_execution_run_id.is_empty()
                    {
                        return Err(invalid());
                    }
                    phase.check_completion(done)?;
                    RootBatch::PendingClosed
                } else if phase == RootBatch::WorkTaskStart {
                    let next = RootBatch::TaskStart.validate(&batch, status, last.event_id, "")?;
                    if next != RootBatch::TaskCompletion {
                        return Err(Error::invalid_argument("expected second task start"));
                    }
                    if started_child && terminated_parent {
                        RootBatch::ForceClose(7)
                    } else if mixed_timers {
                        RootBatch::TimerCompletion
                    } else {
                        RootBatch::WorkTaskCompletion
                    }
                } else if phase == RootBatch::WorkTaskCompletion && !cancel_activity {
                    let next = RootBatch::TaskCompletion.validate(
                        &batch,
                        status,
                        last.event_id,
                        &info.new_execution_run_id,
                    )?;
                    if timer_policy {
                        next
                    } else {
                        let failed = status == WorkflowExecutionStatus::Failed;
                        let want = if work_cron && failed {
                            RootBatch::CronFailure
                        } else {
                            RootBatch::Closed
                        };
                        if next != want {
                            return Err(Error::invalid_argument("expected pending work close"));
                        }
                        RootBatch::PendingClosed
                    }
                } else if phase == RootBatch::WorkTaskCompletion {
                    let invalid = || Error::invalid_argument("invalid activity cancellation");
                    let [done, cancel, close] = batch.as_slice() else {
                        return Err(invalid());
                    };
                    let request = ActivityTaskCancelRequestedEventAttributes::of(cancel)?;
                    let end = WorkflowExecutionCompletedEventAttributes::of(close)?;
                    if done.event_id != 8
                        || done.event_type() != EventType::WorkflowTaskCompleted
                        || cancel.event_type() != EventType::ActivityTaskCancelRequested
                        || request.scheduled_event_id != 5
                        || request.workflow_task_completed_event_id != done.event_id
                        || close.event_type() != EventType::WorkflowExecutionCompleted
                        || end.workflow_task_completed_event_id != done.event_id
                        || !end.new_execution_run_id.is_empty()
                    {
                        return Err(invalid());
                    }
                    phase.check_completion(done)?;
                    RootBatch::PendingClosed
                } else if phase == RootBatch::ForceClose(7) {
                    phase.validate(&batch, status, last.event_id, "")?;
                    RootBatch::PendingClosed
                } else if phase == RootBatch::PendingTermination {
                    RootBatch::Termination.validate(&batch, status, last.event_id, "")?;
                    RootBatch::PendingClosed
                } else if pending_work && phase == RootBatch::TaskCompletion {
                    let invalid = || Error::invalid_argument("invalid pending work batch");
                    let [done, rest @ ..] = batch.as_slice() else {
                        return Err(invalid());
                    };
                    let completed = done.event_type() == EventType::WorkflowTaskCompleted;
                    if done.event_id != 4 || !completed {
                        return Err(invalid());
                    }
                    phase.check_completion(done)?;
                    let rest = if mixed_signal {
                        let (signal, schedules) = rest.split_first().ok_or_else(invalid)?;
                        RootBatch::outgoing_signal(done, signal, info, namespace.name())?;
                        schedules
                    } else {
                        rest
                    };
                    let count = schedule_count + if mixed_timers { 2 } else { 0 };
                    let (schedules, tail) = rest.split_at_checked(count).ok_or_else(invalid)?;
                    let mut timer_ids = std::collections::HashSet::new();
                    for schedule in schedules {
                        if pending_child {
                            let attrs =
                                StartChildWorkflowExecutionInitiatedEventAttributes::of(schedule)?;
                            if schedule.event_type()
                                != EventType::StartChildWorkflowExecutionInitiated
                                || attrs.namespace != namespace.name()
                                || attrs.workflow_task_completed_event_id != done.event_id
                            {
                                return Err(invalid());
                            }
                            continue;
                        }
                        if timers && schedule.event_type() == EventType::TimerStarted {
                            let attrs = TimerStartedEventAttributes::of(schedule)?;
                            let timeout = attrs.start_to_fire_timeout.as_ref();
                            if attrs.workflow_task_completed_event_id != done.event_id
                                || attrs.timer_id.is_empty()
                                || schedule.event_time.is_none()
                                || !timer_ids.insert(&attrs.timer_id)
                                || crate::time::from_proto_duration(timeout)
                                    <= crate::time::Duration::ZERO
                            {
                                return Err(invalid());
                            }
                            continue;
                        }
                        let attrs = ActivityTaskScheduledEventAttributes::of(schedule)?;
                        if schedule.event_type() != EventType::ActivityTaskScheduled
                            || !snapshot.activity_infos.contains_key(&schedule.event_id)
                            || attrs.workflow_task_completed_event_id != done.event_id
                            || attrs
                                .activity_type
                                .as_ref()
                                .is_none_or(|kind| kind.name.is_empty())
                            || attrs.session_options.is_some()
                            || attrs.use_workflow_build_id
                        {
                            return Err(invalid());
                        }
                    }
                    match tail {
                        [] if started_child => RootBatch::ChildStarted,
                        _ if started_child => return Err(invalid()),
                        [] if mixed_timers => RootBatch::TimerFire,
                        _ if mixed_timers => return Err(invalid()),
                        [] if terminated_work => RootBatch::PendingTermination,
                        [] if work_timeout => RootBatch::PendingTimeout,
                        [next] if second_task => {
                            if next.event_type() != EventType::WorkflowTaskScheduled {
                                return Err(invalid());
                            }
                            WorkflowTaskScheduledEventAttributes::of(next)?;
                            RootBatch::WorkTaskStart
                        }
                        [close] if !terminated_work && !require_started => {
                            let end = WorkflowExecutionCompletedEventAttributes::of(close)?;
                            if close.event_type() != EventType::WorkflowExecutionCompleted
                                || end.workflow_task_completed_event_id != done.event_id
                                || !end.new_execution_run_id.is_empty()
                            {
                                return Err(invalid());
                            }
                            RootBatch::PendingClosed
                        }
                        _ => return Err(invalid()),
                    }
                } else if pending_timeout && phase == RootBatch::RunTimeout {
                    RootBatch::TaskStart.validate(&batch, status, last.event_id, "")?
                } else if phase == RootBatch::PendingTimeout {
                    let result = RootBatch::RunTimeout.validate(
                        &batch,
                        status,
                        last.event_id,
                        &info.new_execution_run_id,
                    )?;
                    let want = if cron_timeout {
                        RootBatch::CronTimeout
                    } else if exhausted {
                        RootBatch::Exhausted
                    } else {
                        RootBatch::Closed
                    };
                    if timer_policy {
                        result
                    } else if result != want {
                        return Err(Error::invalid_argument("unexpected pending timeout"));
                    } else if work_timeout {
                        RootBatch::PendingClosed
                    } else {
                        RootBatch::OutgoingClosed
                    }
                } else if phase == RootBatch::OutgoingResult {
                    let invalid = || Error::invalid_argument("invalid outgoing signal result");
                    let [ack, schedule] = batch.as_slice() else {
                        return Err(invalid());
                    };
                    let prior = batches
                        .last()
                        .and_then(|items| items.last())
                        .ok_or_else(invalid)?;
                    let init = SignalExternalWorkflowExecutionInitiatedEventAttributes::of(prior)?;
                    if schedule.event_type() != EventType::WorkflowTaskScheduled {
                        return Err(invalid());
                    }
                    if prior.event_id == 5 {
                        let attrs = ExternalWorkflowExecutionSignaledEventAttributes::of(ack)?;
                        if ack.event_type() != EventType::ExternalWorkflowExecutionSignaled
                            || attrs.initiated_event_id != prior.event_id
                            || attrs.namespace_id != init.namespace_id
                            || attrs.namespace != init.namespace
                            || attrs.workflow_execution != init.workflow_execution
                        {
                            return Err(invalid());
                        }
                    } else {
                        let attrs = SignalExternalWorkflowExecutionFailedEventAttributes::of(ack)?;
                        if prior.event_id != 10
                            || ack.event_type() != EventType::SignalExternalWorkflowExecutionFailed
                            || attrs.initiated_event_id != prior.event_id
                            || attrs.workflow_task_completed_event_id != 0
                            || attrs.namespace_id != init.namespace_id
                            || attrs.namespace != init.namespace
                            || attrs.workflow_execution != init.workflow_execution
                            || attrs.control != init.control
                            || attrs.cause() != SignalCause::ExternalWorkflowExecutionNotFound
                        {
                            return Err(invalid());
                        }
                    }
                    WorkflowTaskScheduledEventAttributes::of(schedule)?;
                    RootBatch::TaskStart
                } else if outgoing.is_some() && phase == RootBatch::TaskCompletion {
                    if expected <= last.event_id {
                        let [done, signal] = batch.as_slice() else {
                            return Err(Error::invalid_argument("invalid outgoing initiation"));
                        };
                        RootBatch::outgoing_signal(done, signal, info, namespace.name())?;
                        if outgoing_timeout {
                            RootBatch::PendingTimeout
                        } else {
                            RootBatch::OutgoingResult
                        }
                    } else if outgoing_timeout {
                        return Err(Error::invalid_argument("missing outgoing timeout batch"));
                    } else if outgoing_cron {
                        let [done, signal, close] = batch.as_slice() else {
                            return Err(Error::invalid_argument("invalid outgoing cron batch"));
                        };
                        RootBatch::outgoing_signal(done, signal, info, namespace.name())?;
                        let result = phase.validate(
                            &[done.clone(), close.clone()],
                            status,
                            last.event_id,
                            &info.new_execution_run_id,
                        )?;
                        let want = if status == WorkflowExecutionStatus::Failed {
                            RootBatch::CronFailure
                        } else {
                            RootBatch::Closed
                        };
                        if result != want {
                            return Err(Error::invalid_argument("invalid outgoing cron close"));
                        }
                        RootBatch::OutgoingClosed
                    } else {
                        phase.outgoing_close(&batch, info, namespace.name())?
                    }
                } else {
                    phase.validate(
                        &batch,
                        if terminated_work {
                            WorkflowExecutionStatus::Completed
                        } else {
                            execution.status()
                        },
                        last.event_id,
                        &info.new_execution_run_id,
                    )?
                };
                batches.push(batch);
            }
            request.next_page_token = page.next_page_token;
            if request.next_page_token.is_empty() {
                break;
            }
        }
        let delayed_work = delayed_work
            && (!ambiguous_completion || batches.iter().flatten().any(|event| {
                event.event_type() == EventType::ActivityTaskTimedOut
            }));
        if ambiguous_completion {
            let mut previous = None;
            for batch in &batches {
                phase = if delayed_work {
                    terminal_replay.advance(phase, batch, previous, &snapshot, status)?
                } else {
                    phase.completed_activity(
                        batch,
                        previous,
                        last.event_id,
                        &mut completed_count,
                        &mut outstanding,
                    )?
                };
                previous = batch.last();
            }
        }
        if completed_activities && !delayed_work
            && (!outstanding.is_empty() || completed_count != info.activity_count)
        {
            return Err(Error::invalid_argument("snapshot activity count mismatch"));
        }
        if expected != snapshot.next_event_id {
            return Err(Error::unavailable("incomplete snapshot history"));
        }
        let start = WorkflowExecutionStartedEventAttributes::of(&batches[0][0])?;
        if delayed_root
            && (plain_terminal || continuation)
            && (!ambiguous_completion || delayed_work)
        {
            if start.attempt != 1
                || start.retry_policy.is_some()
                || !start.cron_schedule.is_empty()
                || start.parent_workflow_execution.is_some()
                || start.initiator() != ContinueAsNewInitiator::Unspecified
                || start.continued_failure.is_some()
            {
                return Err(Error::invalid_argument("invalid delayed terminal ancestry"));
            }
            if status == WorkflowExecutionStatus::Failed {
                let event = batches
                    .last()
                    .and_then(|batch| batch.last())
                    .expect("validated close");
                let close = WorkflowExecutionFailedEventAttributes::of(event)?;
                if close.failure.is_none() || !close.new_execution_run_id.is_empty() {
                    return Err(Error::invalid_argument("invalid delayed terminal failure"));
                }
            }
        }
        if delayed_root
            && (retry_head || retry_end || retry_middle)
            && (!matching_retry_policy(info, start)
                || start.attempt != info.attempt
                || !start.cron_schedule.is_empty()
                || (retry_head
                    && (start.initiator() != ContinueAsNewInitiator::Unspecified
                        || start.continued_failure.is_some()))
                || start.parent_workflow_execution.is_some()
                || ((retry_end || retry_middle)
                    && (start.initiator() != ContinueAsNewInitiator::Retry
                        || (start.continued_execution_run_id == info.first_execution_run_id)
                            != (info.attempt == 2)
                        || start.first_workflow_task_backoff != info.retry_initial_interval
                        || (info.attempt == 3
                            && !application_failure(start.continued_failure.as_ref()))
                        || (info.attempt == 2
                            && !matches!(
                                start
                                    .continued_failure
                                    .as_ref()
                                    .and_then(|f| f.failure_info.as_ref()),
                                Some(FailureInfo::ActivityFailureInfo(_))
                            )))))
        {
            return Err(Error::invalid_argument(
                "invalid delayed activity retry chain",
            ));
        }
        let signaled = signaled || (completed_activities && info.signal_count > 0);
        let mut signal_ids = std::collections::HashSet::new();
        let mut external_ids = std::collections::HashSet::new();
        let mut signal_count = 0;
        for event in batches.iter().flatten() {
            if event.event_type() != EventType::WorkflowExecutionSignaled {
                continue;
            }
            if !signaled {
                return Err(Error::NotPorted("unsupported signaled snapshot"));
            }
            let signal = WorkflowExecutionSignaledEventAttributes::of(event)?;
            signal_count += 1;
            if !signal.request_id.is_empty() && !signal_ids.insert(signal.request_id.as_str()) {
                return Err(Error::invalid_argument("duplicate snapshot signal"));
            }
            if signal.external_workflow_execution.is_some() {
                external_ids.insert(signal.request_id.as_str());
            }
        }
        if signaled
            && (signal_count != info.signal_count
                || snapshot
                    .signal_requested_ids
                    .iter()
                    .any(|id| !signal_ids.remove(id.as_str()))
                || !signal_ids.is_subset(&external_ids))
        {
            return Err(Error::invalid_argument("snapshot signal request mismatch"));
        }
        if child != start.parent_workflow_execution.is_some()
            || (child && !valid_child_parent(info, start))
            || (child
                && successor
                && !child_retry
                && !cron
                && start.initiator() != ContinueAsNewInitiator::Workflow)
        {
            return Err(Error::invalid_argument("invalid child ancestry"));
        }
        if cancellation && info.cancel_requested {
            let request = batches
                .iter()
                .flatten()
                .find(|event| event.event_type() == EventType::WorkflowExecutionCancelRequested)
                .ok_or_else(|| Error::unavailable("missing cancellation request"))?;
            let attrs = WorkflowExecutionCancelRequestedEventAttributes::of(request)?;
            let external = attrs.external_workflow_execution.is_some();
            let zero_origin = external && attrs.external_initiated_event_id == 0;
            if (parent_close || zero_origin || start.parent_workflow_execution.is_some())
                && (!parent_close || !valid_cancel_parent(info, start, attrs))
            {
                return Err(Error::invalid_argument("invalid parent cancellation"));
            }
            if let Some(sender) = &attrs.external_workflow_execution
                && (sender.workflow_id == info.workflow_id
                    || sender.run_id == execution.run_id
                    || sender.run_id == info.first_execution_run_id
                    || sender.run_id == start.continued_execution_run_id)
            {
                return Err(Error::invalid_argument("self-referential cancellation"));
            }
        }
        let failed_cron = cron && status == WorkflowExecutionStatus::Failed;
        let failure = if failed_cron || failed_child || (pending_retry && linked && !timed_out) {
            let batch = batches.last().expect("validated history");
            let close = batch.last().expect("validated close");
            let attrs = WorkflowExecutionFailedEventAttributes::of(close)?;
            Some(
                attrs
                    .failure
                    .as_ref()
                    .ok_or_else(|| Error::unavailable("missing linked failure"))?,
            )
        } else {
            None
        };
        let expected_close = if pending_work && !timer_policy {
            RootBatch::PendingClosed
        } else if outgoing.is_some() {
            RootBatch::OutgoingClosed
        } else if combined && (cron_timeout || failed_cron) {
            match cron_retry_state(start, failure) {
                RetryState::InProgress => RootBatch::Closed,
                RetryState::MaximumAttemptsReached => RootBatch::CronExhausted,
                RetryState::NonRetryableFailure => RootBatch::CronNonRetryable,
                _ => return Err(Error::invalid_argument("missing cron retry policy")),
            }
        } else if cron_timeout {
            RootBatch::CronTimeout
        } else if failed_cron {
            RootBatch::CronFailure
        } else if non_retryable {
            RootBatch::NonRetryable
        } else if deadline_timeout {
            RootBatch::DeadlineTimeout
        } else if exhausted {
            RootBatch::Exhausted
        } else {
            RootBatch::Closed
        };
        if phase != expected_close {
            return Err(Error::unavailable("incomplete snapshot history"));
        }
        let workflow_initiated = start.initiator() == ContinueAsNewInitiator::Workflow;
        let indirect_update =
            update_successor && start.continued_execution_run_id != info.first_execution_run_id;
        if update_successor
            && (!workflow_initiated
                || (indirect_update && linked)
                || start.parent_workflow_execution.is_some()
                || start.root_workflow_execution.is_some())
        {
            return Err(Error::invalid_argument("invalid update successor ancestry"));
        }
        let termination =
            status == WorkflowExecutionStatus::Terminated && (successor || last.event_id == 5);
        if child_retry
            && (!matching_retry_policy(info, start)
                || start.attempt != info.attempt
                || (successor && !child_retry_start(start))
                || (!successor && !valid_timeout_root(start, info))
                || (failed_child
                    && (!application_failure(failure)
                        || cron_retry_state(start, failure) != RetryState::InProgress)))
        {
            return Err(Error::invalid_argument("invalid child retry ancestry"));
        }
        let plain_cancel = cancellation && !retry_cancel && !cron_cancel;
        if pending_retry
            && (!matching_retry_policy(info, start)
                || (successor && !pending_retry_start(start, timed_out))
                || (!successor && !valid_timeout_root(start, info))
                || (linked && cron_retry_state(start, failure) != RetryState::InProgress))
        {
            return Err(Error::invalid_argument("invalid pending retry ancestry"));
        }
        let plain_signal = signaled || (outgoing.is_some() && !outgoing_retry && !outgoing_cron);
        if (plain_signal || work_chain) && successor && !workflow_initiated {
            return Err(Error::invalid_argument("invalid workflow run ancestry"));
        }
        let plain_work = update
            || (pending_work && !work_retry && !work_cron)
            || (delayed_work && drained_work);
        if (termination || plain_cancel || continued_child || plain_signal || plain_work)
            && (start.attempt != 1
                || execution.first_execution_run_id != info.first_execution_run_id
                || !info.transition_history.is_empty()
                || start.retry_policy.is_some()
                || !start.cron_schedule.is_empty()
                || start.continued_failure.is_some()
                || (!successor && start.initiator() != ContinueAsNewInitiator::Unspecified))
        {
            return Err(Error::invalid_argument("invalid terminal run ancestry"));
        }
        if cron {
            if !cron_run(start)
                || start.cron_schedule != info.cron_schedule
                || start.attempt != info.attempt
                || start.retry_policy.is_some() != combined
            {
                return Err(Error::invalid_argument("invalid cron snapshot start"));
            }
            if combined && !matching_retry_policy(info, start) {
                return Err(Error::invalid_argument("cron retry policy mismatch"));
            }
        } else if start.initiator() == ContinueAsNewInitiator::CronSchedule {
            return Err(Error::NotPorted("unsupported cron snapshot close"));
        }
        let retry_tail = retry_cancel || exhausted || (deadline_timeout && timed_attempt);
        if timed_attempt {
            let types = start
                .retry_policy
                .as_ref()
                .map(|p| &p.non_retryable_error_types);
            if types != Some(&info.retry_non_retryable_error_types) {
                return Err(Error::invalid_argument("snapshot retry types mismatch"));
            }
        }
        if deadline_timeout || non_retryable || cron_timeout || pending_timeout {
            let close = batches.last().and_then(|batch| batch.last());
            if start.workflow_execution_expiration_time != info.workflow_execution_expiration_time
                || close.and_then(|event| event.event_time) != info.close_time
                || (cutoff && !early_retry_cutoff(info, start))
                || ((non_retryable || cron_timeout) && !before_execution_deadline(info))
                || (!cron_timeout && !start.cron_schedule.is_empty())
            {
                return Err(Error::invalid_argument("snapshot expiration mismatch"));
            }
        }
        if start.workflow_id != info.workflow_id
            || start.original_execution_run_id != execution.run_id
            || start.first_execution_run_id != info.first_execution_run_id
            || (successor && !valid_successor(start, info, &execution.run_id))
            || (workflow_tail && !retry_tail && !workflow_initiated && !cron)
            || (timeout_root && !cron_timeout && !valid_timeout_root(start, info))
            || (timed_attempt && successor && !cron && !valid_timeout_attempt(start, info))
            || (!successor && !start.continued_execution_run_id.is_empty())
        {
            return Err(Error::invalid_argument("snapshot start identity mismatch"));
        }
        if let Some(local) = local {
            backfill::verify_stored_batches(shard.as_ref(), &local, &batches[..1]).await?;
            let suffix = batches.split_off(1);
            Box::pin(self.resolve_replication_fork(lease, history, suffix, Some(snapshot))).await?;
        } else {
            let time = crate::time::time_value(execution.start_time.as_ref());
            let settings = (self.settings)(&info.namespace_id);
            if linked && (!successor || (delayed_root && retry_middle)) {
                if batches
                    .last()
                    .and_then(|batch| batch.last())
                    .map(|event| event.task_id)
                    != Some(info.last_running_clock)
                {
                    return Err(Error::invalid_argument("snapshot close clock mismatch"));
                }
                let older = newer_snapshot_owner(
                    shard.as_ref(),
                    info,
                    last.version,
                    namespace.failover_version(),
                )
                .await?;
                if older && continuation {
                    let key = WorkflowKey::new(&info.namespace_id, &info.workflow_id, &execution.run_id);
                    let event = batches.last().and_then(|batch| batch.last())
                        .ok_or_else(|| Error::invalid_argument("missing continuation close"))?;
                    let close = WorkflowExecutionContinuedAsNewEventAttributes::of(event)?;
                    let owner = backfill::checked_current_successor(
                        shard.as_ref(),
                        &key,
                        &info.first_execution_run_id,
                        last.version,
                        None,
                        |next| direct_workflow_continuation(close, next),
                        |_, _, _, _| false,
                    )
                    .await?;
                    if !matches!(owner, Some(backfill::Late::Continuation(id)) if id == info.new_execution_run_id) {
                        return Err(Error::invalid_argument("delayed continuation owner mismatch"));
                    }
                }
                if !older
                    && last.version != namespace.failover_version()
                    && !(delayed_root && (retry_head || retry_middle || continuation))
                {
                    return Err(Error::NotPorted("stale snapshot without newer owner"));
                }
            }
            let follows_retry = |next: &WorkflowExecutionStartedEventAttributes| {
                let valid = if pending_retry {
                    pending_retry_start(next, timed_out)
                } else {
                    child_retry_start(next) && valid_child_parent(info, next)
                };
                valid
                    && next.continued_execution_run_id == execution.run_id
                    && next.retry_policy == start.retry_policy
                    && info.attempt.checked_add(1) == Some(next.attempt)
                    && if timeout_retry {
                        retry_after_timeout(info, next)
                    } else {
                        next.continued_failure.as_ref() == failure
                    }
            };
            let follows_child = |next: &WorkflowExecutionStartedEventAttributes| {
                if continued_update {
                    return next.continued_execution_run_id == execution.run_id
                        && next.initiator() == ContinueAsNewInitiator::Workflow
                        && next.parent_workflow_execution.is_none();
                }
                if retrying_child || pending_retry {
                    return follows_retry(next);
                }
                let parent = if pending_cron {
                    next.parent_workflow_execution.is_none()
                } else {
                    valid_child_parent(info, next)
                };
                if !parent || next.continued_execution_run_id != execution.run_id {
                    return false;
                }
                if cron_timeout {
                    return follows_cron_timeout(start, next);
                }
                if failed_cron {
                    return follows_cron_failure(start, next)
                        && next.continued_failure.as_ref() == failure;
                }
                batches
                    .last()
                    .and_then(|batch| batch.last())
                    .is_some_and(|close| follows_cron_completion(info, close, next))
            };
            let check_next = retrying_child
                || recurring_child
                || pending_retry
                || pending_cron
                || continued_update;
            if linked_child || (check_next && linked) {
                let next = WorkflowKeyRequest {
                    shard_id: shard.shard_id(),
                    namespace_id: info.namespace_id.clone(),
                    workflow_id: info.workflow_id.clone(),
                    run_id: info.new_execution_run_id.clone(),
                    archetype_id: workflow_archetype_id(),
                };
                match shard.get_workflow_execution(next).await {
                    Ok(record) => {
                        let next = &record.state.execution_info;
                        if next.first_execution_run_id != info.first_execution_run_id
                            || (linked_child && !valid_child_parent(next, start))
                        {
                            return Err(Error::invalid_argument("child successor mismatch"));
                        }
                        if check_next {
                            let state = MutableState::from_record(
                                shard.clone(),
                                (self.settings)(&info.namespace_id),
                                namespace.clone(),
                                record.state,
                                record.db_record_version,
                            )?;
                            let loader = crate::engine::updates::loader(shard.as_ref());
                            let first = loader.start_event(&state).await?;
                            let next = WorkflowExecutionStartedEventAttributes::of(&first)?;
                            if !follows_child(next) {
                                return Err(Error::invalid_argument("child continuation mismatch"));
                            }
                        }
                    }
                    Err(error) if is_not_found(&error) => {}
                    Err(error) => return Err(error),
                }
            }
            if delayed_root && (retry_head || retry_middle) {
                let key =
                    WorkflowKey::new(&info.namespace_id, &info.workflow_id, &execution.run_id);
                let close = batches
                    .last()
                    .and_then(|b| b.last())
                    .ok_or_else(|| Error::invalid_argument("missing retry close"))?;
                let failed = WorkflowExecutionFailedEventAttributes::of(close)?;
                if let Some(tail) = &gap_owner {
                    let middle =
                        retry_middle_start(remote.as_ref(), info, tail, last.version).await?;
                    if middle.retry_policy != start.retry_policy
                        || middle.continued_failure != failed.failure
                    {
                        return Err(Error::invalid_argument(
                            "retry gap failure or policy mismatch",
                        ));
                    }
                }
                if retry_middle
                    && (!application_failure(failed.failure.as_ref())
                        || !is_retryable(
                            failed.failure.as_ref(),
                            &info.retry_non_retryable_error_types,
                        ))
                {
                    return Err(Error::invalid_argument("invalid middle retry failure"));
                }
                let owner = backfill::checked_current_successor(
                    shard.as_ref(),
                    &key,
                    &info.first_execution_run_id,
                    last.version,
                    None,
                    |next| {
                        next.initiator() == ContinueAsNewInitiator::Retry
                            && next.attempt == if retry_middle { 3 } else { 2 }
                            && next.parent_workflow_execution.is_none()
                            && next.cron_schedule.is_empty()
                            && next.first_workflow_task_backoff == info.retry_initial_interval
                            && next.retry_policy == start.retry_policy
                            && next.continued_failure == failed.failure
                    },
                    |current, status, _, next| {
                        current
                            && status == WorkflowExecutionStatus::Completed
                            && gap_owner.as_ref() == Some(next)
                    },
                )
                .await?;
                match owner {
                    Some(backfill::Late::Continuation(id)) if id == info.new_execution_run_id => {}
                    None if retry_head && gap_owner.is_none() => {}
                    _ => return Err(Error::invalid_argument("delayed retry owner mismatch")),
                }
            }
            if linked
                && !(delayed_root && retry_middle)
                && (linked_child || successor || (timeout_root && !cron_timeout))
            {
                let key =
                    WorkflowKey::new(&info.namespace_id, &info.workflow_id, &execution.run_id);
                if let Some(late) = backfill::checked_current_successor(
                    shard.as_ref(),
                    &key,
                    &info.first_execution_run_id,
                    last.version,
                    None,
                    |child| {
                        if check_next {
                            follows_child(child)
                        } else if continued_child {
                            child.initiator() == ContinueAsNewInitiator::Workflow
                                && valid_child_parent(info, child)
                        } else if cron_timeout {
                            follows_cron_timeout(start, child)
                        } else if failed_cron {
                            follows_cron_failure(start, child)
                                && child.continued_failure.as_ref() == failure
                        } else if cron {
                            cron_start(child)
                                && child.cron_schedule == info.cron_schedule
                                && child.retry_policy == start.retry_policy
                                && child.continued_failure.is_none()
                        } else {
                            !timeout_retry || retry_after_timeout(info, child)
                        }
                    },
                    |current, status, owner, tail| {
                        if retrying_child {
                            current
                                && !successor
                                && status == WorkflowExecutionStatus::Canceled
                                && owner.cancel_requested
                                && info.attempt.checked_add(2) == Some(owner.attempt)
                                && tail.attempt == owner.attempt
                                && child_retry_start(tail)
                                && tail.retry_policy == start.retry_policy
                                && valid_child_parent(info, tail)
                        } else if recurring_child {
                            current
                                && !successor
                                && status == WorkflowExecutionStatus::Canceled
                                && owner.cancel_requested
                                && tail.cron_schedule == info.cron_schedule
                                && tail.retry_policy == start.retry_policy
                                && valid_child_parent(info, tail)
                                && if combined && (failed_cron || cron_timeout) {
                                    missing_cron_retry(info, start, owner, tail)
                                } else {
                                    cron_start(tail)
                                }
                        } else if continued_child {
                            current
                                && !successor
                                && status == WorkflowExecutionStatus::Canceled
                                && owner.cancel_requested
                                && tail.initiator() == ContinueAsNewInitiator::Workflow
                                && valid_child_parent(info, tail)
                        } else if combined && (failed_cron || cron_timeout) {
                            let valid = if current {
                                status == WorkflowExecutionStatus::Canceled
                            } else {
                                status == execution.status()
                            };
                            valid && missing_cron_retry(info, start, owner, tail)
                        } else {
                            current
                                && status == WorkflowExecutionStatus::TimedOut
                                && timeout_retry
                                && missing_timeout_retry(info, owner, tail)
                        }
                    },
                )
                .await?
                    && !matches!(late, backfill::Late::Continuation(child) if child == info.new_execution_run_id)
                {
                    return Err(Error::invalid_argument("snapshot successor link mismatch"));
                }
            }
            let prior = if successor {
                let prior = WorkflowKeyRequest {
                    shard_id: shard.shard_id(),
                    namespace_id: info.namespace_id.clone(),
                    workflow_id: info.workflow_id.clone(),
                    run_id: start.continued_execution_run_id.clone(),
                    archetype_id: workflow_archetype_id(),
                };
                match shard.get_workflow_execution(prior).await {
                    Ok(record) => Some(record),
                    Err(error) if is_not_found(&error) => None,
                    Err(error) => return Err(error),
                }
            } else {
                None
            };
            // A later LOW task for this workflow may be serialized behind
            // this one. Prove its history without installing or ACKing it.
            if continued_end && prior.is_none() {
                if !workflow_initiated || start.continued_execution_run_id != info.first_execution_run_id {
                    return Err(Error::invalid_argument("invalid delayed continuation root"));
                }
                verify_activity_head(remote.as_ref(), info, start, last.version).await?;
            }
            if delayed_root && retry_middle && prior.is_none() {
                return Err(Error::unavailable("missing delayed retry root"));
            }
            if delayed_root && retry_end && prior.is_none() {
                if info.attempt == 3 {
                    let middle =
                        retry_middle_start(remote.as_ref(), info, start, last.version).await?;
                    verify_activity_head(remote.as_ref(), info, &middle, last.version).await?;
                } else {
                    verify_activity_head(remote.as_ref(), info, start, last.version).await?;
                }
            }
            if indirect_update && prior.is_none() {
                verify_update_middle(
                    remote.as_ref(),
                    info,
                    &start.continued_execution_run_id,
                    last.version,
                )
                .await?;
            }
            let mut rebuilt = if let Some(record) = prior {
                let predecessor = MutableState::from_record(
                    shard.clone(),
                    settings,
                    namespace,
                    record.state,
                    record.db_record_version,
                )?;
                let previous = predecessor.execution_info();
                let version = predecessor.last_write_version()?;
                if indirect_update {
                    let loader = crate::engine::updates::loader(shard.as_ref());
                    let event = loader.start_event(&predecessor).await?;
                    let middle = WorkflowExecutionStartedEventAttributes::of(&event)?;
                    if middle.continued_execution_run_id != info.first_execution_run_id
                        || middle.original_execution_run_id != start.continued_execution_run_id
                        || middle.initiator() != ContinueAsNewInitiator::Workflow
                        || middle.parent_workflow_execution.is_some()
                        || previous.base_execution_info.is_some()
                    {
                        return Err(Error::invalid_argument("invalid update predecessor"));
                    }
                }
                if cron
                    && if child {
                        !valid_child_parent(previous, start)
                    } else {
                        !previous.parent_workflow_id.is_empty()
                    }
                {
                    return Err(Error::invalid_argument("cron parent mismatch"));
                }
                let valid_start = match predecessor.execution_state().status() {
                    status if continued_end && status != WorkflowExecutionStatus::ContinuedAsNew => {
                        false
                    }
                    WorkflowExecutionStatus::Completed if (child && cron) || pending_cron => {
                        let loader = crate::engine::updates::loader(shard.as_ref());
                        let close = loader.completion_event(&predecessor).await?;
                        (!child || valid_child_parent(previous, start))
                            && follows_cron_completion(previous, &close, start)
                    }
                    WorkflowExecutionStatus::Completed => {
                        cron && previous.cron_schedule == start.cron_schedule
                            && previous.has_retry_policy == combined
                            && cron_start(start)
                            && start.continued_failure.is_none()
                    }
                    WorkflowExecutionStatus::TimedOut if cron => {
                        let loader = crate::engine::updates::loader(shard.as_ref());
                        let first = loader.start_event(&predecessor).await?;
                        let prior_start = WorkflowExecutionStartedEventAttributes::of(&first)?;
                        let close = loader.completion_event(&predecessor).await?;
                        let timeout = WorkflowExecutionTimedOutEventAttributes::of(&close)?;
                        timeout.retry_state() == cron_retry_state(prior_start, None)
                            && follows_cron_timeout(prior_start, start)
                    }
                    WorkflowExecutionStatus::TimedOut if child_retry => {
                        valid_child_parent(previous, start)
                            && matching_retry_policy(previous, start)
                            && retry_after_timeout(previous, start)
                    }
                    WorkflowExecutionStatus::TimedOut if pending_retry => {
                        pending_timeout
                            && previous.parent_workflow_id.is_empty()
                            && matching_retry_policy(previous, start)
                            && retry_after_timeout(previous, start)
                    }
                    WorkflowExecutionStatus::TimedOut => {
                        previous.parent_workflow_id.is_empty()
                            && retry_after_timeout(previous, start)
                    }
                    WorkflowExecutionStatus::Failed if cron => {
                        let loader = crate::engine::updates::loader(shard.as_ref());
                        let close = loader.completion_event(&predecessor).await?;
                        let failed = WorkflowExecutionFailedEventAttributes::of(&close)?;
                        let first = loader.start_event(&predecessor).await?;
                        let prior_start = WorkflowExecutionStartedEventAttributes::of(&first)?;
                        let state = cron_retry_state(prior_start, failed.failure.as_ref());
                        previous.cron_schedule == start.cron_schedule
                            && failed.retry_state() == state
                            && failed.failure.is_some()
                            && failed.failure == start.continued_failure
                            && follows_cron_failure(prior_start, start)
                    }
                    WorkflowExecutionStatus::Failed
                        if delayed_root && (retry_end || retry_middle) =>
                    {
                        let loader = crate::engine::updates::loader(shard.as_ref());
                        let close = loader.completion_event(&predecessor).await?;
                        let failed = WorkflowExecutionFailedEventAttributes::of(&close)?;
                        previous.parent_workflow_id.is_empty()
                            && previous.base_execution_info.is_none()
                            && previous.activity_count == 1
                            && previous.attempt == 1
                            && matching_retry_policy(previous, start)
                            && failed.retry_state() == RetryState::InProgress
                            && failed.new_execution_run_id == execution.run_id
                            && failed.failure == start.continued_failure
                    }
                    WorkflowExecutionStatus::Failed if child_retry || pending_retry => {
                        let loader = crate::engine::updates::loader(shard.as_ref());
                        let close = loader.completion_event(&predecessor).await?;
                        let failed = WorkflowExecutionFailedEventAttributes::of(&close)?;
                        let parent = if pending_retry {
                            previous.parent_workflow_id.is_empty()
                        } else {
                            valid_child_parent(previous, start)
                        };
                        parent
                            && matching_retry_policy(previous, start)
                            && previous.attempt.checked_add(1) == Some(start.attempt)
                            && failed.retry_state() == RetryState::InProgress
                            && failed.failure == start.continued_failure
                    }
                    WorkflowExecutionStatus::Failed => {
                        !timed_attempt
                            && previous.parent_workflow_id.is_empty()
                            && start.initiator() == ContinueAsNewInitiator::Retry
                            && previous.attempt.checked_add(1) == Some(start.attempt)
                    }
                    WorkflowExecutionStatus::ContinuedAsNew if continued_end => {
                        let loader = crate::engine::updates::loader(shard.as_ref());
                        let close = loader.completion_event(&predecessor).await?;
                        let attrs = WorkflowExecutionContinuedAsNewEventAttributes::of(&close)?;
                        previous.activity_count == 1
                            && previous.attempt == 1
                            && !previous.has_retry_policy
                            && previous.cron_schedule.is_empty()
                            && previous.parent_workflow_id.is_empty()
                            && previous.base_execution_info.is_none()
                            && direct_workflow_continuation(attrs, start)
                    }
                    WorkflowExecutionStatus::ContinuedAsNew => {
                        start.initiator() == ContinueAsNewInitiator::Workflow
                            && if child {
                                valid_child_parent(previous, start)
                            } else {
                                previous.parent_workflow_id.is_empty()
                            }
                    }
                    _ => false,
                };
                if !valid_start
                    || predecessor.execution_state().state() != State::Completed
                    || previous.first_execution_run_id != info.first_execution_run_id
                    || previous.new_execution_run_id != execution.run_id
                    || version != last.version
                {
                    return Err(Error::invalid_argument(
                        "snapshot predecessor link mismatch",
                    ));
                }
                predecessor.next_run_in_chain(&execution.run_id, time)
            } else {
                MutableState::new(
                    shard.clone(),
                    settings,
                    namespace,
                    &info.workflow_id,
                    &execution.run_id,
                    time,
                )
            };
            // A closed predecessor must never resurrect a missing current execution.
            let mode = if linked {
                CreateWorkflowMode::BypassCurrent
            } else {
                CreateWorkflowMode::BrandNew
            };
            rebuilt.provide_own_namespace()?;
            rebuilt.apply_events_with_closed_snapshot(
                &execution.create_request_id,
                batches,
                NewRun::default(),
                // A continued run has already consumed its activity result.
                // Replaying the schedule must not enqueue another transfer.
                (pending_work || outgoing.is_some() || delayed_work || continuation)
                    .then_some(&snapshot),
            )?;
            if signaled {
                for id in &snapshot.signal_requested_ids {
                    rebuilt.add_signal_requested(id);
                }
            }
            if pending_child {
                let actual = rebuilt.pending().child(5);
                if actual != snapshot.child_execution_infos.get(&5) {
                    return Err(Error::invalid_argument("snapshot child mismatch"));
                }
            }
            if update && rebuilt.execution_info().update_infos != info.update_infos {
                return Err(Error::invalid_argument("snapshot update mismatch"));
            }
            rebuilt.apply_rebuilt_snapshot(snapshot)?;
            lease.install(rebuilt)?;
            Box::pin(lease.persist(
                shard.as_ref(),
                Write::Create {
                    mode,
                    previous_run_id: String::new(),
                    previous_last_write_version: 0,
                    check_run_already_exists: true,
                },
                TransactionPolicy::Passive,
                None,
                WriteEffects::default(),
            ))
            .await?
            .release()?;
        }
        Ok(api::ReplicateWorkflowStateResponse {})
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn event<Attrs: EventAttributes>(id: i64, attributes: Attrs) -> Stored<HistoryEvent> {
        Stored::new(HistoryEvent {
            event_id: id,
            event_type: Attrs::TYPE as i32,
            attributes: Some(attributes.into_attributes()),
            ..Default::default()
        })
    }

    #[test]
    fn retry_cutoff_uses_strict_deadline_and_capped_backoff() {
        let stamp = |seconds| Some(prost_types::Timestamp { seconds, nanos: 0 });
        let interval = |seconds| Some(prost_types::Duration { seconds, nanos: 0 });
        let mut info = WorkflowExecutionInfo {
            attempt: 3,
            has_retry_policy: true,
            retry_initial_interval: interval(4),
            retry_maximum_interval: interval(10),
            retry_backoff_coefficient: 2.0,
            retry_maximum_attempts: 4,
            workflow_run_expiration_time: stamp(100),
            workflow_execution_expiration_time: stamp(110),
            close_time: stamp(100),
            ..Default::default()
        };
        let mut start = WorkflowExecutionStartedEventAttributes {
            attempt: 3,
            workflow_execution_expiration_time: stamp(110),
            retry_policy: Some(temporal_proto::temporal::api::common::v1::RetryPolicy {
                initial_interval: interval(4),
                maximum_interval: interval(10),
                backoff_coefficient: 2.0,
                maximum_attempts: 4,
                ..Default::default()
            }),
            ..Default::default()
        };
        assert!(!early_retry_cutoff(&info, &start));
        info.close_time.as_mut().unwrap().nanos = 1;
        assert!(early_retry_cutoff(&info, &start));
        let policy = start.retry_policy.as_mut().unwrap();
        policy.non_retryable_error_types = vec!["TemporalTimeout:Heartbeat".into()];
        info.retry_non_retryable_error_types = policy.non_retryable_error_types.clone();
        assert!(early_retry_cutoff(&info, &start));
        info.retry_non_retryable_error_types = vec!["TemporalTimeout:StartToClose".into()];
        assert!(!early_retry_cutoff(&info, &start));
        let policy = start.retry_policy.as_mut().unwrap();
        policy.non_retryable_error_types = info.retry_non_retryable_error_types.clone();
        assert!(!early_retry_cutoff(&info, &start));
        info.retry_non_retryable_error_types.clear();
        let policy = start.retry_policy.as_mut().unwrap();
        policy.non_retryable_error_types.clear();
        info.close_time = stamp(110);
        assert!(!early_retry_cutoff(&info, &start));
        info.close_time = stamp(101);
        info.retry_maximum_attempts = 3;
        start.retry_policy.as_mut().unwrap().maximum_attempts = 3;
        assert!(!early_retry_cutoff(&info, &start));
    }

    #[test]
    fn execution_timeout_requires_the_actual_deadline() {
        let deadline = prost_types::Timestamp {
            seconds: 100,
            nanos: 1,
        };
        let mut info = WorkflowExecutionInfo {
            workflow_execution_expiration_time: Some(deadline),
            workflow_run_expiration_time: Some(deadline),
            close_time: Some(deadline),
            ..Default::default()
        };
        assert!(execution_expired(&info));
        info.close_time.as_mut().unwrap().nanos = 0;
        assert!(!execution_expired(&info));
        info.close_time = Some(deadline);
        info.workflow_run_expiration_time.as_mut().unwrap().seconds = 99;
        assert!(!execution_expired(&info));
        info.workflow_execution_expiration_time = None;
        assert!(!execution_expired(&info));
    }

    #[test]
    fn timeout_root_rejects_continuations_and_inconsistent_policy() {
        let info = WorkflowExecutionInfo {
            attempt: 1,
            ..Default::default()
        };
        let mut start = WorkflowExecutionStartedEventAttributes {
            attempt: 1,
            ..Default::default()
        };
        assert!(valid_timeout_root(&start, &info));
        start.retry_policy = Some(Default::default());
        assert!(!valid_timeout_root(&start, &info));
        start.retry_policy = None;
        start.initiator = ContinueAsNewInitiator::Retry as i32;
        assert!(!valid_timeout_root(&start, &info));
        start.initiator = ContinueAsNewInitiator::Unspecified as i32;
        start.continued_execution_run_id = "previous".into();
        assert!(!valid_timeout_root(&start, &info));
    }

    #[test]
    fn child_timeout_retry_requires_allowed_type_and_attempt() {
        use temporal_proto::temporal::api::common::v1::RetryPolicy;
        use temporal_proto::temporal::api::failure::v1::TimeoutFailureInfo;

        let mut start = WorkflowExecutionStartedEventAttributes {
            parent_workflow_execution: Some(WorkflowExecution::default()),
            attempt: 2,
            first_execution_run_id: "first".into(),
            continued_execution_run_id: "first".into(),
            initiator: ContinueAsNewInitiator::Retry as i32,
            first_workflow_task_backoff: Some(prost_types::Duration {
                seconds: 1,
                nanos: 0,
            }),
            retry_policy: Some(RetryPolicy::default()),
            continued_failure: Some(Failure {
                failure_info: Some(FailureInfo::TimeoutFailureInfo(TimeoutFailureInfo {
                    timeout_type: TimeoutType::StartToClose as i32,
                    ..Default::default()
                })),
                ..Default::default()
            }),
            ..Default::default()
        };
        assert!(child_retry_start(&start));
        start.attempt = 3;
        assert!(!child_retry_start(&start));
        start.continued_execution_run_id = "second".into();
        assert!(child_retry_start(&start));
        for limit in [-1, 2, 3] {
            start.retry_policy.as_mut().unwrap().maximum_attempts = limit;
            assert_eq!(child_retry_start(&start), limit == 3);
        }
        let policy = start.retry_policy.as_mut().unwrap();
        policy.non_retryable_error_types = vec!["TemporalTimeout:StartToClose".into()];
        assert!(!child_retry_start(&start));
    }

    #[test]
    fn missing_retry_requires_matching_link_attempts_and_newer_owner() {
        use temporal_proto::temporal::api::common::v1::RetryPolicy;
        use temporal_proto::temporal::api::failure::v1::{Failure, TimeoutFailureInfo};

        let mut incoming = WorkflowExecutionInfo {
            attempt: 1,
            last_running_clock: 10,
            new_execution_run_id: "missing".into(),
            retry_maximum_attempts: 3,
            ..Default::default()
        };
        let owner = WorkflowExecutionInfo {
            attempt: 3,
            last_running_clock: 30,
            has_retry_policy: true,
            retry_maximum_attempts: 3,
            ..Default::default()
        };
        let mut start = WorkflowExecutionStartedEventAttributes {
            attempt: 3,
            continued_execution_run_id: "missing".into(),
            initiator: ContinueAsNewInitiator::Retry as i32,
            retry_policy: Some(RetryPolicy {
                maximum_attempts: 3,
                ..Default::default()
            }),
            continued_failure: Some(Failure {
                failure_info: Some(FailureInfo::TimeoutFailureInfo(TimeoutFailureInfo {
                    timeout_type: TimeoutType::StartToClose as i32,
                    ..Default::default()
                })),
                ..Default::default()
            }),
            ..Default::default()
        };
        assert!(missing_timeout_retry(&incoming, &owner, &start));
        incoming.last_running_clock = 30;
        assert!(!missing_timeout_retry(&incoming, &owner, &start));
        incoming.last_running_clock = 10;
        incoming.attempt = 2;
        assert!(!missing_timeout_retry(&incoming, &owner, &start));
        incoming.attempt = 1;
        start.continued_execution_run_id = "other".into();
        assert!(!missing_timeout_retry(&incoming, &owner, &start));
    }

    #[test]
    fn delayed_cancel_suite_proves_missing_activity_continuation() {
        use temporal_proto::temporal::api::common::v1::ActivityType;

        let info = WorkflowExecutionInfo {
            workflow_id: "workflow".into(),
            first_execution_run_id: "root".into(),
            ..Default::default()
        };
        let mut tail = WorkflowExecutionStartedEventAttributes {
            workflow_id: info.workflow_id.clone(),
            first_execution_run_id: "root".into(),
            continued_execution_run_id: "root".into(),
            original_execution_run_id: "tail".into(),
            initiator: ContinueAsNewInitiator::Workflow as i32,
            attempt: 1,
            ..Default::default()
        };
        let task = |id| event(id, WorkflowTaskScheduledEventAttributes::default());
        let started = |id| event(id, WorkflowTaskStartedEventAttributes {
            scheduled_event_id: id - 1,
            ..Default::default()
        });
        let done = |id| event(id, WorkflowTaskCompletedEventAttributes {
            scheduled_event_id: id - 2,
            started_event_id: id - 1,
            ..Default::default()
        });
        let mut batches = vec![
            vec![event(1, WorkflowExecutionStartedEventAttributes {
                workflow_id: info.workflow_id.clone(),
                first_execution_run_id: "root".into(),
                original_execution_run_id: "root".into(),
                attempt: 1,
                ..Default::default()
            }), task(2)],
            vec![started(3)],
            vec![done(4), event(5, ActivityTaskScheduledEventAttributes {
                activity_id: "work".into(),
                activity_type: Some(ActivityType { name: "work".into() }),
                workflow_task_completed_event_id: 4,
                ..Default::default()
            })],
            vec![event(6, ActivityTaskStartedEventAttributes {
                scheduled_event_id: 5,
                attempt: 1,
                ..Default::default()
            }), event(7, ActivityTaskCompletedEventAttributes {
                scheduled_event_id: 5,
                started_event_id: 6,
                ..Default::default()
            }), task(8)],
            vec![started(9)],
            vec![done(10), event(11, WorkflowExecutionContinuedAsNewEventAttributes {
                workflow_task_completed_event_id: 10,
                new_execution_run_id: "tail".into(),
                ..Default::default()
            })],
        ];
        assert!(validate_activity_head(&batches, &info, &tail).is_ok());
        tail.original_execution_run_id = "other".into();
        assert!(validate_activity_head(&batches, &info, &tail).is_err());
        tail.original_execution_run_id = "tail".into();
        batches[3][0] = event(6, ActivityTaskStartedEventAttributes {
            scheduled_event_id: 5,
            attempt: 2,
            ..Default::default()
        });
        assert!(validate_activity_head(&batches, &info, &tail).is_err());
    }

    #[test]
    fn delayed_cancel_suite_checks_direct_activity_continuation() {
        let mut close = WorkflowExecutionContinuedAsNewEventAttributes {
            new_execution_run_id: "tail".into(),
            ..Default::default()
        };
        let mut start = WorkflowExecutionStartedEventAttributes {
            original_execution_run_id: "tail".into(),
            continued_execution_run_id: "head".into(),
            first_execution_run_id: "head".into(),
            initiator: ContinueAsNewInitiator::Workflow as i32,
            attempt: 1,
            ..Default::default()
        };
        assert!(direct_workflow_continuation(&close, &start));
        start.initiator = ContinueAsNewInitiator::Retry as i32;
        assert!(!direct_workflow_continuation(&close, &start));
        start.initiator = ContinueAsNewInitiator::Workflow as i32;
        start.continued_execution_run_id = "middle".into();
        assert!(!direct_workflow_continuation(&close, &start));
        start.continued_execution_run_id = "head".into();
        close.new_execution_run_id = "other".into();
        assert!(!direct_workflow_continuation(&close, &start));
        close.new_execution_run_id = "tail".into();
        close.input = Some(Default::default());
        assert!(!direct_workflow_continuation(&close, &start));
    }

    #[test]
    fn reject_cyclic_and_malformed_successor_starts() {
        let run = "11111111-1111-4111-8111-111111111111";
        let child = "22222222-2222-4222-8222-222222222222";
        let info = WorkflowExecutionInfo {
            attempt: 1,
            new_execution_run_id: child.into(),
            ..Default::default()
        };
        let mut start = WorkflowExecutionStartedEventAttributes {
            initiator: ContinueAsNewInitiator::Workflow as i32,
            attempt: 1,
            ..Default::default()
        };
        for previous in ["", "bad", run, child] {
            start.continued_execution_run_id = previous.into();
            assert!(!valid_successor(&start, &info, run));
        }
        start.continued_execution_run_id = "33333333-3333-4333-8333-333333333333".into();
        assert!(valid_successor(&start, &info, run));
        start.initiator = ContinueAsNewInitiator::Retry as i32;
        assert!(!valid_successor(&start, &info, run));
    }

    #[test]
    fn delayed_terminal_tail_requires_workflow_initiator() {
        let check = |initiator: ContinueAsNewInitiator, status, last| {
            let start = event(
                1,
                WorkflowExecutionStartedEventAttributes {
                    continued_execution_run_id: "previous".into(),
                    initiator: initiator as i32,
                    first_workflow_task_backoff: Some(prost_types::Duration {
                        seconds: 1,
                        nanos: 0,
                    }),
                    ..Default::default()
                },
            );
            RootBatch::Start.validate(&[start], status, last, "")
        };
        for (status, last) in [
            (WorkflowExecutionStatus::Failed, 5),
            (WorkflowExecutionStatus::TimedOut, 3),
        ] {
            assert_eq!(
                check(ContinueAsNewInitiator::Workflow, status, last).unwrap(),
                RootBatch::DelayedSchedule
            );
            assert!(check(ContinueAsNewInitiator::Retry, status, last).is_err());
        }
    }

    #[test]
    fn forced_termination_requires_terminal_link_and_matching_status() {
        let check = |status, next: &str| {
            let failed = event(
                4,
                WorkflowTaskFailedEventAttributes {
                    scheduled_event_id: 2,
                    started_event_id: 3,
                    cause: WorkflowTaskFailedCause::ForceCloseCommand as i32,
                    ..Default::default()
                },
            );
            let close = event(5, WorkflowExecutionTerminatedEventAttributes::default());
            RootBatch::ForceClose(2).validate(&[failed, close], status, 5, next)
        };
        let terminated = WorkflowExecutionStatus::Terminated;
        assert_eq!(check(terminated, "").unwrap(), RootBatch::Closed);
        assert!(check(terminated, "next").is_err());
        assert!(check(WorkflowExecutionStatus::TimedOut, "").is_err());
    }

    #[test]
    fn parent_force_close_must_reference_second_task() {
        let check = |scheduled, started| {
            let failed = event(
                9,
                WorkflowTaskFailedEventAttributes {
                    scheduled_event_id: scheduled,
                    started_event_id: started,
                    cause: WorkflowTaskFailedCause::ForceCloseCommand as i32,
                    ..Default::default()
                },
            );
            let close = event(10, WorkflowExecutionTerminatedEventAttributes::default());
            let status = WorkflowExecutionStatus::Terminated;
            RootBatch::ForceClose(7).validate(&[failed, close], status, 10, "")
        };
        assert_eq!(check(7, 8).unwrap(), RootBatch::Closed);
        assert!(check(2, 3).is_err());
        assert!(check(7, 3).is_err());
        assert!(check(2, 8).is_err());
    }

    #[test]
    fn started_timeout_requires_matching_force_close() {
        let status = WorkflowExecutionStatus::TimedOut;
        let check = |scheduled, started, cause: WorkflowTaskFailedCause, next: &str, link: &str| {
            let start = event(
                3,
                WorkflowTaskStartedEventAttributes {
                    scheduled_event_id: 2,
                    ..Default::default()
                },
            );
            let phase = RootBatch::RunTimeout.validate(&[start], status, 5, next)?;
            let failed = event(
                4,
                WorkflowTaskFailedEventAttributes {
                    scheduled_event_id: scheduled,
                    started_event_id: started,
                    cause: cause as i32,
                    ..Default::default()
                },
            );
            let close = event(
                5,
                WorkflowExecutionTimedOutEventAttributes {
                    retry_state: RetryState::RetryPolicyNotSet as i32,
                    new_execution_run_id: link.into(),
                },
            );
            phase.validate(&[failed, close], status, 5, next)
        };
        let force = WorkflowTaskFailedCause::ForceCloseCommand;
        assert_eq!(
            check(2, 3, force, "next", "next").unwrap(),
            RootBatch::CronTimeout
        );
        assert_eq!(check(2, 3, force, "", "").unwrap(), RootBatch::Closed);
        assert!(check(1, 3, force, "", "").is_err());
        assert!(check(2, 4, force, "", "").is_err());
        assert!(check(2, 3, WorkflowTaskFailedCause::Unspecified, "", "").is_err());
        assert!(check(2, 3, force, "other", "next").is_err());
        assert!(check(2, 3, force, "", "next").is_err());
        assert!(check(2, 3, force, "next", "").is_err());
    }

    #[test]
    fn run_timeout_requires_consistent_retry_state_and_link() {
        let check = |retry: RetryState, next: &str, expected: &str| {
            let close = event(
                3,
                WorkflowExecutionTimedOutEventAttributes {
                    retry_state: retry as i32,
                    new_execution_run_id: next.into(),
                },
            );
            RootBatch::RunTimeout.validate(&[close], WorkflowExecutionStatus::TimedOut, 3, expected)
        };
        let no_policy = RetryState::RetryPolicyNotSet;
        let exhausted = RetryState::MaximumAttemptsReached;
        assert_eq!(check(exhausted, "", "").unwrap(), RootBatch::Exhausted);
        assert_eq!(
            check(exhausted, "next", "next").unwrap(),
            RootBatch::CronExhausted
        );
        assert!(check(exhausted, "next", "").is_err());
        assert_eq!(check(no_policy, "", "").unwrap(), RootBatch::Closed);
        let retry = RetryState::InProgress;
        assert_eq!(check(retry, "next", "next").unwrap(), RootBatch::Closed);
        assert!(check(retry, "other", "next").is_err());
        assert_eq!(
            check(no_policy, "next", "next").unwrap(),
            RootBatch::CronTimeout
        );
        assert!(check(no_policy, "other", "next").is_err());
        assert!(check(RetryState::InProgress, "", "").is_err());
        let timeout = RetryState::Timeout;
        let listed = RetryState::NonRetryableFailure;
        assert_eq!(check(listed, "", "").unwrap(), RootBatch::NonRetryable);
        assert_eq!(
            check(listed, "next", "next").unwrap(),
            RootBatch::CronNonRetryable
        );
        assert!(check(listed, "next", "").is_err());
        assert_eq!(check(timeout, "", "").unwrap(), RootBatch::DeadlineTimeout);
        assert!(check(timeout, "next", "").is_err());
        assert!(check(timeout, "", "next").is_err());
        assert!(check(no_policy, "next", "").is_err());
        assert!(check(no_policy, "", "next").is_err());
    }

    #[test]
    fn outgoing_signal_requires_a_distinct_target_and_matching_completion() {
        let start = event(
            3,
            WorkflowTaskStartedEventAttributes {
                scheduled_event_id: 2,
                ..Default::default()
            },
        );
        let phase = RootBatch::TaskStart
            .validate(&[start], WorkflowExecutionStatus::Completed, 6, "")
            .unwrap();
        let info = WorkflowExecutionInfo {
            workflow_id: "sender".into(),
            namespace_id: "ns".into(),
            ..Default::default()
        };
        let check = |target: &str, namespace: &str, completion| {
            let batch = [
                event(
                    4,
                    WorkflowTaskCompletedEventAttributes {
                        scheduled_event_id: 2,
                        started_event_id: 3,
                        ..Default::default()
                    },
                ),
                event(
                    5,
                    SignalExternalWorkflowExecutionInitiatedEventAttributes {
                        workflow_task_completed_event_id: completion,
                        namespace_id: "ns".into(),
                        namespace: namespace.into(),
                        signal_name: "input".into(),
                        workflow_execution: Some(WorkflowExecution {
                            workflow_id: target.into(),
                            run_id: "b1817301-6884-4ed5-95a8-e267c9b60218".into(),
                        }),
                        ..Default::default()
                    },
                ),
                event(
                    6,
                    WorkflowExecutionCompletedEventAttributes {
                        workflow_task_completed_event_id: 4,
                        ..Default::default()
                    },
                ),
            ];
            phase.outgoing_close(&batch, &info, "local")
        };
        let valid = check("target", "local", 4).unwrap();
        assert_eq!(valid, RootBatch::OutgoingClosed);
        assert!(check("sender", "local", 4).is_err());
        assert!(check("target", "other", 4).is_err());
        assert!(check("target", "local", 3).is_err());
    }

    #[test]
    fn signal_requires_a_name_and_valid_origin() {
        let check = |name: &str, sender, status| {
            let signal = event(
                3,
                WorkflowExecutionSignaledEventAttributes {
                    signal_name: name.into(),
                    external_workflow_execution: sender,
                    ..Default::default()
                },
            );
            RootBatch::TaskStart.validate(&[signal], status, 6, "")
        };
        let status = WorkflowExecutionStatus::Completed;
        assert_eq!(
            check("input", None, status).unwrap(),
            RootBatch::InputReceived(2)
        );
        assert!(check("", None, status).is_err());
        assert!(check("input", Some(WorkflowExecution::default()), status).is_err());
        assert!(check("input", None, WorkflowExecutionStatus::Canceled).is_err());
    }

    #[test]
    fn canceled_signal_sender_starts_task_before_initiation() {
        let start = event(
            3,
            WorkflowTaskStartedEventAttributes {
                scheduled_event_id: 2,
                ..Default::default()
            },
        );
        let phase = RootBatch::TaskStart
            .validate(&[start], WorkflowExecutionStatus::Canceled, 6, "")
            .unwrap();
        assert_eq!(phase, RootBatch::TaskCompletion);
    }

    #[test]
    fn flushed_client_cancel_requires_the_first_completed_task() {
        let check = |started, external, last| {
            let done = event(
                4,
                WorkflowTaskCompletedEventAttributes {
                    scheduled_event_id: 2,
                    started_event_id: started,
                    ..Default::default()
                },
            );
            let request = event(
                5,
                WorkflowExecutionCancelRequestedEventAttributes {
                    external_initiated_event_id: external,
                    ..Default::default()
                },
            );
            let schedule = event(6, WorkflowTaskScheduledEventAttributes::default());
            RootBatch::TaskCompletion.validate(
                &[done, request, schedule],
                WorkflowExecutionStatus::Canceled,
                last,
                "",
            )
        };
        assert_eq!(check(3, 0, 9).unwrap(), RootBatch::TaskStart);
        assert!(check(2, 0, 9).is_err());
        assert!(check(3, 1, 9).is_err());
        assert!(check(3, 0, 8).is_err());
    }

    #[test]
    fn external_cancel_requires_complete_sender_and_initiation() {
        let check = |workflow: &str, run: &str, initiated, identity: &str| {
            let request = event(
                3,
                WorkflowExecutionCancelRequestedEventAttributes {
                    external_workflow_execution: Some(WorkflowExecution {
                        workflow_id: workflow.into(),
                        run_id: run.into(),
                    }),
                    external_initiated_event_id: initiated,
                    identity: identity.into(),
                    ..Default::default()
                },
            );
            RootBatch::cancel_request(&request)
        };
        let run = "f0000000-0000-4000-8000-000000000001";
        let service = "history-service";
        assert!(check("sender", run, 5, service).is_ok());
        assert!(check("sender", run, 1, service).is_err());
        assert!(check("sender", "invalid", 5, service).is_err());
        assert!(check("", run, 5, service).is_err());
        assert!(check("sender", run, 5, "client").is_err());
    }

    #[test]
    fn parent_close_requires_matching_child_start_and_root() {
        let sender = WorkflowExecution {
            workflow_id: "parent".into(),
            run_id: "f0000000-0000-4000-8000-000000000001".into(),
        };
        let mut info = WorkflowExecutionInfo {
            namespace_id: "ns".into(),
            parent_namespace_id: "ns".into(),
            parent_workflow_id: sender.workflow_id.clone(),
            parent_run_id: sender.run_id.clone(),
            root_workflow_id: sender.workflow_id.clone(),
            root_run_id: sender.run_id.clone(),
            parent_initiated_id: 5,
            parent_initiated_version: 1,
            ..Default::default()
        };
        let start = WorkflowExecutionStartedEventAttributes {
            parent_workflow_execution: Some(sender.clone()),
            root_workflow_execution: Some(sender.clone()),
            parent_workflow_namespace_id: "ns".into(),
            parent_initiated_event_id: 5,
            parent_initiated_event_version: 1,
            ..Default::default()
        };
        let mut request = WorkflowExecutionCancelRequestedEventAttributes {
            external_workflow_execution: Some(sender),
            identity: "history-service".into(),
            ..Default::default()
        };
        assert!(valid_cancel_parent(&info, &start, &request));
        let mut continued = start.clone();
        continued.continued_execution_run_id = "child-first".into();
        assert!(valid_child_parent(&info, &continued));
        continued.parent_initiated_event_version += 1;
        assert!(!valid_child_parent(&info, &continued));
        continued.parent_initiated_event_version -= 1;
        continued.continued_execution_run_id = info.parent_run_id.clone();
        assert!(!valid_child_parent(&info, &continued));
        request.external_initiated_event_id = 5;
        assert!(!valid_cancel_parent(&info, &start, &request));
        request.external_initiated_event_id = 0;
        info.parent_initiated_id = 6;
        assert!(!valid_cancel_parent(&info, &start, &request));
        info.parent_initiated_id = 5;
        info.root_run_id.clear();
        assert!(!valid_cancel_parent(&info, &start, &request));
        let mut nested = start;
        let root = WorkflowExecution {
            workflow_id: "grandparent".into(),
            run_id: "f0000000-0000-4000-8000-000000000002".into(),
        };
        nested.root_workflow_execution = Some(root.clone());
        info.root_run_id = root.run_id.clone();
        assert!(!valid_child_parent(&info, &nested));
        info.root_workflow_id = root.workflow_id.clone();
        assert!(valid_cancel_parent(&info, &nested, &request));
        request.external_workflow_execution = Some(root.clone());
        assert!(!valid_cancel_parent(&info, &nested, &request));
        nested.first_execution_run_id = root.run_id;
        assert!(!valid_child_parent(&info, &nested));
        nested.first_execution_run_id.clear();
        info.root_run_id = info.parent_run_id.clone();
        nested.root_workflow_execution.as_mut().unwrap().run_id = info.root_run_id.clone();
        assert!(!valid_child_parent(&info, &nested));
    }

    #[test]
    fn delayed_cancel_successful_sibling_checks_policy_instead_of_fixed_depth() {
        use temporal_proto::temporal::api::failure::v1::TimeoutFailureInfo;
        let policy = RetryPolicy {
            maximum_attempts: 5,
            ..Default::default()
        };
        let retry = |attempt, heartbeat| {
            let start = ActivityTaskStartedEventAttributes {
                attempt,
                last_failure: Some(Failure {
                    failure_info: Some(FailureInfo::TimeoutFailureInfo(TimeoutFailureInfo {
                        timeout_type: TimeoutType::Heartbeat as i32,
                        ..Default::default()
                    })),
                    ..Default::default()
                }),
                ..Default::default()
            };
            RootBatch::check_attempt(&start, Some(&policy), heartbeat)
        };
        assert!(retry(2, true).is_ok());
        assert!(retry(5, true).is_ok());
        assert!(retry(1, true).is_err());
        assert!(retry(6, true).is_err());
        assert!(retry(2, false).is_err());
    }

    #[test]
    fn delayed_cancel_parallel_timeout_checks_links_with_optional_details() {
        use crate::time::Duration;
        use temporal_proto::temporal::api::common::v1::Payloads;
        use temporal_proto::temporal::api::failure::v1::TimeoutFailureInfo;

        let stamp = |seconds| prost_types::Timestamp { seconds, nanos: 0 };
        let check = |id, link, at, details: bool, same: bool, attempt, limit, cause: bool| {
            let mut replay = TerminalReplay::default();
            let policy = RetryPolicy {
                maximum_attempts: limit,
                initial_interval: Some(prost_types::Duration { seconds: 1, nanos: 0 }),
                backoff_coefficient: 2.0,
                ..Default::default()
            };
            replay.results.insert(5, (Some(policy), true));
            replay.results.insert(6, (None, false));
            replay.deadlines.insert(
                5,
                ActivityDeadlines {
                    scheduled: stamp(1),
                    heartbeat: Duration::from_secs(2),
                    limit: Duration::from_secs(10),
                    budget: Duration::from_secs(30),
                },
            );
            let mut prior = Failure {
                failure_info: Some(FailureInfo::ApplicationFailureInfo(Default::default())),
                ..Default::default()
            };
            let mut start = event(
                7,
                ActivityTaskStartedEventAttributes {
                    scheduled_event_id: 5,
                    attempt,
                    last_failure: cause.then(|| prior.clone()),
                    ..Default::default()
                },
            );
            start.event_time = Some(stamp(3));
            if !same {
                prior.message = "other attempt".into();
            }
            let timeout = TimeoutFailureInfo {
                timeout_type: TimeoutType::Heartbeat as i32,
                last_heartbeat_details: details.then(|| Payloads {
                    payloads: vec![Default::default()],
                }),
            };
            let mut end = event(
                8,
                ActivityTaskTimedOutEventAttributes {
                    scheduled_event_id: id,
                    started_event_id: link,
                    retry_state: RetryState::MaximumAttemptsReached as i32,
                    failure: Some(Failure {
                        cause: cause.then(|| Box::new(prior)),
                        failure_info: Some(FailureInfo::TimeoutFailureInfo(timeout)),
                        ..Default::default()
                    }),
                },
            );
            end.event_time = Some(stamp(at));
            let next = event(9, WorkflowTaskScheduledEventAttributes::default());
            replay.timeout_batch(&[start, end, next], None)
        };
        let retry = |id, link, at, details, same| check(id, link, at, details, same, 2, 2, true);
        assert_eq!(retry(5, 7, 5, true, true).unwrap(), RootBatch::Parallel(Some(9)));
        assert!(retry(6, 7, 5, true, true).is_err());
        assert!(retry(5, 6, 5, true, true).is_err());
        assert!(retry(5, 7, 4, true, true).is_err());
        assert!(retry(5, 7, 5, false, true).is_ok());
        assert!(retry(5, 7, 4, false, true).is_err());
        assert!(retry(5, 7, 5, true, false).is_err());
        let bare = |attempt, limit, cause| check(5, 7, 5, false, true, attempt, limit, cause);
        assert!(bare(1, 1, false).is_ok());
        assert!(bare(1, 1, true).is_err());
        assert!(bare(1, 2, false).is_err());
        assert!(bare(2, 2, false).is_err());
        assert!(bare(0, 0, false).is_err());
    }

    #[test]
    fn delayed_cancel_timeout_requires_retry_cause_links_and_budget() {
        use temporal_proto::temporal::api::failure::v1::TimeoutFailureInfo;

        let stamp = |seconds| Some(prost_types::Timestamp { seconds, nanos: 0 });
        let seconds = |seconds| Some(prost_types::Duration { seconds, nanos: 0 });
        let mut schedule = event(
            5,
            ActivityTaskScheduledEventAttributes {
                start_to_close_timeout: seconds(1),
                schedule_to_close_timeout: seconds(10),
                retry_policy: Some(RetryPolicy {
                    maximum_attempts: 3,
                    initial_interval: seconds(1),
                    backoff_coefficient: 2.0,
                    ..Default::default()
                }),
                ..Default::default()
            },
        );
        schedule.event_time = stamp(1);
        let failure = |kind: TimeoutType| Failure {
            failure_info: Some(FailureInfo::TimeoutFailureInfo(TimeoutFailureInfo {
                timeout_type: kind as i32,
                ..Default::default()
            })),
            ..Default::default()
        };
        let check = |attempt, link, at, kind: TimeoutType, state: RetryState, cause| {
            let prior = failure(TimeoutType::StartToClose);
            let mut start = event(
                6,
                ActivityTaskStartedEventAttributes {
                    scheduled_event_id: 5,
                    attempt,
                    last_failure: Some(prior.clone()),
                    ..Default::default()
                },
            );
            start.event_time = stamp(7);
            let mut terminal = failure(kind);
            if cause {
                terminal.cause = Some(Box::new(prior));
            }
            let mut end = event(
                7,
                ActivityTaskTimedOutEventAttributes {
                    scheduled_event_id: 5,
                    started_event_id: link,
                    failure: Some(terminal),
                    retry_state: state as i32,
                    ..Default::default()
                },
            );
            end.event_time = stamp(at);
            let picked = (attempt > 0).then_some(&*start);
            TerminalReplay::terminal_timeout(&schedule, picked, &end).is_ok()
        };
        let exhausted = RetryState::MaximumAttemptsReached;
        let limit = TimeoutType::StartToClose;
        let expiry = TimeoutType::ScheduleToClose;
        let timeout = RetryState::Timeout;
        assert!(check(3, 6, 8, limit, exhausted, true));
        assert!(!check(2, 6, 8, limit, exhausted, true));
        assert!(!check(3, 0, 8, limit, exhausted, true));
        assert!(!check(3, 6, 8, limit, exhausted, false));
        assert!(check(2, 6, 10, expiry, timeout, true));
        assert!(!check(2, 6, 9, expiry, timeout, true));
        assert!(check(0, 0, 11, expiry, timeout, true));
        assert!(!check(0, 0, 10, expiry, timeout, true));
        assert!(!check(0, 6, 11, expiry, timeout, true));
    }

    #[test]
    fn delayed_cancel_requires_unexpired_backoff() {
        use temporal_proto::temporal::server::api::persistence::v1::ActivityInfo;

        let stamp = |seconds| Some(prost_types::Timestamp { seconds, nanos: 0 });
        let schedule = HistoryEvent {
            event_id: 15,
            event_time: stamp(1),
            version: 2,
            event_type: EventType::ActivityTaskScheduled as i32,
            attributes: Some(
                ActivityTaskScheduledEventAttributes {
                    start_to_close_timeout: Some(prost_types::Duration { seconds: 2, nanos: 0 }),
                    retry_policy: Some(RetryPolicy {
                        initial_interval: Some(prost_types::Duration { seconds: 2, nanos: 0 }),
                        backoff_coefficient: 2.0,
                        maximum_attempts: 2,
                        ..Default::default()
                    }),
                    ..Default::default()
                }
                .into_attributes(),
            ),
            ..Default::default()
        };
        let info = WorkflowExecutionInfo {
            close_time: stamp(4),
            ..Default::default()
        };
        let mut row = ActivityInfo {
            scheduled_event_id: 15,
            scheduled_event_batch_id: 12,
            scheduled_time: stamp(5),
            first_scheduled_time: stamp(1),
            version: 2,
            attempt: 2,
            has_retry_policy: true,
            retry_maximum_attempts: 2,
            start_version: crate::constants::EMPTY_VERSION,
            started_identity: "worker".into(),
            retry_last_worker_identity: "worker".into(),
            last_heartbeat_update_time: stamp(2),
            last_heartbeat_details: Some(Default::default()),
            last_attempt_complete_time: stamp(3),
            retry_last_failure: Some(Failure {
                failure_info: Some(FailureInfo::ApplicationFailureInfo(Default::default())),
                ..Default::default()
            }),
            ..Default::default()
        };
        let valid = |row: &ActivityInfo, closing| {
            TerminalReplay::pending_activity(row, &schedule, 12, closing, &info).is_ok()
        };
        assert!(valid(&row, false));
        assert!(!valid(&row, true));
        row.scheduled_time = stamp(4);
        assert!(!valid(&row, false));
        row.scheduled_time = stamp(5);
        row.attempt = 3;
        assert!(!valid(&row, false));
        row.attempt = 2;
        row.last_attempt_complete_time = stamp(1);
        assert!(!valid(&row, false));
        row.last_attempt_complete_time = stamp(3);
        row.last_heartbeat_details = None;
        assert!(!valid(&row, false));
        row.last_heartbeat_update_time = None;
        assert!(valid(&row, false));
        row.last_attempt_complete_time = None;
        assert!(!valid(&row, false));
        let timeout = |kind: TimeoutType| {
            use temporal_proto::temporal::api::failure::v1::TimeoutFailureInfo;
            Some(Failure {
                failure_info: Some(FailureInfo::TimeoutFailureInfo(TimeoutFailureInfo {
                    timeout_type: kind as i32,
                    ..Default::default()
                })),
                ..Default::default()
            })
        };
        row.retry_last_failure = timeout(TimeoutType::ScheduleToClose);
        assert!(!valid(&row, false));
        row.retry_last_failure = timeout(TimeoutType::StartToClose);
        assert!(valid(&row, false));
        row.scheduled_time = stamp(7);
        assert!(!valid(&row, false));
        row.scheduled_time = stamp(5);
        row.retry_expiration_time = stamp(4);
        assert!(!valid(&row, false));
        row.retry_expiration_time = None;
        row.retry_last_failure = None;
        assert!(!valid(&row, false));
    }

    #[test]
    fn delayed_cancel_matches_buffered_results_to_live_task() {
        let check = |task, result, started| {
            let mut replay = TerminalReplay::default();
            replay.results.insert(5, (None, false));
            replay.results.insert(6, (None, false));
            let snapshot = WorkflowMutableState {
                next_event_id: 20,
                ..Default::default()
            };
            let start = event(
                10,
                WorkflowTaskStartedEventAttributes {
                    scheduled_event_id: task,
                    ..Default::default()
                },
            );
            let status = WorkflowExecutionStatus::Canceled;
            let phase = replay.advance(RootBatch::Parallel(Some(9)), &[start], None, &snapshot, status)?;
            let pick = |id, scheduled_event_id| {
                event(
                    id,
                    ActivityTaskStartedEventAttributes {
                        scheduled_event_id,
                        attempt: 1,
                        ..Default::default()
                    },
                )
            };
            let finish = |id, scheduled_event_id, started_event_id| {
                event(
                    id,
                    ActivityTaskCompletedEventAttributes {
                        scheduled_event_id,
                        started_event_id,
                        ..Default::default()
                    },
                )
            };
            let batch = [
                event(
                    11,
                    WorkflowTaskCompletedEventAttributes {
                        scheduled_event_id: 9,
                        started_event_id: 10,
                        ..Default::default()
                    },
                ),
                pick(12, 6),
                pick(13, 5),
                finish(14, 6, 12),
                finish(15, result, started),
                event(16, WorkflowTaskScheduledEventAttributes::default()),
            ];
            replay.advance(phase, &batch, None, &snapshot, status)
        };
        assert_eq!(check(9, 5, 13).unwrap(), RootBatch::InputReceived(16));
        assert!(check(8, 5, 13).is_err());
        assert!(check(9, 6, 12).is_err());
        assert!(check(9, 5, 12).is_err());
    }

    #[test]
    fn delayed_cancel_requires_transient_start_evidence() {
        use temporal_proto::temporal::server::api::persistence::v1::ActivityInfo;

        let stamp = |seconds| Some(prost_types::Timestamp { seconds, nanos: 0 });
        let schedule = HistoryEvent {
            event_id: 13,
            event_time: stamp(1),
            version: 2,
            ..Default::default()
        };
        let info = WorkflowExecutionInfo {
            close_time: stamp(4),
            ..Default::default()
        };
        let mut row = ActivityInfo {
            scheduled_event_id: 13,
            scheduled_event_batch_id: 12,
            scheduled_time: stamp(1),
            first_scheduled_time: stamp(1),
            version: 2,
            attempt: 1,
            has_retry_policy: true,
            started_event_id: crate::constants::TRANSIENT_EVENT_ID,
            start_version: 2,
            started_time: stamp(2),
            started_identity: "worker".into(),
            retry_last_worker_identity: "worker".into(),
            request_id: "ef000000-0000-4000-8000-000000000001".into(),
            last_heartbeat_update_time: stamp(3),
            last_heartbeat_details: Some(Default::default()),
            ..Default::default()
        };
        let valid = |row: &ActivityInfo, closing| {
            TerminalReplay::pending_activity(row, &schedule, 12, closing, &info).is_ok()
        };
        assert!(valid(&row, false));
        assert!(!valid(&row, true));
        row.last_heartbeat_update_time = stamp(5);
        assert!(!valid(&row, false));
        row.last_heartbeat_update_time = stamp(3);
        row.started_event_id = 14;
        assert!(!valid(&row, false));
        row.started_event_id = crate::constants::TRANSIENT_EVENT_ID;
        row.last_heartbeat_details = None;
        assert!(!valid(&row, false));
    }

    #[test]
    fn delayed_cancel_checks_timer_links_and_work_counts() {
        let timer = event(
            8,
            TimerStartedEventAttributes {
                timer_id: "fire".into(),
                ..Default::default()
            },
        );
        let check = |id: &str, started, count| {
            let mut replay = TerminalReplay {
                timers: 1,
                ..Default::default()
            };
            let snapshot = WorkflowMutableState {
                execution_info: Some(WorkflowExecutionInfo {
                    user_timer_count: count,
                    ..Default::default()
                }),
                next_event_id: 14,
                ..Default::default()
            };
            let fire = event(
                9,
                TimerFiredEventAttributes {
                    timer_id: id.into(),
                    started_event_id: started,
                },
            );
            let schedule = event(10, WorkflowTaskScheduledEventAttributes::default());
            let phase = replay.advance(
                RootBatch::TimerFire,
                &[fire, schedule],
                Some(&timer),
                &snapshot,
                WorkflowExecutionStatus::Canceled,
            )?;
            let start = event(
                11,
                WorkflowTaskStartedEventAttributes {
                    scheduled_event_id: 10,
                    ..Default::default()
                },
            );
            let phase = replay.advance(phase, &[start], None, &snapshot, WorkflowExecutionStatus::Canceled)?;
            let done = event(
                12,
                WorkflowTaskCompletedEventAttributes {
                    scheduled_event_id: 10,
                    started_event_id: 11,
                    ..Default::default()
                },
            );
            let close = event(
                13,
                WorkflowExecutionCanceledEventAttributes {
                    workflow_task_completed_event_id: 12,
                    ..Default::default()
                },
            );
            replay.advance(phase, &[done, close], None, &snapshot, WorkflowExecutionStatus::Canceled)
        };
        assert_eq!(check("fire", 8, 1).unwrap(), RootBatch::Closed);
        assert!(check("other", 8, 1).is_err());
        assert!(check("fire", 7, 1).is_err());
        assert!(check("fire", 8, 2).is_err());
    }

    #[test]
    fn delayed_cancel_replay_requires_drained_activity_results() {
        let check = |count, leftover, pending| {
            let mut replay = TerminalReplay {
                activities: 3,
                timers: 1,
                parallel_timeout_seen: true,
                pending,
                ..Default::default()
            };
            if leftover {
                replay.results.insert(5, (None, false));
            }
            let snapshot = WorkflowMutableState {
                execution_info: Some(WorkflowExecutionInfo {
                    user_timer_count: 1,
                    activity_count: count,
                    ..Default::default()
                }),
                next_event_id: 26,
                ..Default::default()
            };
            let done = event(
                24,
                WorkflowTaskCompletedEventAttributes {
                    scheduled_event_id: 18,
                    started_event_id: 23,
                    ..Default::default()
                },
            );
            let close = event(
                25,
                WorkflowExecutionCompletedEventAttributes {
                    workflow_task_completed_event_id: 24,
                    ..Default::default()
                },
            );
            replay.advance(
                RootBatch::InputCompletion(18),
                &[done, close],
                None,
                &snapshot,
                WorkflowExecutionStatus::Completed,
            )
        };
        assert_eq!(check(3, false, 0).unwrap(), RootBatch::Closed);
        assert!(check(2, false, 0).is_err());
        assert!(check(3, true, 0).is_err());
        assert!(check(3, false, 1).is_err());
    }

    #[test]
    fn delayed_cancel_replay_checks_non_cancel_terminal_evidence() {
        let check = |status, link, seen, retry: RetryState, failure| {
            let mut replay = TerminalReplay {
                parallel_timeout_seen: seen,
                ..Default::default()
            };
            let snapshot = WorkflowMutableState {
                execution_info: Some(WorkflowExecutionInfo::default()),
                next_event_id: 15,
                ..Default::default()
            };
            let done = event(13, WorkflowTaskCompletedEventAttributes {
                scheduled_event_id: 9,
                started_event_id: 12,
                ..Default::default()
            });
            let end = event(14, WorkflowExecutionFailedEventAttributes {
                workflow_task_completed_event_id: link,
                retry_state: retry as i32,
                failure,
                ..Default::default()
            });
            replay.advance(RootBatch::InputCompletion(9), &[done, end], None, &snapshot, status)
        };
        let failed = WorkflowExecutionStatus::Failed;
        let policy = RetryState::RetryPolicyNotSet;
        let cause = || Some(Failure::default());
        assert_eq!(check(failed, 13, true, policy, cause()).unwrap(), RootBatch::Closed);
        assert!(check(WorkflowExecutionStatus::Completed, 13, true, policy, cause()).is_err());
        assert!(check(failed, 12, true, policy, cause()).is_err());
        assert!(check(failed, 13, false, policy, cause()).is_err());
        assert!(check(failed, 13, true, RetryState::InProgress, cause()).is_err());
        assert!(check(failed, 13, true, policy, None).is_err());
    }

    #[test]
    fn client_cancel_rejects_partial_requests_and_wrong_schedule() {
        let status = WorkflowExecutionStatus::Canceled;
        let check = |external, scheduled| {
            let request = event(
                3,
                WorkflowExecutionCancelRequestedEventAttributes {
                    external_initiated_event_id: external,
                    ..Default::default()
                },
            );
            let phase = RootBatch::TaskStart.validate(&[request], status, 6, "")?;
            let start = event(
                4,
                WorkflowTaskStartedEventAttributes {
                    scheduled_event_id: scheduled,
                    ..Default::default()
                },
            );
            phase.validate(&[start], status, 6, "")
        };
        assert_eq!(check(0, 2).unwrap(), RootBatch::InputCompletion(2));
        assert!(check(1, 2).is_err());
        assert!(check(0, 3).is_err());
    }

    #[test]
    fn canceled_tail_requires_matching_completion_and_no_successor() {
        let check = |completion, successor: &str| {
            let done = event(
                4,
                WorkflowTaskCompletedEventAttributes {
                    scheduled_event_id: 2,
                    started_event_id: 3,
                    ..Default::default()
                },
            );
            let close = event(
                5,
                WorkflowExecutionCanceledEventAttributes {
                    workflow_task_completed_event_id: completion,
                    ..Default::default()
                },
            );
            RootBatch::TaskCompletion.validate(
                &[done, close],
                WorkflowExecutionStatus::Canceled,
                5,
                successor,
            )
        };
        assert_eq!(check(4, "").unwrap(), RootBatch::Closed);
        assert!(check(3, "").is_err());
        assert!(check(4, "next").is_err());
    }

    #[test]
    fn cron_type_match_precedes_exhaustion() {
        use temporal_proto::temporal::api::failure::v1::ApplicationFailureInfo;

        let mut start = WorkflowExecutionStartedEventAttributes {
            attempt: 2,
            retry_policy: Some(temporal_proto::temporal::api::common::v1::RetryPolicy {
                maximum_attempts: 2,
                non_retryable_error_types: vec![
                    "TemporalTimeout:StartToClose".into(),
                    "CronFailure".into(),
                ],
                ..Default::default()
            }),
            ..Default::default()
        };
        let state = |run: &WorkflowExecutionStartedEventAttributes, kind: &str| {
            let app = ApplicationFailureInfo {
                r#type: kind.into(),
                ..Default::default()
            };
            let failure = Failure {
                failure_info: Some(FailureInfo::ApplicationFailureInfo(app)),
                ..Default::default()
            };
            cron_retry_state(run, Some(&failure))
        };
        let blocked = RetryState::NonRetryableFailure;
        assert_eq!(cron_retry_state(&start, None), blocked);
        assert_eq!(state(&start, "CronFailure"), blocked);
        let exhausted = RetryState::MaximumAttemptsReached;
        assert_eq!(state(&start, "cronfailure"), exhausted);
        start.attempt = 1;
        assert_eq!(state(&start, "cronfailure"), RetryState::InProgress);
        assert_eq!(state(&start, "CronFailure"), blocked);
    }

    #[test]
    fn cron_retry_boundary_uses_the_policy_limit() {
        let mut run = WorkflowExecutionStartedEventAttributes {
            initiator: ContinueAsNewInitiator::Retry as i32,
            cron_schedule: "@every 3s".into(),
            continued_execution_run_id: "previous".into(),
            continued_failure: Some(Default::default()),
            first_workflow_task_backoff: Some(prost_types::Duration {
                seconds: 1,
                nanos: 0,
            }),
            ..Default::default()
        };
        for limit in [4, 7, 100, i32::MAX] {
            run.retry_policy = Some(temporal_proto::temporal::api::common::v1::RetryPolicy {
                maximum_attempts: limit,
                ..Default::default()
            });
            run.attempt = limit - 1;
            assert!(cron_run(&run));
            assert_eq!(cron_retry_state(&run, None), RetryState::InProgress);
            run.attempt = limit;
            assert!(cron_run(&run));
            assert_eq!(
                cron_retry_state(&run, None),
                RetryState::MaximumAttemptsReached
            );
            run.retry_policy.as_mut().unwrap().maximum_attempts = limit - 1;
            assert!(!cron_run(&run));
        }
        run.retry_policy.as_mut().unwrap().maximum_attempts = 0;
        assert!(cron_run(&run));
        assert_eq!(cron_retry_state(&run, None), RetryState::InProgress);
        run.retry_policy.as_mut().unwrap().maximum_attempts = -1;
        assert!(!cron_run(&run));
    }

    #[test]
    fn unlimited_cron_retry_cannot_reset_by_exhaustion() {
        let prior = WorkflowExecutionStartedEventAttributes {
            initiator: ContinueAsNewInitiator::Retry as i32,
            attempt: 8,
            cron_schedule: "@every 3s".into(),
            continued_execution_run_id: "previous".into(),
            continued_failure: Some(Default::default()),
            first_workflow_task_backoff: Some(prost_types::Duration {
                seconds: 2,
                nanos: 0,
            }),
            retry_policy: Some(Default::default()),
            ..Default::default()
        };
        let mut child = WorkflowExecutionStartedEventAttributes {
            attempt: 9,
            continued_execution_run_id: "prior".into(),
            ..prior.clone()
        };
        assert!(unlimited_cron_retry(&child));
        assert!(follows_cron_failure(&prior, &child));
        child.attempt = 1;
        child.initiator = ContinueAsNewInitiator::CronSchedule as i32;
        assert!(!follows_cron_failure(&prior, &child));
        let mut absent = prior;
        absent.retry_policy = None;
        assert!(!unlimited_cron_retry(&absent));
        let state = cron_retry_state(&absent, None);
        assert_eq!(state, RetryState::RetryPolicyNotSet);
    }

    #[test]
    fn retry_precedes_cron_until_maximum_attempts() {
        let root = WorkflowExecutionStartedEventAttributes {
            initiator: ContinueAsNewInitiator::CronSchedule as i32,
            attempt: 1,
            cron_schedule: "@every 3s".into(),
            retry_policy: Some(temporal_proto::temporal::api::common::v1::RetryPolicy {
                maximum_attempts: 2,
                ..Default::default()
            }),
            first_workflow_task_backoff: Some(prost_types::Duration {
                seconds: 1,
                nanos: 0,
            }),
            ..Default::default()
        };
        let retry = WorkflowExecutionStartedEventAttributes {
            initiator: ContinueAsNewInitiator::Retry as i32,
            attempt: 2,
            continued_execution_run_id: "root".into(),
            continued_failure: Some(Default::default()),
            ..root.clone()
        };
        let mut next = WorkflowExecutionStartedEventAttributes {
            continued_execution_run_id: "retry".into(),
            continued_failure: Some(Default::default()),
            ..root.clone()
        };
        assert!(follows_cron_failure(&root, &retry));
        assert!(!follows_cron_failure(&root, &next));
        assert!(!follows_cron_failure(&retry, &retry));
        assert!(follows_cron_failure(&retry, &next));
        next.retry_policy = None;
        assert!(!follows_cron_failure(&retry, &next));

        let mut second = retry;
        second.retry_policy.as_mut().unwrap().maximum_attempts = 3;
        let third = WorkflowExecutionStartedEventAttributes {
            attempt: 3,
            continued_execution_run_id: "second".into(),
            ..second.clone()
        };
        next.retry_policy = second.retry_policy.clone();
        next.continued_execution_run_id = "third".into();
        assert!(follows_cron_failure(&second, &third));
        assert!(!follows_cron_failure(&second, &second));
        assert!(!follows_cron_failure(&second, &next));
        assert!(follows_cron_failure(&third, &next));
        let incoming = WorkflowExecutionInfo {
            attempt: 2,
            retry_maximum_attempts: 3,
            last_running_clock: 20,
            new_execution_run_id: "third".into(),
            ..Default::default()
        };
        let mut owner = WorkflowExecutionInfo {
            attempt: 1,
            has_retry_policy: true,
            retry_maximum_attempts: 3,
            last_running_clock: 40,
            ..Default::default()
        };
        assert!(missing_cron_retry(&incoming, &second, &owner, &next));
        owner.last_running_clock = 20;
        assert!(!missing_cron_retry(&incoming, &second, &owner, &next));
        owner.last_running_clock = 40;
        next.continued_execution_run_id = "other".into();
        assert!(!missing_cron_retry(&incoming, &second, &owner, &next));
        let mut first = WorkflowExecutionInfo {
            attempt: 1,
            retry_maximum_attempts: 2,
            new_execution_run_id: "second".into(),
            last_running_clock: 10,
            ..Default::default()
        };
        next.continued_execution_run_id = "second".into();
        next.retry_policy = root.retry_policy.clone();
        owner.retry_maximum_attempts = 2;
        assert!(!missing_cron_retry(&first, &root, &owner, &next));
        first.parent_workflow_id = "parent".into();
        assert!(missing_cron_retry(&first, &root, &owner, &next));
        owner.attempt = 2;
        assert!(!missing_cron_retry(&first, &root, &owner, &next));
    }

    #[test]
    fn cron_timeout_requires_start_to_close_and_retains_result() {
        use temporal_proto::temporal::api::failure::v1::{Failure, TimeoutFailureInfo};

        let prior = WorkflowExecutionStartedEventAttributes {
            cron_schedule: "@every 3s".into(),
            last_completion_result: Some(Default::default()),
            ..Default::default()
        };
        let mut child = WorkflowExecutionStartedEventAttributes {
            initiator: ContinueAsNewInitiator::CronSchedule as i32,
            attempt: 1,
            continued_execution_run_id: "previous".into(),
            first_workflow_task_backoff: Some(prost_types::Duration {
                seconds: 1,
                nanos: 0,
            }),
            ..prior.clone()
        };
        let failure = |kind: TimeoutType| Failure {
            failure_info: Some(FailureInfo::TimeoutFailureInfo(TimeoutFailureInfo {
                timeout_type: kind as i32,
                ..Default::default()
            })),
            ..Default::default()
        };
        assert!(!follows_cron_timeout(&prior, &child));
        child.continued_failure = Some(failure(TimeoutType::Heartbeat));
        assert!(!follows_cron_timeout(&prior, &child));
        child.continued_failure = Some(failure(TimeoutType::StartToClose));
        assert!(follows_cron_timeout(&prior, &child));
        child.last_completion_result = None;
        assert!(!follows_cron_timeout(&prior, &child));
    }

    #[test]
    fn delayed_cron_root_requires_schedule_and_successor() {
        let mut attrs = WorkflowExecutionStartedEventAttributes {
            initiator: ContinueAsNewInitiator::CronSchedule as i32,
            cron_schedule: "@every 3s".into(),
            attempt: 1,
            first_workflow_task_backoff: Some(prost_types::Duration {
                seconds: 2,
                nanos: 0,
            }),
            ..Default::default()
        };
        let check = |attrs, next: &str| {
            let status = WorkflowExecutionStatus::Completed;
            RootBatch::Start.validate(&[event(1, attrs)], status, 5, next)
        };
        assert_eq!(
            check(attrs.clone(), "next").unwrap(),
            RootBatch::DelayedSchedule
        );
        assert!(check(attrs.clone(), "").is_err());
        attrs.attempt = 2;
        assert!(check(attrs.clone(), "next").is_err());
        attrs.attempt = 1;
        attrs.cron_schedule.clear();
        assert!(check(attrs, "next").is_err());
    }

    #[test]
    fn reject_inconsistent_snapshot_successors() {
        let done = event(
            4,
            WorkflowTaskCompletedEventAttributes {
                scheduled_event_id: 2,
                started_event_id: 3,
                ..Default::default()
            },
        );
        let check = |id: &str, state: RetryState, expected: &str| {
            let close = event(
                5,
                WorkflowExecutionFailedEventAttributes {
                    workflow_task_completed_event_id: 4,
                    new_execution_run_id: id.into(),
                    retry_state: state as i32,
                    ..Default::default()
                },
            );
            RootBatch::TaskCompletion.validate(
                &[done.clone(), close],
                WorkflowExecutionStatus::Failed,
                5,
                expected,
            )
        };
        assert_eq!(
            check("next", RetryState::InProgress, "next").unwrap(),
            RootBatch::Closed
        );
        assert!(check("next", RetryState::InProgress, "other").is_err());
        assert!(check("", RetryState::InProgress, "").is_err());
        assert!(check("next", RetryState::Unspecified, "next").is_err());
        assert!(check("next", RetryState::RetryPolicyNotSet, "next").is_err());
        assert_eq!(
            check("", RetryState::NonRetryableFailure, "").unwrap(),
            RootBatch::Closed
        );
        let orphan = event(
            5,
            WorkflowExecutionContinuedAsNewEventAttributes {
                workflow_task_completed_event_id: 4,
                ..Default::default()
            },
        );
        assert!(
            RootBatch::TaskCompletion
                .validate(
                    &[done, orphan],
                    WorkflowExecutionStatus::ContinuedAsNew,
                    5,
                    ""
                )
                .is_err()
        );
    }

    #[test]
    fn reject_broken_links_and_boundaries_after_many_tasks() {
        let status = WorkflowExecutionStatus::Completed;
        let schedule = |id| event(id, WorkflowTaskScheduledEventAttributes::default());
        let start = |id, scheduled| {
            event(
                id,
                WorkflowTaskStartedEventAttributes {
                    scheduled_event_id: scheduled,
                    ..Default::default()
                },
            )
        };
        let done = |id, scheduled, started| {
            event(
                id,
                WorkflowTaskCompletedEventAttributes {
                    scheduled_event_id: scheduled,
                    started_event_id: started,
                    ..Default::default()
                },
            )
        };
        let last = 3 * 64 + 2;
        let mut phase = RootBatch::Start
            .validate(
                &[
                    event(1, WorkflowExecutionStartedEventAttributes::default()),
                    schedule(2),
                ],
                status,
                last,
                "",
            )
            .unwrap();
        for scheduled in (2..last).step_by(3) {
            let started = scheduled + 1;
            let completed = scheduled + 2;
            assert!(
                phase
                    .validate(&[start(started, scheduled - 1)], status, last, "")
                    .is_err()
            );
            phase = phase
                .validate(&[start(started, scheduled)], status, last, "")
                .unwrap();
            let valid = done(completed, scheduled, started);
            assert!(phase.validate(&[], status, last, "").is_err());
            assert!(
                phase
                    .validate(std::slice::from_ref(&valid), status, last, "")
                    .is_err()
            );
            for bad in [
                done(completed, scheduled - 1, started),
                done(completed, scheduled, started - 1),
            ] {
                assert!(
                    phase
                        .validate(&[bad, schedule(completed + 1)], status, last, "")
                        .is_err()
                );
            }
            let close = |link, successor: &str| {
                event(
                    completed + 1,
                    WorkflowExecutionCompletedEventAttributes {
                        workflow_task_completed_event_id: link,
                        new_execution_run_id: successor.into(),
                        ..Default::default()
                    },
                )
            };
            if completed + 1 == last {
                for bad in [
                    schedule(last),
                    close(completed - 1, ""),
                    close(completed, "successor"),
                ] {
                    assert!(
                        phase
                            .validate(&[valid.clone(), bad], status, last, "")
                            .is_err()
                    );
                }
                let terminal = [valid, close(completed, "")];
                assert!(
                    phase
                        .validate(&terminal, WorkflowExecutionStatus::Failed, last, "")
                        .is_err()
                );
                phase = phase.validate(&terminal, status, last, "").unwrap();
                assert!(phase.validate(&terminal, status, last, "").is_err());
            } else {
                assert!(
                    phase
                        .validate(&[valid.clone(), close(completed, "")], status, last, "")
                        .is_err()
                );
                phase = phase
                    .validate(&[valid, schedule(completed + 1)], status, last, "")
                    .unwrap();
            }
        }
        assert_eq!(phase, RootBatch::Closed);
    }
}
