//! Validation and defaults of command attributes (`command_attr_validator.go`).
//!
//! Search attributes are recorded as they come: the engine has neither a mapper nor a validator.
use super::commands::{Limits, Step, Stop, check, fail};
use super::*;
use crate::time::{Duration, from_proto_duration, to_proto_duration};
use temporal_common::backoff::cron;
use temporal_common::error::ErrorKind;
use temporal_common::retry_policy;
use temporal_common::timestamp::validate_and_cap;
use temporal_common::tqid;
use temporal_proto::temporal::api::command::v1::{
    ContinueAsNewWorkflowExecutionCommandAttributes, ScheduleActivityTaskCommandAttributes,
    StartChildWorkflowExecutionCommandAttributes, StartTimerCommandAttributes,
};
use temporal_proto::temporal::api::enums::v1::{
    ParentClosePolicy, TaskQueueKind, WorkflowTaskFailedCause as Cause,
};
use temporal_proto::temporal::api::taskqueue::v1::TaskQueue;
use temporal_validation::{defaults, priorities};

const MAX_WORKFLOW_TASK_TIMEOUT: Duration = Duration::from_secs(120);

pub(super) fn timer_id(id: &str, command: &str, cause: Cause, limit: i64) -> Step {
    if id.is_empty() {
        return Err(fail(cause, format!("TimerId is not set on {command}.")));
    }
    if id.len() as i64 > limit {
        return Err(fail(
            cause,
            format!(
                "TimerId on {command} exceeds length limit. TimerId={id} Length={} Limit={limit}",
                id.len()
            ),
        ));
    }
    Ok(())
}

pub(super) fn start_timer(command: &mut StartTimerCommandAttributes, limit: i64) -> Step {
    let cause = Cause::BadStartTimerAttributes;
    timer_id(&command.timer_id, "StartTimerCommand", cause, limit)?;
    validate_and_cap(command.start_to_fire_timeout.as_mut()).map_err(|error| {
        fail(
            cause,
            format!(
                "An invalid StartToFireTimeout is set on StartTimerCommand: {error}. TimerId={}",
                command.timer_id
            ),
        )
    })
}

/// The first of `value` and `limit` that is set, or the smaller one if both are.
pub(super) fn capped(value: Duration, limit: Duration) -> Duration {
    if value.is_zero() || (!limit.is_zero() && value > limit) {
        limit
    } else {
        value
    }
}

/// `overrideWorkflowTaskTimeout`.
pub(super) fn task_timeout(task: Duration, run: Duration, default: Duration) -> Duration {
    let task = if task.is_zero() { default } else { task };
    let task = task.min(MAX_WORKFLOW_TASK_TIMEOUT);
    if run.is_zero() { task } else { task.min(run) }
}

const FAIRNESS_PREFIX: &str = "x-temporal-internal-fairness-key[";

/// SDKs without priorities can put a fairness key and weight into the activity ID.
fn fairness_from_activity_id(id: &str) -> Option<(String, f32)> {
    let (inner, _) = id.strip_prefix(FAIRNESS_PREFIX)?.split_once(']')?;
    let (key, weight) = inner.split_once(':')?;
    Some((key.to_owned(), weight.parse().ok()?))
}

pub(super) fn activity(
    state: &MutableState,
    command: &mut ScheduleActivityTaskCommandAttributes,
    limits: &Limits,
) -> Step {
    let cause = Cause::BadScheduleActivityAttributes;
    let info = state.execution_info();
    if let Some((key, weight)) = fairness_from_activity_id(&command.activity_id) {
        let priority = command.priority.get_or_insert_default();
        priority.fairness_key = key;
        priority.fairness_weight = weight;
    }
    let run_timeout = from_proto_duration(info.workflow_run_timeout.as_ref());
    let needs_session = state.has_exclusive_binding();
    embedded_activity(
        command,
        limits,
        &info.task_queue,
        run_timeout,
        needs_session,
    )?;
    let same_queue = queue_name(command) == info.task_queue;
    if command.use_workflow_build_id && info.assigned_build_id.is_empty() && !same_queue {
        return Err(fail(
            cause,
            "Activity with UseCompatibleVersion cannot run on different task queue.",
        ));
    }
    if in_session(command) && state.session_worker_queue().is_empty() {
        return Err(fail(
            cause,
            "Workflow-session activities require the workflow to be bound to a worker servicing sessions, and it is not bound now",
        ));
    }
    Ok(())
}

fn queue_name(command: &ScheduleActivityTaskCommandAttributes) -> &str {
    command.task_queue.as_ref().map_or("", |queue| &queue.name)
}

fn in_session(command: &ScheduleActivityTaskCommandAttributes) -> bool {
    let options = command.session_options.as_ref();
    options.is_some_and(|options| options.placement.is_some())
}

/// `ValidateActivityScheduleAttributes`: also for the changed options of a pending activity.
/// `needs_session` is whether only session activities may use the queue of the workflow.
pub(super) fn embedded_activity(
    command: &mut ScheduleActivityTaskCommandAttributes,
    limits: &Limits,
    workflow_queue: &str,
    run_timeout: Duration,
    needs_session: bool,
) -> Step {
    let cause = Cause::BadScheduleActivityAttributes;
    let queue = tqid::normalize_and_validate_user_defined(
        command.task_queue.as_mut(),
        "",
        workflow_queue,
        limits.max_id,
    );
    check(cause, queue)?;
    if command.activity_id.is_empty() {
        return Err(fail(cause, "activityId is not set"));
    }
    let kind = command.activity_type.as_ref().map_or("", |t| &t.name);
    if kind.is_empty() {
        return Err(fail(cause, "activityType is not set"));
    }
    let retry = command.retry_policy.get_or_insert_default();
    retry_policy::ensure_defaults(retry, &limits.activity_retry);
    check(cause, retry_policy::validate(Some(retry)))?;
    for (field, value) in [
        ("activityId", command.activity_id.as_str()),
        ("activityType", kind),
    ] {
        if value.len() as i64 > limits.max_id {
            return Err(fail(
                cause,
                format!(
                    "{field} exceeds length limit. Length={} Limit={}",
                    value.len(),
                    limits.max_id
                ),
            ));
        }
    }
    priorities::validate(command.priority.as_ref())
        .map_err(|error| fail(cause, format!("invalid priorities: {}", error.message())))?;
    activity_timeouts(command, run_timeout)?;

    let same_queue = queue_name(command) == workflow_queue;
    let in_session = in_session(command);
    if in_session && !same_queue {
        return Err(fail(
            cause,
            "Workflow-session activities must use the workflow task queue",
        ));
    }
    if !in_session && same_queue && needs_session {
        return Err(fail(
            cause,
            "Activities on the task queue of a workflow bound to a single-session worker require workflow-session placement",
        ));
    }
    Ok(())
}

/// Checks the timeouts of an activity and derives those that are not set.
fn activity_timeouts(command: &mut ScheduleActivityTaskCommandAttributes, run: Duration) -> Step {
    let cause = Cause::BadScheduleActivityAttributes;
    for (name, timeout) in [
        (
            "ScheduleToCloseTimeout",
            &mut command.schedule_to_close_timeout,
        ),
        (
            "ScheduleToStartTimeout",
            &mut command.schedule_to_start_timeout,
        ),
        ("StartToCloseTimeout", &mut command.start_to_close_timeout),
        ("HeartbeatTimeout", &mut command.heartbeat_timeout),
    ] {
        validate_and_cap(timeout.as_mut())
            .map_err(|error| fail(cause, format!("invalid {name}: {error}")))?;
    }
    let mut total = from_proto_duration(command.schedule_to_close_timeout.as_ref());
    let mut wait = from_proto_duration(command.schedule_to_start_timeout.as_ref());
    let mut execution = from_proto_duration(command.start_to_close_timeout.as_ref());
    let mut heartbeat = from_proto_duration(command.heartbeat_timeout.as_ref());
    if !total.is_zero() {
        wait = capped(wait, total);
        execution = capped(execution, total);
    } else if !execution.is_zero() {
        total = run;
        if wait.is_zero() {
            wait = run;
        }
    } else {
        return Err(fail(
            cause,
            format!(
                "a valid StartToCloseTimeout or ScheduleToCloseTimeout must be set on the activity. ActivityId={} ActivityType={}",
                command.activity_id,
                command.activity_type.as_ref().map_or("", |t| &t.name)
            ),
        ));
    }
    if !run.is_zero() {
        total = total.min(run);
        wait = wait.min(run);
        execution = execution.min(run);
        heartbeat = heartbeat.min(run);
    }
    command.schedule_to_close_timeout = Some(to_proto_duration(total));
    command.schedule_to_start_timeout = Some(to_proto_duration(wait));
    command.start_to_close_timeout = Some(to_proto_duration(execution));
    command.heartbeat_timeout = Some(to_proto_duration(heartbeat.min(execution)));
    Ok(())
}

/// Adds the place of an error, unless it is not the worker's mistake.
fn explain(cause: Cause, error: ServiceError, text: impl FnOnce(&str) -> String) -> Stop {
    if matches!(error.kind(), ErrorKind::InvalidArgument) {
        fail(cause, text(error.message()))
    } else {
        Error::from(error).into()
    }
}

fn normal_queue() -> TaskQueue {
    TaskQueue {
        kind: TaskQueueKind::Normal as i32,
        ..Default::default()
    }
}

pub(super) fn child(
    state: &MutableState,
    command: &mut StartChildWorkflowExecutionCommandAttributes,
    limits: &Limits,
) -> Step {
    const COMMAND: &str = "StartChildWorkflowExecutionCommand";
    let cause = Cause::BadStartChildExecutionAttributes;
    let info = state.execution_info();
    if command.namespace.is_empty() {
        command.namespace = state.namespace().name().to_owned();
    }
    if command.namespace != state.namespace().name()
        || command.versioning_override.is_some()
        || !command.cron_schedule.is_empty()
    {
        return Err(Error::NotPorted("cross-namespace, versioned or cron child start").into());
    }
    let max = limits.max_id;
    let id = command.workflow_id.clone();
    let namespace = command.namespace.clone();
    let kind = command
        .workflow_type
        .as_ref()
        .map_or_else(String::new, |t| t.name.clone());
    if id.is_empty() {
        return Err(fail(
            cause,
            format!(
                "Required field WorkflowId is not set on {COMMAND}. WorkflowType={kind} Namespace={namespace}"
            ),
        ));
    }
    if kind.is_empty() {
        return Err(fail(
            cause,
            format!(
                "Required field WorkflowType is not set on {COMMAND}. WorkflowId={id} Namespace={namespace}"
            ),
        ));
    }
    if namespace.len() as i64 > max {
        return Err(fail(
            cause,
            format!(
                "Namespace on {COMMAND} exceeds length limit. WorkflowId={id} WorkflowType={kind} Namespace={namespace} Length={} Limit={max}",
                namespace.len()
            ),
        ));
    }
    if id.len() as i64 > max {
        return Err(fail(
            cause,
            format!(
                "WorkflowId on {COMMAND} exceeds length limit. WorkflowId={id} Length={} Limit={max} WorkflowType={kind} Namespace={namespace}",
                id.len()
            ),
        ));
    }
    if kind.len() as i64 > max {
        return Err(fail(
            cause,
            format!(
                "WorkflowType on {COMMAND} exceeds length limit. WorkflowId={id} WorkflowType={kind} Length={} Limit={max} Namespace={namespace}",
                kind.len()
            ),
        ));
    }
    let place = format!("WorkflowId={id} WorkflowType={kind} Namespace={namespace}");
    for (name, timeout) in [
        (
            "WorkflowExecutionTimeout",
            &mut command.workflow_execution_timeout,
        ),
        ("WorkflowRunTimeout", &mut command.workflow_run_timeout),
        ("WorkflowTaskTimeout", &mut command.workflow_task_timeout),
    ] {
        validate_and_cap(timeout.as_mut()).map_err(|error| {
            fail(
                cause,
                format!("Invalid {name} on {COMMAND}: {error}. {place}"),
            )
        })?;
    }
    if let Some(retry) = &mut command.retry_policy {
        retry_policy::ensure_defaults(retry, &limits.workflow_retry);
        retry_policy::validate(Some(retry)).map_err(|error| {
            explain(cause, error, |e| {
                format!("invalid WorkflowRetryPolicy on {COMMAND}: {e}. {place}")
            })
        })?;
    }
    cron::validate(&command.cron_schedule).map_err(|error| {
        explain(cause, error, |e| {
            format!("invalid CronSchedule on {COMMAND}: {e}. {place}")
        })
    })?;
    check(cause, priorities::validate(command.priority.as_ref()))?;

    let queue = command.task_queue.get_or_insert_with(normal_queue);
    let name = queue.name.clone();
    tqid::normalize_and_validate_user_defined(Some(queue), &info.task_queue, &info.task_queue, max)
        .map_err(|error| {
            explain(cause, error, |e| {
                format!("invalid TaskQueue on {COMMAND}: {e}. {place} TaskQueue={name}")
            })
        })?;
    child_timeouts(command, limits.task_timeout);
    let queue = command.task_queue.as_ref().map_or("", |q| &q.name);
    if command.inherit_build_id && info.assigned_build_id.is_empty() && queue != info.task_queue {
        return Err(fail(
            cause,
            "StartChildWorkflowExecution with UseCompatibleVersion cannot run on different task queue.",
        ));
    }
    Ok(())
}

fn child_timeouts(command: &mut StartChildWorkflowExecutionCommandAttributes, default: Duration) {
    let execution = from_proto_duration(command.workflow_execution_timeout.as_ref());
    let run = from_proto_duration(command.workflow_run_timeout.as_ref());
    let task = from_proto_duration(command.workflow_task_timeout.as_ref());
    let run = capped(run, execution);
    command.workflow_run_timeout = Some(to_proto_duration(run));
    command.workflow_task_timeout = Some(to_proto_duration(task_timeout(task, run, default)));
}

pub(super) fn child_policies(
    command: &mut StartChildWorkflowExecutionCommandAttributes,
    enable_parent_close_policy: bool,
) {
    if enable_parent_close_policy {
        defaults::parent_close_policy(&mut command.parent_close_policy);
    } else {
        command.parent_close_policy = ParentClosePolicy::Abandon as i32;
    }
    defaults::workflow_id_reuse_policy(&mut command.workflow_id_reuse_policy);
}

pub(super) fn continue_as_new(
    state: &MutableState,
    command: &mut ContinueAsNewWorkflowExecutionCommandAttributes,
    limits: &Limits,
) -> Step {
    const COMMAND: &str = "ContinueAsNewWorkflowExecutionCommand";
    let cause = Cause::BadContinueAsNewAttributes;
    let info = state.execution_info();
    let max = limits.max_id;
    let kind = command.workflow_type.get_or_insert_default();
    if kind.name.is_empty() {
        kind.name.clone_from(&info.workflow_type_name);
    }
    let kind = kind.name.clone();
    if kind.len() as i64 > max {
        return Err(fail(
            cause,
            format!(
                "WorkflowType on {COMMAND} exceeds length limit. WorkflowType={kind} Length={} Limit={max}",
                kind.len()
            ),
        ));
    }
    let queue = command.task_queue.get_or_insert_with(normal_queue);
    let given = queue.name.clone();
    tqid::normalize_and_validate_user_defined(
        Some(&mut *queue),
        &info.task_queue,
        &info.task_queue,
        max,
    )
    .map_err(|error| {
        explain(cause, error, |e| {
            format!(
                "error validating {COMMAND} TaskQueue: {e}. WorkflowType={kind} TaskQueue={given}"
            )
        })
    })?;
    let place = format!("WorkflowType={kind} TaskQueue={}", queue.name);
    for (name, timeout) in [
        ("WorkflowRunTimeout", &mut command.workflow_run_timeout),
        ("WorkflowTaskTimeout", &mut command.workflow_task_timeout),
        ("BackoffStartInterval", &mut command.backoff_start_interval),
    ] {
        validate_and_cap(timeout.as_mut()).map_err(|error| {
            fail(
                cause,
                format!("Invalid {name} on {COMMAND}: {error}. {place}"),
            )
        })?;
    }
    let execution = from_proto_duration(info.workflow_execution_timeout.as_ref());
    let mut run = from_proto_duration(command.workflow_run_timeout.as_ref());
    if run.is_zero() {
        run = from_proto_duration(info.workflow_run_timeout.as_ref());
    }
    let mut task = from_proto_duration(command.workflow_task_timeout.as_ref());
    if task.is_zero() {
        task = from_proto_duration(info.default_workflow_task_timeout.as_ref());
    }
    let run = capped(run, execution);
    let task = task_timeout(task, run, limits.task_timeout);
    command.workflow_run_timeout = Some(to_proto_duration(run));
    command.workflow_task_timeout = Some(to_proto_duration(task));
    if let Some(retry) = &mut command.retry_policy {
        retry_policy::ensure_defaults(retry, &limits.workflow_retry);
        retry_policy::validate(Some(retry)).map_err(|error| {
            explain(cause, error, |e| {
                format!("invalid WorkflowRetryPolicy on {COMMAND}: {e}. {place}")
            })
        })?;
    }
    if command.initial_versioning_behavior != 0 && state.has_exclusive_binding() {
        return Err(fail(
            cause,
            "upgrade on continue-as-new is not supported for a workflow bound to a single-session worker",
        ));
    }
    let queue = command.task_queue.as_ref().map_or("", |q| &q.name);
    if command.inherit_build_id && info.assigned_build_id.is_empty() && queue != info.task_queue {
        return Err(fail(
            cause,
            "ContinueAsNew with UseCompatibleVersion cannot run on different task queue.",
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn seconds(value: i64) -> Option<prost_types::Duration> {
        Some(prost_types::Duration {
            seconds: value,
            nanos: 0,
        })
    }

    fn message(step: Step) -> String {
        match step {
            Err(Stop::Fail(failure)) => failure.error.unwrap(),
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn child_timeouts_are_bounded_before_recording_initiation() {
        let default = Duration::from_secs(10);
        let mut command = StartChildWorkflowExecutionCommandAttributes {
            workflow_execution_timeout: seconds(4),
            workflow_run_timeout: seconds(9),
            ..Default::default()
        };
        child_timeouts(&mut command, default);
        assert_eq!(command.workflow_run_timeout, seconds(4));
        assert_eq!(command.workflow_task_timeout, seconds(4));
        let mut command = StartChildWorkflowExecutionCommandAttributes::default();
        child_timeouts(&mut command, default);
        assert_eq!(command.workflow_run_timeout, seconds(0));
        assert_eq!(command.workflow_task_timeout, seconds(10));
        command.workflow_task_timeout = seconds(500);
        child_timeouts(&mut command, default);
        assert_eq!(command.workflow_task_timeout, seconds(120));
    }

    #[test]
    fn activity_timeouts_follow_go() {
        // Total, wait, execution, heartbeat and the run timeout; then the first four again.
        for (input, run, output) in [
            ([10, 0, 0, 0], 0, [10, 10, 10, 0]),
            ([10, 20, 5, 7], 0, [10, 10, 5, 5]),
            ([0, 0, 5, 0], 0, [0, 0, 5, 0]),
            ([0, 0, 5, 0], 8, [8, 8, 5, 0]),
            ([0, 3, 50, 40], 8, [8, 3, 8, 8]),
            ([100, 0, 0, 0], 8, [8, 8, 8, 0]),
        ] {
            let mut command = ScheduleActivityTaskCommandAttributes {
                schedule_to_close_timeout: seconds(input[0]),
                schedule_to_start_timeout: seconds(input[1]),
                start_to_close_timeout: seconds(input[2]),
                heartbeat_timeout: seconds(input[3]),
                ..Default::default()
            };
            assert!(activity_timeouts(&mut command, Duration::from_secs(run)).is_ok());
            let actual = [
                command.schedule_to_close_timeout,
                command.schedule_to_start_timeout,
                command.start_to_close_timeout,
                command.heartbeat_timeout,
            ];
            assert_eq!(actual, output.map(seconds), "{input:?} {run}");
        }
        let mut command = ScheduleActivityTaskCommandAttributes {
            activity_id: "a".into(),
            ..Default::default()
        };
        assert_eq!(
            message(activity_timeouts(&mut command, Duration::ZERO)),
            "a valid StartToCloseTimeout or ScheduleToCloseTimeout must be set on the activity. \
             ActivityId=a ActivityType="
        );
    }

    #[test]
    fn timer_ids() {
        let cause = Cause::BadStartTimerAttributes;
        assert!(timer_id("abc", "StartTimerCommand", cause, 3).is_ok());
        assert_eq!(
            message(timer_id("", "StartTimerCommand", cause, 3)),
            "TimerId is not set on StartTimerCommand."
        );
        assert_eq!(
            message(timer_id("abcd", "StartTimerCommand", cause, 3)),
            "TimerId on StartTimerCommand exceeds length limit. TimerId=abcd Length=4 Limit=3"
        );
    }

    #[test]
    fn fairness_keys_in_activity_ids() {
        assert_eq!(
            fairness_from_activity_id("x-temporal-internal-fairness-key[tenant:2.5]activity"),
            Some(("tenant".to_owned(), 2.5))
        );
        for id in [
            "activity",
            "x-temporal-internal-fairness-key[tenant",
            "x-temporal-internal-fairness-key[a:b]",
        ] {
            assert_eq!(fairness_from_activity_id(id), None, "{id}");
        }
    }
}
