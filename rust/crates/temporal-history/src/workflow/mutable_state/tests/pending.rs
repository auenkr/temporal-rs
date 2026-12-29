//! Activities, timers, child workflows and external workflows.

use temporal_common::failure;
use temporal_proto::temporal::api::command::v1::{
    ModifyWorkflowPropertiesCommandAttributes,
    RequestCancelExternalWorkflowExecutionCommandAttributes,
    StartChildWorkflowExecutionCommandAttributes, StartTimerCommandAttributes,
};
use temporal_proto::temporal::api::common::v1::{ActivityType, Memo, RetryPolicy};
use temporal_proto::temporal::api::enums::v1::{RetryState, TimeoutType};
use temporal_proto::temporal::api::failure::v1::Failure;
use temporal_proto::temporal::api::history::v1::{
    ActivityTaskCompletedEventAttributes, ActivityTaskFailedEventAttributes,
    ActivityTaskScheduledEventAttributes, WorkflowExecutionCompletedEventAttributes,
    WorkflowExecutionSignaledEventAttributes,
};
use temporal_proto::temporal::api::rules::v1::workflow_rule_action::{
    ActionActivityPause, Variant,
};
use temporal_proto::temporal::api::rules::v1::workflow_rule_spec::{
    ActivityStartingTrigger, Trigger,
};
use temporal_proto::temporal::api::rules::v1::{
    WorkflowRule, WorkflowRuleAction, WorkflowRuleSpec,
};
use temporal_proto::temporal::server::api::persistence::v1::activity_info::{
    PauseInfo, pause_info::PausedBy,
};

use super::*;
use crate::constants::{EMPTY_EVENT_ID, TRANSIENT_EVENT_ID};
use crate::tasks::ExternalTarget;

pub(super) const SCHEDULED: i64 = 5;

fn attributes_of(id: &str, policy: Option<RetryPolicy>) -> ActivityTaskScheduledEventAttributes {
    let seconds = |seconds| Some(to_proto_duration(Duration::from_secs(seconds)));
    ActivityTaskScheduledEventAttributes {
        activity_id: id.to_owned(),
        activity_type: Some(ActivityType {
            name: "activity".to_owned(),
        }),
        task_queue: Some(queue("queue")),
        schedule_to_close_timeout: seconds(50),
        start_to_close_timeout: seconds(5),
        workflow_task_completed_event_id: 4,
        retry_policy: policy,
        ..Default::default()
    }
}

fn policy() -> RetryPolicy {
    RetryPolicy {
        initial_interval: Some(to_proto_duration(Duration::from_secs(1))),
        backoff_coefficient: 2.0,
        maximum_attempts: 3,
        ..Default::default()
    }
}

/// A run with one scheduled activity, whose event ID is [`SCHEDULED`].
pub(super) fn run_with_activity(policy: Option<RetryPolicy>) -> MutableState {
    let (mut state, _) = run_after_first_task();
    let event = state.add_activity_task_scheduled(attributes_of("a", policy), false);
    assert_eq!(event.unwrap().event_id, SCHEDULED);
    assert_pending_size(&state);
    state
}

pub(super) fn start_activity(state: &mut MutableState) -> Option<HistoryEvent> {
    let start = ActivityStart {
        scheduled_event_id: SCHEDULED,
        request_id: "activity-request".to_owned(),
        identity: "worker".to_owned(),
        ..Default::default()
    };
    state.add_activity_task_started(start).unwrap()
}

/// Go counts the pending items with their keys, but not the counters in the execution info.
fn assert_pending_size(state: &MutableState) {
    let pending = &state.pending;
    let sizes = [
        size_of_items(pending.activities().items().values(), |_| 8),
        size_of_items(pending.timers().items().values(), |t| t.timer_id.len()),
        size_of_items(pending.children().items().values(), |_| 8),
        size_of_items(pending.request_cancels().items().values(), |_| 8),
        size_of_items(pending.signals().items().values(), |_| 8),
    ];
    assert_eq!(pending.size(), sizes.iter().sum::<usize>() as i64);
}

fn size_of_items<'a, T: prost::Message + Default + prost::Name + 'a>(
    items: impl Iterator<Item = &'a Stored<T>>,
    key: impl Fn(&T) -> usize,
) -> usize {
    items.map(|item| item.encoded_len() + key(item)).sum()
}

pub(super) fn last_task(state: &MutableState, category: Category) -> &Task {
    state.insert_tasks()[&category].last().unwrap()
}

#[test]
fn activity_without_retries() {
    let mut state = run_with_activity(None);
    let expected = TaskKind::Activity {
        task_queue: "queue".to_owned(),
        scheduled_event_id: SCHEDULED,
        version: 0,
        stamp: 0,
    };
    assert_eq!(last_task(&state, Category::TRANSFER).kind, expected);
    assert_eq!(state.execution_info().activity_count, 1);
    let again = state.add_activity_task_scheduled(attributes_of("a", None), false);
    assert_eq!(
        again,
        Err(Error::invalid_argument(
            "invalid history builder state for action: \
             add-activitytask-scheduled-event, ActivityID: a"
        ))
    );

    let event = start_activity(&mut state).unwrap();
    assert_eq!(flush(&mut state, &event), 6);
    let retry = state.retry_activity(SCHEDULED, Some(&failure::server("no", false)));
    assert_eq!(retry, Ok(RetryState::RetryPolicyNotSet));
    let mut completed = ActivityTaskCompletedEventAttributes {
        scheduled_event_id: SCHEDULED,
        started_event_id: 99,
        ..Default::default()
    };
    let wrong = state.add_activity_task_completed(completed.clone(), None);
    assert_eq!(
        wrong,
        Err(invalid_action("add-activitytask-completed-event"))
    );
    completed.started_event_id = 6;
    let event = state.add_activity_task_completed(completed, None);
    assert_eq!(flush(&mut state, &event.unwrap()), 7);
    assert!(state.pending.activity(SCHEDULED).is_none());
    // Go does not count that the ID of the started event got shorter when it left the buffer.
    let id_size = |id| prost::encoding::int64::encoded_len(1, &id) as i64;
    let drift = id_size(BUFFERED_EVENT_ID) - id_size(6);
    assert_eq!(state.pending.size(), drift);
}

fn pausing_rule(id: &str, predicate: &str, expiration_time: Option<Time>) -> WorkflowRule {
    WorkflowRule {
        spec: Some(WorkflowRuleSpec {
            id: id.to_owned(),
            trigger: Some(Trigger::ActivityStart(ActivityStartingTrigger {
                predicate: predicate.to_owned(),
            })),
            actions: vec![WorkflowRuleAction {
                variant: Some(Variant::ActivityPause(ActionActivityPause {})),
            }],
            expiration_time: expiration_time.map(to_proto_timestamp),
            ..Default::default()
        }),
        ..Default::default()
    }
}

fn set_rules(state: &mut MutableState, rules: Vec<WorkflowRule>) {
    let mut detail = namespace_detail();
    detail.config.as_mut().unwrap().workflow_rules = rules
        .into_iter()
        .map(|rule| (rule.spec.as_ref().unwrap().id.clone(), rule))
        .collect();
    state.namespace = Arc::new(Namespace::new(detail, false, 0));
}

#[test]
fn rules_pause_activities() {
    let mut state = run_with_activity(Some(policy()));
    let selects = "ActivityType = 'activity'";
    let second = chrono::Duration::seconds(1);
    set_rules(
        &mut state,
        vec![
            pausing_rule("expired", selects, Some(NOW - second)),
            pausing_rule("malformed", "ActivityType =", None),
            pausing_rule("other", "ActivityType = 'other'", None),
        ],
    );
    assert_eq!(state.pause_activity_by_rules(SCHEDULED), Ok(false));

    set_rules(
        &mut state,
        vec![pausing_rule("pause", selects, Some(NOW + second))],
    );
    let stamp = state.pending.activity(SCHEDULED).unwrap().stamp;
    assert_eq!(state.pause_activity_by_rules(SCHEDULED), Ok(true));
    let ai = state.pending.activity(SCHEDULED).unwrap();
    assert!(ai.paused);
    assert_eq!(ai.stamp, stamp + 1);
    let expected = PauseInfo {
        pause_time: Some(to_proto_timestamp(NOW)),
        paused_by: Some(PausedBy::RuleId("pause".to_owned())),
        ..Default::default()
    };
    assert_eq!(ai.pause_info, Some(expected));
    assert_pending_size(&state);
    assert_eq!(state.pause_activity_by_rules(SCHEDULED), Ok(false));
}

#[test]
fn rules_pause_the_next_attempt() {
    let mut state = run_with_activity(Some(policy()));
    assert!(start_activity(&mut state).is_none());
    set_rules(
        &mut state,
        vec![pausing_rule("pause", "Attempts = 1", None)],
    );
    let retries = |state: &MutableState| {
        let tasks = state.insert_tasks().get(&Category::TIMER);
        let tasks = tasks.into_iter().flatten();
        tasks
            .filter(|task| matches!(task.kind, TaskKind::ActivityRetry { .. }))
            .count()
    };
    let before = retries(&state);
    let error = failure::server("failed", false);
    let retry = state.retry_activity(SCHEDULED, Some(&error));
    assert_eq!(retry, Ok(RetryState::InProgress));
    let ai = state.pending.activity(SCHEDULED).unwrap();
    assert!(ai.paused);
    assert_eq!(ai.attempt, 2);
    assert_eq!(ai.started_event_id, EMPTY_EVENT_ID);
    assert_eq!(ai.retry_last_failure, Some(error));
    assert_eq!(retries(&state), before);
    assert_pending_size(&state);
}

#[test]
fn activity_with_retries() {
    let mut state = run_with_activity(Some(policy()));
    let error = failure::server("failed", false);
    for attempt in 1..=2 {
        assert!(start_activity(&mut state).is_none());
        assert_pending_size(&state);
        let ai = state.pending.activity(SCHEDULED).unwrap();
        assert_eq!(ai.started_event_id, TRANSIENT_EVENT_ID);
        let retry = state.retry_activity(SCHEDULED, Some(&error));
        assert_eq!(retry, Ok(RetryState::InProgress));
        assert_pending_size(&state);

        let task = last_task(&state, Category::TIMER);
        let expected = TaskKind::ActivityRetry {
            event_id: SCHEDULED,
            version: 0,
            attempt: attempt + 1,
            stamp: 0,
        };
        assert_eq!(task.kind, expected);
        // 1 s and then 2 s, as in the policy.
        let backoff = chrono::Duration::seconds(attempt.into());
        assert_eq!(task.visibility_time, state.now() + backoff);
        let ai = state.pending.activity(SCHEDULED).unwrap();
        assert_eq!(ai.started_event_id, EMPTY_EVENT_ID);
        assert_eq!(ai.retry_last_failure.as_ref(), Some(&error));
    }

    start_activity(&mut state);
    let retry = state.retry_activity(SCHEDULED, Some(&error));
    assert_eq!(retry, Ok(RetryState::MaximumAttemptsReached));
    let failed = ActivityTaskFailedEventAttributes {
        failure: Some(error),
        scheduled_event_id: SCHEDULED,
        started_event_id: TRANSIENT_EVENT_ID,
        ..Default::default()
    };
    // The started event is written now.
    let event = state.add_activity_task_failed(failed, None).unwrap();
    assert_eq!(flush(&mut state, &event), 7);
    assert_eq!(state.pending.size(), 0);
    assert_eq!(state.pending.activity_failure_size(), 0);
}

#[test]
fn reasons_against_a_retry() {
    let mut state = run_with_activity(Some(policy()));
    start_activity(&mut state);
    let mut retry = |failure: Failure| state.retry_activity(SCHEDULED, Some(&failure)).unwrap();
    assert_eq!(
        retry(failure::timeout("late", TimeoutType::ScheduleToClose)),
        RetryState::Timeout
    );
    assert_eq!(
        retry(failure::server("never", true)),
        RetryState::NonRetryableFailure
    );
    state
        .add_activity_task_cancel_requested(4, SCHEDULED)
        .unwrap();
    assert_eq!(
        state.retry_activity(SCHEDULED, None),
        Ok(RetryState::CancelRequested)
    );
}

#[test]
fn activity_timeouts() {
    let mut state = run_with_activity(None);
    let late = failure::timeout("late", TimeoutType::StartToClose);
    let timed_out =
        state.add_activity_task_timed_out(SCHEDULED, EMPTY_EVENT_ID, late, RetryState::Timeout);
    assert_eq!(
        timed_out,
        Err(invalid_action("add-activitytask-timed-event"))
    );
    let late = failure::timeout("late", TimeoutType::ScheduleToClose);
    let timed_out =
        state.add_activity_task_timed_out(SCHEDULED, EMPTY_EVENT_ID, late, RetryState::Timeout);
    assert_eq!(flush(&mut state, &timed_out.unwrap()), 6);
    assert_eq!(state.pending.size(), 0);
}

#[test]
fn canceled_activity() {
    let mut state = run_with_activity(None);
    let cancel = |state: &mut MutableState| {
        state.add_activity_task_canceled(SCHEDULED, EMPTY_EVENT_ID, 6, None, String::new())
    };
    assert_eq!(
        cancel(&mut state),
        Err(invalid_action("add-activitytask-canceled-event"))
    );
    let requested = state.add_activity_task_cancel_requested(4, SCHEDULED);
    assert_eq!(requested.unwrap().event_id, 6);
    assert_pending_size(&state);
    // A second request is an error of the workflow.
    assert!(
        state
            .add_activity_task_cancel_requested(4, SCHEDULED)
            .is_err()
    );
    let event = cancel(&mut state).unwrap();
    assert_eq!(flush(&mut state, &event), 7);
    // The workflow does not know yet that the activity is canceled.
    assert!(
        state
            .add_activity_task_cancel_requested(4, SCHEDULED)
            .is_ok()
    );
}

#[test]
fn large_failures_are_truncated() {
    let mut state = run_with_activity(Some(policy()));
    let limit = state.settings.activity_failure_size_limit_error;
    start_activity(&mut state);
    let large = failure::server("x".repeat(2 * limit), false);
    state.retry_activity(SCHEDULED, Some(&large)).unwrap();
    let ai = state.pending.activity(SCHEDULED).unwrap();
    let last = ai.retry_last_failure.as_ref().unwrap();
    assert_eq!(last.message, "Failure exceeds size limit.");
    assert!(last.cause.as_ref().unwrap().message.starts_with("xx"));
    assert_pending_size(&state);

    state.settings.activity_failure_total_size_limit_error = limit;
    start_activity(&mut state);
    state.retry_activity(SCHEDULED, Some(&large)).unwrap();
    assert!(state.pending.activity_failure_size() <= 128);
}

#[test]
fn paused_activity() {
    let mut state = run_with_activity(Some(policy()));
    let pause = |request_id: &str| PauseInfo {
        request_id: request_id.to_owned(),
        ..Default::default()
    };
    state.pause_activity("a", pause("1")).unwrap();
    state.pause_activity("a", pause("1")).unwrap();
    let again = state.pause_activity("a", pause("2")).unwrap_err();
    assert_eq!(again.to_string(), "activity is already paused");
    assert!(state.pause_activity("b", pause("1")).is_err());
    let ai = state.pending.activity(SCHEDULED).unwrap();
    assert!(ai.paused);
    assert_eq!(ai.stamp, 1);
    let list = &state.execution_info().search_attributes[attributes::TEMPORAL_PAUSE_INFO];
    assert_eq!(
        decode_keyword_list(list).unwrap(),
        ["property:activityType=activity"]
    );
    let visibility = last_task(&state, Category::VISIBILITY);
    assert_eq!(visibility.kind, TaskKind::UpsertVisibility);

    let id = SCHEDULED;
    state
        .unpause_activity(id, true, true, Duration::ZERO)
        .unwrap();
    let ai = state.pending.activity(SCHEDULED).unwrap();
    assert!(!ai.paused);
    assert_eq!(ai.stamp, 2);
    let task = last_task(&state, Category::TIMER);
    assert!(matches!(
        task.kind,
        TaskKind::ActivityRetry { stamp: 2, .. }
    ));
    assert_eq!(task.visibility_time, state.now());
    let search_attributes = &state.execution_info().search_attributes;
    assert!(!search_attributes.contains_key(attributes::TEMPORAL_PAUSE_INFO));
}

#[test]
fn reset_activity() {
    let mut state = run_with_activity(Some(policy()));
    start_activity(&mut state);
    let error = failure::server("failed", false);
    state.retry_activity(SCHEDULED, Some(&error)).unwrap();
    state
        .update_activity(SCHEDULED, |ai| ai.task_queue = "other".to_owned())
        .unwrap();
    let original = attributes_of("a", Some(policy()));
    state
        .reset_activity("a", false, false, Some(&original), Duration::ZERO)
        .unwrap();
    let ai = state.pending.activity(SCHEDULED).unwrap();
    assert_eq!((ai.attempt, ai.stamp), (1, 2));
    assert_eq!(ai.task_queue, "queue");
    // The regeneration of the retry task ends the reset.
    assert!(!ai.activity_reset);
    let task = last_task(&state, Category::TIMER);
    assert_eq!(task.visibility_time, state.now());
}

fn start_timer(state: &mut MutableState, id: &str, seconds: i64) -> Result<HistoryEvent> {
    let command = StartTimerCommandAttributes {
        timer_id: id.to_owned(),
        start_to_fire_timeout: Some(to_proto_duration(Duration::from_secs(seconds))),
    };
    state.add_timer_started(4, command)
}

#[test]
fn user_timers() {
    let (mut state, _) = run_after_first_task();
    assert_eq!(state.create_next_user_timer(), Ok(false));
    assert_eq!(start_timer(&mut state, "late", 20).unwrap().event_id, 5);
    assert_eq!(start_timer(&mut state, "early", 10).unwrap().event_id, 6);
    assert!(start_timer(&mut state, "late", 1).is_err());
    assert_pending_size(&state);
    assert_eq!(state.execution_info().user_timer_count, 2);

    assert_eq!(state.create_next_user_timer(), Ok(true));
    assert_eq!(state.create_next_user_timer(), Ok(false));
    let task = last_task(&state, Category::TIMER);
    assert_eq!(task.kind, TaskKind::UserTimer { event_id: 6 });
    assert_eq!(
        task.visibility_time,
        state.now() + chrono::Duration::seconds(10)
    );

    let fired = state.add_timer_fired("early").unwrap();
    assert_eq!(flush(&mut state, &fired), 7);
    assert_eq!(
        state.add_timer_fired("early"),
        Err(invalid_action("add-timer-fired-event"))
    );
    let canceled = state.add_timer_canceled(4, "late".to_owned(), String::new());
    assert_eq!(canceled.unwrap().event_id, 8);
    // Go counts the status of the timer with a task only when it removes the timer.
    assert_eq!(state.pending.size(), -2);
    let unknown = state.add_timer_canceled(4, "late".to_owned(), String::new());
    assert!(unknown.is_err());
}

#[test]
fn user_timer_wakeup_drains_only_due_timers_once() {
    let (mut state, _) = run_after_first_task();
    for (id, seconds) in [("late", 20), ("one", 10), ("two", 10), ("canceled", 9)] {
        start_timer(&mut state, id, seconds).unwrap();
    }
    state
        .add_timer_canceled(4, "canceled".to_owned(), String::new())
        .unwrap();
    let due = state.now() + chrono::Duration::seconds(10);
    assert_eq!(state.fire_due_user_timers(due), Ok(true));
    assert_eq!(state.fire_due_user_timers(due), Ok(false));
    assert_eq!(state.pending.timers().items().len(), 1);
    assert!(state.pending.timer("late").is_some());
    assert_eq!(state.create_next_user_timer(), Ok(true));
    assert_eq!(
        last_task(&state, Category::TIMER).kind,
        TaskKind::UserTimer { event_id: 5 }
    );
}

#[test]
fn timers_after_the_run_get_no_task() {
    let (mut state, _) = run_after_first_task();
    start_timer(&mut state, "timer", 1000).unwrap();
    assert_eq!(state.create_next_user_timer(), Ok(false));
}

#[test]
fn fired_timer_is_canceled_in_the_buffer() {
    let (mut state, _) = run_after_first_task();
    start_timer(&mut state, "timer", 10).unwrap();
    schedule(&mut state, WorkflowTaskType::Normal);
    start(&mut state);
    let fired = state.add_timer_fired("timer").unwrap();
    assert_eq!(fired.event_id, BUFFERED_EVENT_ID);
    state
        .add_timer_canceled(4, "timer".to_owned(), String::new())
        .unwrap();
    assert_eq!(state.history.num_buffered_events(), 0);
}

#[test]
fn activity_timers() {
    let mut state = run_with_activity(None);
    assert_eq!(state.create_next_activity_timer(), Ok(true));
    assert_eq!(state.create_next_activity_timer(), Ok(false));
    let timeout = |timeout_type| TaskKind::ActivityTimeout {
        timeout_type,
        event_id: SCHEDULED,
        attempt: 1,
        stamp: 0,
    };
    let task = last_task(&state, Category::TIMER);
    assert_eq!(task.kind, timeout(TimeoutType::ScheduleToClose));
    start_activity(&mut state);
    assert_eq!(state.create_next_activity_timer(), Ok(true));
    let task = last_task(&state, Category::TIMER);
    assert_eq!(task.kind, timeout(TimeoutType::StartToClose));
    // The status of the timers is local to the cluster.
    assert!(state.pending.sync_activities().is_empty());
}

fn child_command(namespace: &str) -> StartChildWorkflowExecutionCommandAttributes {
    StartChildWorkflowExecutionCommandAttributes {
        namespace: namespace.to_owned(),
        workflow_id: "child".to_owned(),
        workflow_type: Some(WorkflowType {
            name: "child-type".to_owned(),
        }),
        ..Default::default()
    }
}

#[test]
fn child_workflow() {
    let (mut state, _) = run_after_first_task();
    let target = "target-id".to_owned();
    let event = state.add_start_child_workflow_initiated(4, child_command("target"), target);
    let id = event.unwrap().event_id;
    assert_eq!(id, 5);
    let expected = TaskKind::StartChildExecution {
        target_namespace_id: "target-id".to_owned(),
        target_workflow_id: "child".to_owned(),
        initiated_event_id: id,
        version: 0,
    };
    assert_eq!(last_task(&state, Category::TRANSFER).kind, expected);
    assert_eq!(
        state.pending.child(id).unwrap().create_request_id,
        "run:5:0"
    );
    assert_pending_size(&state);

    let child = WorkflowExecution {
        workflow_id: "child".to_owned(),
        run_id: "child-run".to_owned(),
    };
    let result = WorkflowExecutionCompletedEventAttributes::default();
    let early = state.add_child_workflow_completed(id, child.clone(), result.clone());
    assert_eq!(
        early,
        Err(invalid_action("add-childworkflow-completed-event"))
    );
    state
        .add_child_workflow_started(id, child.clone(), None, None, None)
        .unwrap();
    assert_eq!(state.pending.child(id).unwrap().started_run_id, "child-run");
    assert_pending_size(&state);
    let again = state.add_child_workflow_started(id, child.clone(), None, None, None);
    assert_eq!(
        again,
        Err(invalid_action("add-childworkflow-started-event"))
    );
    state
        .add_child_workflow_completed(id, child, result)
        .unwrap();
    assert_eq!(state.pending.size(), 0);
}

/// Old histories only have the name of the namespace.
#[test]
fn target_namespace_by_name() {
    let key = NamespaceKey::Name("target".to_owned());
    let start = |state: &mut MutableState| {
        state.add_start_child_workflow_initiated(4, child_command("target"), String::new())
    };
    let (mut state, _) = run_after_first_task();
    // "Unknown" is not "not found".
    assert_eq!(
        start(&mut state),
        Err(Error::NamespaceNotLoaded(key.clone()))
    );

    let (mut state, _) = run_after_first_task();
    let unavailable = ServiceError::unavailable("database");
    let lookup = state.provide_namespace(key.clone(), Err(unavailable.clone()));
    assert_eq!(lookup, Err(unavailable.into()));
    assert_eq!(
        start(&mut state),
        Err(Error::NamespaceNotLoaded(key.clone()))
    );

    let (mut state, _) = run_after_first_task();
    let missing = ServiceError::namespace_not_found("target");
    state.provide_namespace(key, Err(missing.clone())).unwrap();
    assert_eq!(start(&mut state), Err(missing.into()));
}

#[test]
fn cancel_of_another_workflow() {
    let (mut state, _) = run_after_first_task();
    let command = RequestCancelExternalWorkflowExecutionCommandAttributes {
        namespace: "target".to_owned(),
        workflow_id: "other".to_owned(),
        child_workflow_only: true,
        ..Default::default()
    };
    let event = state.add_request_cancel_external_initiated(
        4,
        "cancel-request".to_owned(),
        command,
        "target-id".to_owned(),
    );
    let id = event.unwrap().event_id;
    let expected = TaskKind::CancelExecution {
        target: ExternalTarget {
            namespace_id: "target-id".to_owned(),
            workflow_id: "other".to_owned(),
            run_id: String::new(),
            child_workflow_only: true,
        },
        initiated_event_id: id,
        version: 0,
    };
    assert_eq!(last_task(&state, Category::TRANSFER).kind, expected);
    assert_eq!(state.execution_info().request_cancel_external_count, 1);
    assert_pending_size(&state);

    let target = ExternalWorkflow {
        namespace: "target".to_owned(),
        namespace_id: "target-id".to_owned(),
        execution: execution(),
    };
    let done = state.add_external_workflow_cancel_requested(id, target.clone());
    assert_eq!(flush(&mut state, &done.unwrap()), 6);
    assert_eq!(state.pending.size(), 0);
    assert_eq!(
        state.add_external_workflow_cancel_requested(id, target),
        Err(invalid_action(
            "add-externalworkflow-cancel-requested-event"
        ))
    );
}

#[test]
fn signals_and_memo() {
    let (mut state, _) = run_after_first_task();
    let signal = WorkflowExecutionSignaledEventAttributes::default();
    state
        .add_workflow_execution_signaled(signal, Vec::new())
        .unwrap();
    assert_eq!(state.execution_info().signal_count, 1);

    let field = |payload| Memo {
        fields: [("key".to_owned(), payload)].into(),
    };
    let value = temporal_common::payload::from_string("value");
    for (payload, count) in [(value, 1), (temporal_common::payload::nil(), 0)] {
        let command = ModifyWorkflowPropertiesCommandAttributes {
            upserted_memo: Some(field(payload)),
        };
        state.add_workflow_properties_modified(4, command).unwrap();
        assert_eq!(state.execution_info().memo.len(), count);
    }
    let visibility = last_task(&state, Category::VISIBILITY);
    assert_eq!(visibility.kind, TaskKind::UpsertVisibility);
}

#[test]
fn failure_heartbeat_clock() {
    use temporal_proto::temporal::api::common::v1::{Payload, Payloads};

    let checkpoint = |value: &[u8]| Payloads {
        payloads: vec![Payload {
            data: value.to_vec().into(),
            ..Default::default()
        }],
    };
    for supplied in [false, true] {
        let (mut state, shard) = run_after_first_task();
        state
            .add_activity_task_scheduled(attributes_of("a", Some(policy())), false)
            .unwrap();
        start_activity(&mut state);
        state
            .update_activity_progress(SCHEDULED, Some(checkpoint(b"prior")), "worker")
            .unwrap();
        shard.seconds.store(2, Ordering::SeqCst);
        shard.tick_seconds.store(1, Ordering::SeqCst);
        let details = supplied.then(|| checkpoint(b"final"));
        state
            .record_activity_failure_progress(SCHEDULED, details, "worker")
            .unwrap();
        shard.tick_seconds.store(0, Ordering::SeqCst);
        let error = failure::server("failed", false);
        let retry = state.retry_activity(SCHEDULED, Some(&error));
        assert_eq!(retry, Ok(RetryState::InProgress));
        assert_pending_size(&state);

        let ai = state.pending.activity(SCHEDULED).unwrap();
        let details = ai.last_heartbeat_details.as_ref().unwrap();
        let value = std::str::from_utf8(&details.payloads[0].data).unwrap();
        let heartbeat = ai.last_heartbeat_update_time.unwrap().seconds - NOW.timestamp();
        let completed = ai.last_attempt_complete_time.unwrap().seconds - NOW.timestamp();
        assert_eq!(ai.attempt, 2);
        let expected = if supplied { ("final", 2, 3) } else { ("prior", 0, 2) };
        assert_eq!((value, heartbeat, completed), expected);
        println!("CHECKPOINT {supplied} {} {value} {heartbeat} {completed}", ai.attempt);
    }
}
