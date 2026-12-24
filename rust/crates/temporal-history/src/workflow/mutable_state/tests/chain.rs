//! Continue-as-new, cron and retry.

use temporal_proto::temporal::api::command::v1::ContinueAsNewWorkflowExecutionCommandAttributes;
use temporal_proto::temporal::api::common::v1::link::{Variant, WorkflowEvent};
use temporal_proto::temporal::api::common::v1::{Link, Priority};
use temporal_proto::temporal::api::deployment::v1::WorkerDeploymentVersion;
use temporal_proto::temporal::api::enums::v1::{
    ContinueAsNewInitiator, ContinueAsNewVersioningBehavior, VersioningBehavior,
};
use temporal_proto::temporal::api::history::v1::WorkflowExecutionStartedEventAttributes;
use temporal_proto::temporal::api::workflow::v1::versioning_override::{
    Override, PinnedOverride, PinnedOverrideBehavior,
};
use temporal_proto::temporal::api::workflow::v1::{
    ResetPointInfo, ResetPoints, VersioningOverride, WorkflowExecutionVersioningInfo,
};

use super::close::with_namespace;
use super::*;
use crate::history_builder::EventAttributes;

fn command(task_queue: &str) -> ContinueAsNewWorkflowExecutionCommandAttributes {
    ContinueAsNewWorkflowExecutionCommandAttributes {
        task_queue: Some(queue(task_queue)),
        workflow_run_timeout: Some(to_proto_duration(Duration::from_secs(50))),
        ..Default::default()
    }
}

fn input(
    command: ContinueAsNewWorkflowExecutionCommandAttributes,
    is_task_queue_in_version: Option<bool>,
) -> ContinueAsNew {
    let link = WorkflowEvent {
        workflow_id: "caller".to_owned(),
        ..Default::default()
    };
    ContinueAsNew {
        workflow_task_completed_event_id: 4,
        command,
        new_run_id: "next".to_owned(),
        request_id: "next-request".to_owned(),
        parent_namespace: "parent-namespace".to_owned(),
        start_event: HistoryEvent {
            links: vec![Link {
                variant: Some(Variant::WorkflowEvent(link)),
            }],
            attributes: Some(WorkflowExecutionStartedEventAttributes::default().into_attributes()),
            ..Default::default()
        },
        is_task_queue_in_version,
    }
}

/// The start event of a new run, which this writes. The run must have got the entry of its namespace
/// from the previous one, because nothing else provides it in the engine.
fn written_start(state: &mut MutableState) -> HistoryEvent {
    let closed = state.close_transaction_as_snapshot(TransactionPolicy::Active, None);
    let (_, batches) = closed.unwrap();
    batches[0].events[0].clone().into_message()
}

fn started(state: &mut MutableState) -> WorkflowExecutionStartedEventAttributes {
    let event = written_start(state);
    let start = WorkflowExecutionStartedEventAttributes::of(&event);
    start.unwrap().clone()
}

fn deployment_version() -> WorkerDeploymentVersion {
    WorkerDeploymentVersion {
        deployment_name: "deployment".to_owned(),
        build_id: "build".to_owned(),
    }
}

fn versioned_run(behavior: VersioningBehavior) -> MutableState {
    let (mut state, _) = run_after_first_task();
    with_namespace(&mut state);
    state.execution_info.versioning_info = Some(WorkflowExecutionVersioningInfo {
        behavior: behavior as i32,
        deployment_version: Some(deployment_version()),
        revision_number: 3,
        ..Default::default()
    });
    state
}

#[test]
fn continued_as_new() {
    let (mut state, _) = run_after_first_task();
    with_namespace(&mut state);
    let info = &mut state.execution_info;
    info.parent_namespace_id = "parent-namespace-id".to_owned();
    info.parent_workflow_id = "parent".to_owned();
    info.parent_run_id = "parent-run".to_owned();
    info.root_workflow_id = "root".to_owned();
    info.root_run_id = "root-run".to_owned();
    info.workflow_execution_timer_task_status = 1;
    info.priority = Some(Priority {
        priority_key: 2,
        ..Default::default()
    });
    info.auto_reset_points = Some(ResetPoints {
        points: vec![ResetPointInfo {
            run_id: "run".to_owned(),
            ..Default::default()
        }],
    });

    let (event, mut next) = state
        .add_continued_as_new(input(command("other"), None))
        .unwrap();
    assert_eq!(event.event_id, 5);
    assert_eq!(state.execution_state().status(), Status::ContinuedAsNew);
    assert_eq!(state.execution_info().new_execution_run_id, "next");
    assert!(state.insert_tasks().contains_key(&Category::TRANSFER));

    // Like Go, does not count the copied status of the execution timer (3 bytes) and the branch
    // token (2 + 14).
    let full = size_of(&next.execution_info, &next.execution_state) + next.pending.size();
    assert_eq!(full - next.approximate_size(), 19);
    assert!(!next.has_pending_workflow_task());
    let event = written_start(&mut next);
    assert_eq!(event.links.len(), 1);
    let start = WorkflowExecutionStartedEventAttributes::of(&event);
    let start = start.unwrap().clone();
    assert_eq!(start.continued_execution_run_id, "run");
    assert_eq!(start.first_execution_run_id, "run");
    assert_eq!(start.original_execution_run_id, "next");
    assert_eq!(start.initiator(), ContinueAsNewInitiator::Workflow);
    assert_eq!(start.attempt, 1);
    assert_eq!(start.task_queue, Some(queue("other")));
    assert_eq!(start.workflow_type.unwrap().name, "type");
    assert_eq!(start.parent_workflow_namespace, "parent-namespace");
    assert_eq!(start.parent_workflow_namespace_id, "parent-namespace-id");
    assert_eq!(start.root_workflow_execution.unwrap().workflow_id, "root");
    assert_eq!(start.priority.unwrap().priority_key, 2);
    // From the previous run, because the command has none.
    let task_timeout = Some(to_proto_duration(Duration::from_secs(10)));
    assert_eq!(start.workflow_task_timeout, task_timeout);
    let points = start.prev_auto_reset_points.unwrap().points;
    let expire_time = NOW + chrono::Duration::hours(1);
    assert_eq!(points[0].expire_time, Some(to_proto_timestamp(expire_time)));
    // The next run may start only a second after this one started.
    let backoff = Some(to_proto_duration(Duration::from_secs(1)));
    assert_eq!(start.first_workflow_task_backoff, backoff);

    let info = next.execution_info();
    assert_eq!(info.workflow_execution_timer_task_status, 1);
    assert_eq!(next.execution_state().create_request_id, "next-request");
    let history = next.current_version_history().unwrap();
    assert_eq!(history.branch_token, "branch of next");
}

#[test]
fn continue_as_new_of_a_closed_run() {
    let (mut state, _) = run_after_first_task();
    with_namespace(&mut state);
    let closed = state.add_continued_as_new(input(command("queue"), None));
    closed.unwrap();
    let again = state.add_continued_as_new(input(command("queue"), None));
    assert!(again.is_err());
}

#[test]
fn version_of_the_next_run() {
    use ContinueAsNewVersioningBehavior as Initial;
    use VersioningBehavior::{AutoUpgrade, Pinned};
    let cases = [
        // Behavior, initial behavior, other queue in version, stays pinned, has a source version.
        (Pinned, Initial::Unspecified, None, true, false),
        (Pinned, Initial::Unspecified, Some(true), true, false),
        (Pinned, Initial::Unspecified, Some(false), false, false),
        (Pinned, Initial::AutoUpgrade, None, false, true),
        (Pinned, Initial::AutoUpgrade, Some(false), false, false),
        (AutoUpgrade, Initial::Unspecified, None, false, true),
        (AutoUpgrade, Initial::Unspecified, Some(true), false, true),
        (AutoUpgrade, Initial::Unspecified, Some(false), false, false),
    ];
    for (behavior, initial, is_in_version, is_pinned, has_source) in cases {
        let mut state = versioned_run(behavior);
        let queue = if is_in_version.is_some() {
            "other"
        } else {
            "queue"
        };
        let mut command = command(queue);
        command.initial_versioning_behavior = initial as i32;
        let to_check = state.version_to_check_for_continue_as_new(&command);
        assert_eq!(to_check, is_in_version.map(|_| deployment_version()));

        let input = input(command, is_in_version);
        let (_, mut next) = state.add_continued_as_new(input).unwrap();
        let start = started(&mut next);
        let version = Some(deployment_version());
        assert_eq!(
            start.inherited_pinned_version,
            version.clone().filter(|_| is_pinned)
        );
        let source = start.inherited_auto_upgrade_info;
        assert_eq!(
            source.is_some(),
            has_source,
            "{behavior:?} {is_in_version:?}"
        );
        if let Some(source) = source {
            assert_eq!(source.source_deployment_version, version);
            assert_eq!(source.source_deployment_revision_number, 3);
        }
    }

    let mut state = versioned_run(Pinned);
    let unknown = state.add_continued_as_new(input(command("other"), None));
    assert!(unknown.is_err());
}

#[test]
fn override_of_the_next_run() {
    let pinned = VersioningOverride {
        r#override: Some(Override::Pinned(PinnedOverride {
            behavior: PinnedOverrideBehavior::Pinned as i32,
            version: Some(deployment_version()),
        })),
        ..Default::default()
    };
    for (queue, is_in_version, is_kept) in [
        ("queue", None, true),
        ("other", Some(true), true),
        ("other", Some(false), false),
    ] {
        let mut state = versioned_run(VersioningBehavior::AutoUpgrade);
        let info = state.execution_info.versioning_info.as_mut().unwrap();
        info.versioning_override = Some(pinned.clone());
        let input = input(command(queue), is_in_version);
        let (_, mut next) = state.add_continued_as_new(input).unwrap();
        let expected = is_kept.then(|| pinned.clone());
        assert_eq!(started(&mut next).versioning_override, expected);
    }
}

#[test]
fn minimal_backoff() {
    let (mut state, shard) = scheduled_run();
    state.settings.workflow_id_reuse_minimal_interval = Duration::from_secs(5);
    let seconds = |seconds| Some(to_proto_duration(Duration::from_secs(seconds)));
    // The run is younger than the interval.
    shard.seconds.store(2, Ordering::SeqCst);
    assert_eq!(state.continue_as_new_min_backoff(None), seconds(3));
    assert_eq!(state.continue_as_new_min_backoff(seconds(1)), seconds(3));
    assert_eq!(state.continue_as_new_min_backoff(seconds(4)), seconds(4));
    // It is older.
    shard.seconds.store(7, Ordering::SeqCst);
    assert_eq!(state.continue_as_new_min_backoff(None), None);
    assert_eq!(state.continue_as_new_min_backoff(seconds(1)), seconds(1));
    // It started with a backoff.
    let execution_time = NOW + chrono::Duration::seconds(4);
    state.execution_info.execution_time = Some(to_proto_timestamp(execution_time));
    assert_eq!(state.continue_as_new_min_backoff(None), seconds(2));
    // It closed before the backoff ended.
    shard.seconds.store(2, Ordering::SeqCst);
    assert_eq!(state.continue_as_new_min_backoff(None), seconds(3));
}

#[test]
fn retry_and_cron() {
    for initiator in [
        ContinueAsNewInitiator::Retry,
        ContinueAsNewInitiator::CronSchedule,
    ] {
        let is_retry = initiator == ContinueAsNewInitiator::Retry;
        let mut state = versioned_run(VersioningBehavior::Pinned);
        state.execution_info.attempt = 2;
        let start = WorkflowExecutionStartedEventAttributes {
            inherited_pinned_version: Some(deployment_version()),
            cron_schedule: "@every 1h".to_owned(),
            workflow_run_timeout: Some(to_proto_duration(Duration::from_secs(50))),
            ..Default::default()
        };
        let input = RetryOrCron {
            request_id: "next-request".to_owned(),
            start_event: HistoryEvent {
                attributes: Some(start.into_attributes()),
                ..Default::default()
            },
            previous_session_info: None,
            last_completion_result: None,
            failure: None,
            backoff_interval: Duration::from_secs(20),
            initiator,
        };
        let mut next = state.next_run_in_chain("next", NOW);
        next.add_retry_or_cron_start(&state, input).unwrap();
        let start = started(&mut next);
        assert_eq!(start.initiator(), initiator);
        assert_eq!(start.attempt, if is_retry { 3 } else { 1 });
        assert_eq!(start.inherited_pinned_version.is_some(), is_retry);
        assert_eq!(start.cron_schedule, "@every 1h");
        assert_eq!(start.task_queue, Some(queue("queue")));
        let backoff = Some(to_proto_duration(Duration::from_secs(20)));
        assert_eq!(start.first_workflow_task_backoff, backoff);
    }
}
