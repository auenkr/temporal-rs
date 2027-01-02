use super::*;
use crate::workflow::mutable_state::standalone::Update;
use temporal_proto::temporal::api::common::v1::RetryPolicy;
use temporal_proto::temporal::api::enums::v1::RetryState;
use temporal_proto::temporal::api::failure::v1::{
    ApplicationFailureInfo, Failure, failure::FailureInfo,
};
use temporal_proto::temporal::api::workflowservice::v1::StartActivityExecutionRequest;
use temporal_proto::temporal::server::api::historyservice::v1::RecordActivityTaskStartedRequest;
use temporal_proto::temporal::server::api::token::v1::Task as Token;

fn activity_state() -> (MutableState, Arc<TestShard>) {
    let shard = Arc::new(TestShard::default());
    let state = MutableState::new(
        shard.clone(),
        Settings::default(),
        Arc::new(Namespace::new(namespace_detail(), false, 0)),
        "activity",
        "run",
        NOW,
    );
    (state, shard)
}

fn eager(timeout: Duration, window: Option<Duration>) -> (MutableState, Arc<TestShard>) {
    eager_attempt(timeout, window, None)
}

fn eager_attempt(
    timeout: Duration,
    window: Option<Duration>,
    heartbeat: Option<Duration>,
) -> (MutableState, Arc<TestShard>) {
    let (mut state, shard) = activity_state();
    state
        .create_standalone(StartActivityExecutionRequest {
            request_id: "start".into(),
            request_eager_execution: true,
            schedule_to_close_timeout: Some(to_proto_duration(timeout)),
            start_to_close_timeout: window.map(to_proto_duration),
            heartbeat_timeout: heartbeat.map(to_proto_duration),
            retry_policy: Some(RetryPolicy {
                initial_interval: Some(to_proto_duration(Duration::SECOND)),
                maximum_interval: Some(to_proto_duration(Duration::SECOND)),
                maximum_attempts: 2,
                ..Default::default()
            }),
            ..Default::default()
        })
        .unwrap();
    (state, shard)
}

#[test]
fn pending_reset_uses_original_attempt_deadline_once() {
    let (mut state, shard) = eager(Duration::HOUR, Some(Duration::MINUTE));
    shard.seconds.store(15, Ordering::SeqCst);
    state
        .apply_standalone(&Token::default(), Update::Reset(Default::default()))
        .unwrap();
    let due = NOW + chrono::Duration::minutes(1);
    assert!(!state.expire_standalone(NOW).unwrap());
    assert!(state.expire_standalone(due).is_err());
    shard.seconds.store(60, Ordering::SeqCst);
    assert!(state.expire_standalone(due).unwrap());
    assert!(!state.expire_standalone(due).unwrap());
    assert!(state.standalone_valid(2).unwrap());
    assert_eq!(state.standalone_info(false).unwrap().attempt, 1);
    assert_eq!(state.insert_tasks()[&Category::TRANSFER].len(), 1);
}

#[test]
fn pending_reset_heartbeat_renewal_fences_old_deadlines() {
    let (mut state, shard) = eager_attempt(
        Duration::HOUR,
        Some(Duration::MINUTE),
        Some(Duration::SECOND * 20),
    );
    let token = Token::default();
    shard.seconds.store(5, Ordering::SeqCst);
    state
        .apply_standalone(&token, Update::Heartbeat(None))
        .unwrap();
    shard.seconds.store(10, Ordering::SeqCst);
    state
        .apply_standalone(&token, Update::Reset(Default::default()))
        .unwrap();
    shard.seconds.store(15, Ordering::SeqCst);
    state
        .apply_standalone(&token, Update::Heartbeat(None))
        .unwrap();
    for seconds in [20, 25, 30, 35, 60] {
        shard.seconds.store(seconds, Ordering::SeqCst);
        let fire = NOW + chrono::Duration::seconds(seconds);
        assert_eq!(state.expire_standalone(fire).unwrap(), seconds == 35);
    }
    assert!(state.standalone_valid(2).unwrap());
    assert_eq!(state.insert_tasks()[&Category::TRANSFER].len(), 1);
}

fn after_failure(timeout: Duration) -> (MutableState, Arc<TestShard>) {
    let (mut state, shard) = eager(timeout, None);
    let failure = Failure {
        failure_info: Some(FailureInfo::ApplicationFailureInfo(
            ApplicationFailureInfo {
                next_retry_delay: Some(to_proto_duration(Duration::MINUTE)),
                ..Default::default()
            },
        )),
        ..Default::default()
    };
    state
        .apply_standalone(
            &Token {
                attempt: 1,
                activity_attempt_stamp: 1,
                ..Default::default()
            },
            Update::Fail(Some(Box::new(failure)), "worker".into()),
        )
        .unwrap();
    (state, shard)
}

fn assert_read_only_dispatch(state: &MutableState, due: Time) {
    let nodes = state.chasm_nodes.clone();
    let timer = state.insert_tasks()[&Category::TIMER]
        .iter()
        .find_map(|task| match &task.kind {
            TaskKind::Chasm(timer) => Some(&timer.info),
            _ => None,
        })
        .unwrap();
    let request = state.standalone_dispatch(timer).unwrap().unwrap();
    assert_eq!(request.stamp, 2);
    for _ in 0..2 {
        assert!(state.standalone_dispatch_due(due).unwrap());
        assert_eq!(state.standalone_dispatch(timer).unwrap().unwrap(), request);
    }
    assert_eq!(state.chasm_nodes, nodes);
    assert!(!state.insert_tasks().contains_key(&Category::TRANSFER));
}

#[test]
fn override_survives_policy_cap_and_due_replay() {
    let (state, shard) = after_failure(Duration::HOUR);
    let due = NOW + chrono::Duration::minutes(1);
    let info = state.standalone_info(false).unwrap();
    assert_eq!(info.attempt, 2);
    assert_eq!(
        info.next_attempt_schedule_time,
        Some(to_proto_timestamp(due))
    );
    assert!(!state.standalone_valid(1).unwrap());
    assert!(!state.standalone_dispatch_due(NOW).unwrap());
    assert!(state.standalone_dispatch_due(due).is_err());
    assert!(!state.insert_tasks().contains_key(&Category::TRANSFER));
    shard.seconds.store(60, Ordering::SeqCst);
    assert_read_only_dispatch(&state, due);
    assert!(state.standalone_valid(2).unwrap());
    assert!(
        state
            .standalone_info(false)
            .unwrap()
            .current_retry_interval
            .is_none()
    );
}

#[test]
fn reset_replaces_backoff_with_one_immediate_dispatch() {
    let (mut state, shard) = after_failure(Duration::HOUR);
    let token = Token::default();
    state
        .apply_standalone(&token, Update::Reset(Default::default()))
        .unwrap();
    let info = state.standalone_info(false).unwrap();
    assert_eq!(info.attempt, 1);
    assert!(info.last_failure.is_some());
    assert!(info.current_retry_interval.is_none());
    assert!(info.next_attempt_schedule_time.is_none());
    assert!(!state.standalone_valid(2).unwrap());
    assert!(state.standalone_valid(3).unwrap());
    for seconds in [60, 62] {
        shard.seconds.store(seconds, Ordering::SeqCst);
        let fire = NOW + chrono::Duration::seconds(seconds);
        assert!(!state.standalone_dispatch_due(fire).unwrap());
    }
    assert_eq!(state.insert_tasks()[&Category::TRANSFER].len(), 1);
}

#[test]
fn paused_reset_dispatches_once_on_reset_or_explicit_unpause() {
    use temporal_proto::temporal::api::workflowservice::v1::ResetActivityExecutionRequest;

    for keep_paused in [false, true] {
        let (mut state, shard) = after_failure(Duration::HOUR);
        let token = Token::default();
        state
            .apply_standalone(&token, Update::Pause(Default::default()))
            .unwrap();
        let request = ResetActivityExecutionRequest {
            keep_paused,
            ..Default::default()
        };
        state
            .apply_standalone(&token, Update::Reset(request))
            .unwrap();
        assert_eq!(state.standalone_info(false).unwrap().attempt, 1);
        assert_eq!(state.standalone_valid(4).unwrap(), !keep_paused);
        shard.seconds.store(62, Ordering::SeqCst);
        let fire = NOW + chrono::Duration::seconds(62);
        assert!(!state.standalone_dispatch_due(fire).unwrap());
        if keep_paused {
            assert!(!state.insert_tasks().contains_key(&Category::TRANSFER));
            state
                .apply_standalone(&token, Update::Unpause(Default::default()))
                .unwrap();
            assert!(state.standalone_valid(5).unwrap());
        }
        assert_eq!(state.insert_tasks()[&Category::TRANSFER].len(), 1);
    }
}

#[test]
fn paused_retry_waits_for_later_of_resume_and_backoff() {
    for seconds in [30, 70] {
        let (mut state, shard) = after_failure(Duration::HOUR);
        let token = Token::default();
        state
            .apply_standalone(&token, Update::Pause(Default::default()))
            .unwrap();
        assert!(!state.standalone_valid(2).unwrap());
        let due = NOW + chrono::Duration::minutes(1);
        shard.seconds.store(seconds, Ordering::SeqCst);
        if seconds > 60 {
            assert!(!state.standalone_dispatch_due(due).unwrap());
        }
        state
            .apply_standalone(&token, Update::Unpause(Default::default()))
            .unwrap();
        assert!(state.standalone_valid(4).unwrap());
        let info = state.standalone_info(false).unwrap();
        assert_eq!(info.attempt, 2);
        assert_eq!(
            info.next_attempt_schedule_time,
            (seconds < 60).then(|| to_proto_timestamp(due))
        );
        assert_eq!(
            state.insert_tasks().contains_key(&Category::TRANSFER),
            seconds > 60
        );
    }
}

#[test]
fn cancellation_fences_both_retry_timers() {
    let (mut state, shard) = after_failure(Duration::HOUR);
    state
        .apply_standalone(&Token::default(), Update::RequestCancel(Default::default()))
        .unwrap();
    assert!(!state.is_running());
    assert!(!state.standalone_valid(2).unwrap());
    for seconds in [60, 62] {
        shard.seconds.store(seconds, Ordering::SeqCst);
        let fire = NOW + chrono::Duration::seconds(seconds);
        assert!(!state.standalone_dispatch_due(fire).unwrap());
    }
    assert!(!state.insert_tasks().contains_key(&Category::TRANSFER));
}

#[test]
fn retry_at_schedule_to_close_deadline_is_terminal() {
    let (state, _) = after_failure(Duration::MINUTE);
    let outcome = state.standalone_outcome().unwrap().unwrap();
    assert_eq!(outcome.retry_state(), RetryState::Timeout);
    assert!(!state.standalone_dispatch_due(NOW).unwrap());
    assert!(!state.insert_tasks().contains_key(&Category::TIMER));
}

#[test]
fn timeout_replay_cannot_schedule_a_second_retry() {
    let (mut state, shard) = eager(Duration::MINUTE, Some(Duration::SECOND));
    let fire = NOW + chrono::Duration::seconds(1);
    assert!(!state.expire_standalone(NOW).unwrap());
    shard.seconds.store(1, Ordering::SeqCst);
    assert!(state.expire_standalone(fire).unwrap());
    assert!(!state.expire_standalone(fire).unwrap());
    assert!(!state.standalone_dispatch_due(fire).unwrap());
    assert!(state.standalone_valid(2).unwrap());
    shard.seconds.store(2, Ordering::SeqCst);
    let due = NOW + chrono::Duration::seconds(2);
    assert_read_only_dispatch(&state, due);
}

#[test]
fn timeout_retry_deadline_preserves_distinct_attempt_and_outcome() {
    let (mut state, shard) = eager(Duration::from_secs(2), Some(Duration::SECOND));
    shard.seconds.store(1, Ordering::SeqCst);
    assert!(state.expire_standalone(state.now()).unwrap());
    let outcome = state.standalone_outcome().unwrap().unwrap();
    assert_eq!(outcome.retry_state(), RetryState::Timeout);
    let last = state.standalone_info(false).unwrap().last_failure.unwrap();
    assert_eq!(last.message, "activity StartToClose timeout");
    use temporal_proto::temporal::api::activity::v1::activity_execution_outcome::Value;
    let Some(Value::Failure(deadline)) = outcome.value else {
        panic!("expected timeout outcome");
    };
    let Some(FailureInfo::TimeoutFailureInfo(info)) = deadline.failure_info else {
        panic!("expected deadline failure");
    };
    assert_eq!(info.timeout_type(), TimeoutType::ScheduleToClose);
    assert!(!state.standalone_dispatch_due(state.now()).unwrap());
}

#[test]
fn matching_pickup_arms_once_and_heartbeat_supersedes_first_wake() {
    let (mut state, shard) = activity_state();
    let request = StartActivityExecutionRequest {
        request_id: "scheduled".into(),
        start_to_close_timeout: Some(to_proto_duration(Duration::MINUTE)),
        heartbeat_timeout: Some(to_proto_duration(Duration::from_secs(5))),
        retry_policy: Some(RetryPolicy {
            initial_interval: Some(to_proto_duration(Duration::SECOND)),
            maximum_attempts: 2,
            ..Default::default()
        }),
        ..Default::default()
    };
    assert!(state.create_standalone(request).unwrap().is_none());
    assert_eq!(timers(&state), 0);
    shard.seconds.store(10, Ordering::SeqCst);
    let pickup = RecordActivityTaskStartedRequest {
        request_id: "pickup".into(),
        stamp: 1,
        poll_request: Some(Default::default()),
        ..Default::default()
    };
    state.start_standalone_attempt(pickup.clone()).unwrap();
    assert_eq!(timers(&state), 2);
    state.start_standalone_attempt(pickup).unwrap();
    assert_eq!(timers(&state), 2);
    shard.seconds.store(12, Ordering::SeqCst);
    let token = Token {
        attempt: 1,
        activity_attempt_stamp: 1,
        ..Default::default()
    };
    state
        .apply_standalone(&token, Update::Heartbeat(None))
        .unwrap();
    shard.seconds.store(15, Ordering::SeqCst);
    assert!(!state.expire_standalone(state.now()).unwrap());
    shard.seconds.store(17, Ordering::SeqCst);
    assert!(state.expire_standalone(state.now()).unwrap());
    assert!(state.standalone_valid(2).unwrap());
    assert!(!state.expire_standalone(state.now()).unwrap());
}

#[test]
fn heartbeat_timer_uses_current_stamp_after_running_options_change() {
    use prost::Message;
    use temporal_persistence::blob::DataBlob;
    use temporal_proto::temporal::server::chasm::lib::activity::proto::v1::ActivityAttemptState;

    let (mut state, shard) = activity_state();
    state
        .create_standalone(StartActivityExecutionRequest {
            request_id: "start".into(),
            request_eager_execution: true,
            heartbeat_timeout: Some(to_proto_duration(Duration::from_secs(5))),
            retry_policy: Some(RetryPolicy {
                maximum_attempts: 1,
                ..Default::default()
            }),
            ..Default::default()
        })
        .unwrap();
    // Go updates the timer stamp without invalidating the running worker's token.
    let node = state.chasm_nodes.get_mut("LastAttempt").unwrap();
    let mut attempt =
        ActivityAttemptState::decode(node.data.as_ref().unwrap().data.as_slice()).unwrap();
    assert_eq!((attempt.stamp, attempt.started_stamp), (1, 1));
    attempt.stamp = 2;
    node.data = Some(DataBlob::proto3(attempt.encode_to_vec()));

    shard.seconds.store(5, Ordering::SeqCst);
    assert!(!state.expire_standalone(state.now()).unwrap());
    let worker = Token {
        attempt: 1,
        activity_attempt_stamp: 1,
        ..Default::default()
    };
    state
        .apply_standalone(&worker, Update::Heartbeat(None))
        .unwrap();
    shard.seconds.store(10, Ordering::SeqCst);
    assert!(state.expire_standalone(state.now()).unwrap());
    assert!(!state.is_running());
}

#[test]
fn standalone_visibility_fences_open_task_after_close() {
    use crate::engine::background::visibility_base;
    let (mut state, _) = eager(Duration::HOUR, Some(Duration::MINUTE));
    let open = state.insert_tasks()[&Category::VISIBILITY][0].clone();
    let TaskKind::Chasm(start) = &open.kind else {
        panic!("expected CHASM visibility")
    };
    let mut base = visibility_base(&state, &open, 7);
    assert!(state.activity_visibility(&start.info, &mut base).unwrap());
    assert_eq!(
        base.search_attributes.unwrap().indexed_fields["TemporalLowCardinalityKeyword01"].data,
        r#""Running""#
    );
    state
        .apply_standalone(&Token::default(), Update::Terminate(Default::default()))
        .unwrap();
    let close = &state.insert_tasks()[&Category::VISIBILITY][1];
    let TaskKind::Chasm(end) = &close.kind else {
        panic!("expected CHASM visibility")
    };
    let mut base = visibility_base(&state, close, 7);
    assert!(!state.activity_visibility(&start.info, &mut base).unwrap());
    assert!(state.activity_visibility(&end.info, &mut base).unwrap());
    assert_eq!(
        base.search_attributes.unwrap().indexed_fields["TemporalLowCardinalityKeyword01"].data,
        r#""Terminated""#
    );
}

#[test]
fn paused_delayed_start_fences_old_dispatch_and_anchors_pickup_to_resume() {
    for resume in [30, 90] {
        let (mut state, shard) = activity_state();
        let request = StartActivityExecutionRequest {
            request_id: "delayed".into(),
            request_eager_execution: true,
            start_delay: Some(to_proto_duration(Duration::MINUTE)),
            schedule_to_start_timeout: Some(to_proto_duration(Duration::from_secs(5))),
            ..Default::default()
        };
        assert!(state.create_standalone(request).unwrap().is_none());
        assert!(!state.insert_tasks().contains_key(&Category::TRANSFER));
        let due = NOW + chrono::Duration::minutes(1);
        assert!(state.standalone_dispatch_due(due).is_err());
        let token = Token::default();
        state
            .apply_standalone(&token, Update::Pause(Default::default()))
            .unwrap();
        assert!(!state.standalone_valid(1).unwrap());
        shard.seconds.store(resume, Ordering::SeqCst);
        assert!(!state.standalone_dispatch_due(due).unwrap());
        state
            .apply_standalone(&token, Update::Unpause(Default::default()))
            .unwrap();
        assert!(!state.standalone_valid(1).unwrap());
        assert!(state.standalone_valid(3).unwrap());
        assert_eq!(
            state.insert_tasks().contains_key(&Category::TRANSFER),
            resume > 60
        );
        let dispatch = resume.max(60);
        shard.seconds.store(dispatch, Ordering::SeqCst);
        assert_eq!(state.standalone_dispatch_due(due).unwrap(), resume < 60);
        assert!(!state.expire_standalone(state.now()).unwrap());
        shard.seconds.store(dispatch + 5, Ordering::SeqCst);
        assert!(state.expire_standalone(state.now()).unwrap());
        assert!(!state.standalone_valid(3).unwrap());
    }
}
