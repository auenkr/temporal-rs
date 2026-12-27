use super::*;
use crate::workflow::mutable_state::standalone::Update;
use temporal_proto::temporal::api::common::v1::RetryPolicy;
use temporal_proto::temporal::api::enums::v1::RetryState;
use temporal_proto::temporal::api::failure::v1::{
    ApplicationFailureInfo, Failure, failure::FailureInfo,
};
use temporal_proto::temporal::api::workflowservice::v1::StartActivityExecutionRequest;
use temporal_proto::temporal::server::api::token::v1::Task as Token;

fn eager(timeout: Duration, window: Option<Duration>) -> (MutableState, Arc<TestShard>) {
    let shard = Arc::new(TestShard::default());
    let mut state = MutableState::new(
        shard.clone(),
        Settings::default(),
        Arc::new(Namespace::new(namespace_detail(), false, 0)),
        "activity",
        "run",
        NOW,
    );
    state
        .create_standalone(StartActivityExecutionRequest {
            request_id: "start".into(),
            request_eager_execution: true,
            schedule_to_close_timeout: Some(to_proto_duration(timeout)),
            start_to_close_timeout: window.map(to_proto_duration),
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
        assert!(state.standalone_retry_due(due).unwrap());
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
    assert!(!state.standalone_retry_due(NOW).unwrap());
    assert!(state.standalone_retry_due(due).is_err());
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
fn retry_at_schedule_to_close_deadline_is_terminal() {
    let (state, _) = after_failure(Duration::MINUTE);
    let outcome = state.standalone_outcome().unwrap().unwrap();
    assert_eq!(outcome.retry_state(), RetryState::Timeout);
    assert!(!state.standalone_retry_due(NOW).unwrap());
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
    assert!(!state.standalone_retry_due(fire).unwrap());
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
    assert!(!state.standalone_retry_due(state.now()).unwrap());
}
