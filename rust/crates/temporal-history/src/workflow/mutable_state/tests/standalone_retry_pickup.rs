use super::*;
use prost::Message;
use temporal_proto::temporal::api::enums::v1::RetryState;
use temporal_proto::temporal::api::workflowservice::v1::StartActivityExecutionRequest;
use temporal_proto::temporal::server::api::historyservice::v1::RecordActivityTaskStartedRequest;
use temporal_proto::temporal::server::api::persistence::v1::chasm_node_metadata::Attributes;
use temporal_proto::temporal::server::chasm::lib::activity::proto::v1::ScheduleToStartTimeoutTask;

fn waiting() -> (MutableState, Arc<TestShard>) {
    let shard = Arc::new(TestShard::default());
    let mut state = MutableState::new(
        shard.clone(),
        Settings::default(),
        Arc::new(Namespace::new(namespace_detail(), false, 0)),
        "activity",
        "run",
        NOW,
    );
    let request = StartActivityExecutionRequest {
        request_id: "scheduled".into(),
        schedule_to_start_timeout: Some(to_proto_duration(Duration::SECOND)),
        start_to_close_timeout: Some(to_proto_duration(Duration::MINUTE)),
        ..Default::default()
    };
    assert!(state.create_standalone(request).unwrap().is_none());
    assert_eq!(timers(&state), 1);
    (state, shard)
}

fn pickup() -> RecordActivityTaskStartedRequest {
    RecordActivityTaskStartedRequest {
        request_id: "pickup".into(),
        stamp: 1,
        poll_request: Some(Default::default()),
        ..Default::default()
    }
}

#[test]
fn history_expires_waiting_attempt_once_without_matching() {
    let (mut state, shard) = waiting();
    assert!(!state.expire_standalone(NOW).unwrap());
    shard.seconds.store(1, Ordering::SeqCst);
    assert!(state.expire_standalone(state.now()).unwrap());
    assert!(!state.expire_standalone(state.now()).unwrap());
    assert!(!state.standalone_valid(1).unwrap());
    assert!(state.start_standalone_attempt(pickup()).is_err());
    let outcome = state.standalone_outcome().unwrap().unwrap();
    assert_eq!(outcome.retry_state(), RetryState::Timeout);
    assert!(state.standalone_info(false).unwrap().last_failure.is_none());
}

#[test]
fn stale_pickup_stamp_and_wake_after_start_are_inert() {
    let (mut state, shard) = waiting();
    let root = state.chasm_nodes.get_mut("").unwrap();
    let Some(Attributes::ComponentAttributes(attrs)) = root.metadata.attributes.as_mut() else {
        panic!("missing activity component");
    };
    let task = &mut attrs.pure_tasks[0];
    assert_eq!(
        task.type_id,
        temporal_chasm::type_id::generate_type_id("activity.scheduleToStartTimer")
    );
    let data = task.data.as_mut().unwrap();
    let timer = ScheduleToStartTimeoutTask::decode(data.data.as_ref()).unwrap();
    assert_eq!(timer.stamp, 1);
    let stale = ScheduleToStartTimeoutTask { stamp: 2 };
    data.data = stale.encode_to_vec().into();
    shard.seconds.store(1, Ordering::SeqCst);
    assert!(!state.expire_standalone(state.now()).unwrap());
    assert!(state.standalone_valid(1).unwrap());

    let (mut state, shard) = waiting();
    state.start_standalone_attempt(pickup()).unwrap();
    shard.seconds.store(1, Ordering::SeqCst);
    assert!(!state.expire_standalone(state.now()).unwrap());
    assert!(state.standalone_outcome().unwrap().is_none());
}
