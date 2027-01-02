//! The cases of `context_test.go`, and what must hold when the result of a write is unknown.

use temporal_common::backoff::Exponential;
use temporal_common::error::ErrorKind;
use temporal_common::headers::caller_type;
use temporal_common::metrics::RecordedValue;
use temporal_persistence::manager::execution::{
    ConflictResolveWorkflowExecutionRequest, CreateWorkflowExecutionRequest,
    UpdateWorkflowExecutionRequest, WorkflowEvents, WorkflowMutation, WorkflowSnapshot,
};
use temporal_persistence::manager::history::{
    AppendHistoryNodesRequest, AppendRawHistoryNodesRequest,
};
use temporal_persistence::manager::history_branch::new_history_branch;
use temporal_persistence::types::{
    ConflictResolveWorkflowMode, CreateWorkflowMode, UpdateWorkflowMode, WorkflowKeyRequest,
};
use temporal_proto::temporal::api::enums::v1::ReplicationState;
use temporal_proto::temporal::api::history::v1::HistoryEvent;

use super::*;
use crate::error::Error;
use crate::shard::handover::tests::namespace;
use crate::shard::{
    DeleteWorkflowExecution, is_shard_ownership_lost, replication_reader_id,
    to_persistence_task_key,
};
use crate::tasks::DeleteStage;
use crate::time::{ZERO, to_proto_timestamp};
use crate::workflow::mutable_state::Shard;

const BITS: u32 = super::super::RANGE_SIZE_BITS;

fn range_of(task: Key) -> i64 {
    task.task_id >> BITS
}

fn is_status_unknown(error: &Error) -> bool {
    matches!(error, Error::Service(error) if matches!(error.kind(), ErrorKind::Unavailable))
}

async fn failing(host: &Host, call: &'static str, error: PersistenceError) {
    host.store.plan(call, [Plan::Fail(error)]);
}

// Writes

#[tokio::test(start_paused = true)]
async fn scheduled_times_are_later_than_what_queues_read() {
    let host = Host::new().await;
    let shard = host.shard().await;
    let read = shard.queue_exclusive_high_read_watermark(Category::TIMER);
    let now = add(start_time(), Duration::MINUTE);
    host.time.update(now);

    let ms = Duration::MILLISECOND;
    for (time, expected) in [
        (add(read.fire_time, -Duration::MINUTE), add(now, ms)),
        (add(now, -Duration::from_millis(500)), add(now, ms)),
        (add(now, Duration::MINUTE), add(now, Duration::MINUTE + ms)),
    ] {
        let before = host.store.keys(Category::TIMER);
        shard
            .add_tasks(add_request([timer_task(time)]))
            .await
            .unwrap();
        let after = host.store.keys(Category::TIMER);
        let key = after.iter().find(|key| !before.contains(key)).unwrap();
        assert_eq!(key.fire_time, expected);
        assert!(*key >= read);
    }
}

#[tokio::test(start_paused = true)]
async fn engine_gets_written_tasks() {
    let host = Host::new().await;
    let shard = host.shard().await;
    let request = add_request([transfer_task(), timer_task(start_time()), transfer_task()]);
    shard.add_tasks(request).await.unwrap();

    let notified = host.engines.last().take();
    assert_eq!(notified.len(), 1);
    for category in [Category::TRANSFER, Category::TIMER] {
        let keys: Vec<_> = notified[0][&category].iter().map(Task::key).collect();
        assert_eq!(keys, host.store.keys(category));
        assert!(keys.iter().all(|key| range_of(*key) == RANGE + 1));
    }
}

#[tokio::test(start_paused = true)]
async fn failed_write_changes_nothing() {
    let host = Host::new().await;
    let shard = host.shard().await;
    failing(&host, "add_tasks", resource_exhausted()).await;
    let result = shard.add_tasks(add_request([transfer_task()])).await;
    assert_eq!(result, Err(resource_exhausted().into()));
    assert!(host.engines.last().take().is_empty());
    assert_eq!(shard.range_id(), RANGE + 1);
    assert_eq!(shard.state().phase, Phase::Acquired);
}

/// The queues must not read past the write, and the next one gets a new range ID.
#[tokio::test(start_paused = true)]
async fn unknown_result_renews_the_range() {
    for plan in [
        Plan::Fail(unavailable()),
        Plan::Fail(PersistenceError::Timeout("test".into())),
        Plan::LoseAnswer,
        Plan::Hang,
        Plan::Slow(Duration::MINUTE),
    ] {
        let host = Host::new().await;
        let shard = host.shard().await;
        let applied = matches!(plan, Plan::LoseAnswer);
        host.store.plan("add_tasks", [plan.clone()]);
        host.store
            .plan("update_shard", [Plan::Slow(Duration::SECOND)]);

        let result = shard.add_tasks(add_request([transfer_task()])).await;
        assert!(result.is_err(), "{plan:?}");
        // The task may exist, so the queue has to look.
        assert_eq!(host.engines.last().take().len(), 1, "{plan:?}");

        assert_eq!(shard.state().phase, Phase::Acquiring);
        assert!(shard.is_valid());
        let watermark = shard.queue_exclusive_high_read_watermark(Category::TRANSFER);
        assert_eq!(watermark, Key::immediate((RANGE + 1) << BITS), "{plan:?}");
        // An update already renewing the range holds the gate. A second write must
        // either fail or wait for the new range, never use the uncertain range.
        let second = shard.add_tasks(add_request([transfer_task()])).await;
        if let Err(error) = &second {
            assert!(is_status_unknown(error));
        }

        acquired(&shard).await;
        assert_eq!(shard.range_id(), RANGE + 2);
        assert_eq!(host.store.range_id(SHARD), RANGE + 2);
        let watermark = shard.queue_exclusive_high_read_watermark(Category::TRANSFER);
        let next = ((RANGE + 2) << BITS) + i64::from(second.is_ok());
        assert_eq!(watermark, Key::immediate(next));
        assert_eq!(host.engines.all().len(), 1, "the engine stays");

        shard
            .add_tasks(add_request([transfer_task()]))
            .await
            .unwrap();
        let keys = host.store.keys(Category::TRANSFER);
        assert_eq!(
            keys.len(),
            1 + usize::from(applied) + usize::from(second.is_ok())
        );
        assert_eq!(
            keys.iter()
                .filter(|key| range_of(**key) == RANGE + 1)
                .count(),
            usize::from(applied)
        );
        assert!(
            keys.iter()
                .all(|key| matches!(range_of(*key) - RANGE, 1 | 2))
        );
        assert_eq!(range_of(*keys.last().unwrap()), RANGE + 2);
    }
}

/// A write that reaches the database after the range ID was renewed.
#[tokio::test(start_paused = true)]
async fn late_write_never_succeeds() {
    let host = Host::new().await;
    let shard = host.shard().await;
    let late = Plan::Late(Duration::MINUTE);
    host.store.plan("add_tasks", [late]);
    let result = shard.add_tasks(add_request([transfer_task()])).await;
    assert!(matches!(
        result,
        Err(Error::Persistence(PersistenceError::Timeout(_)))
    ));
    acquired(&shard).await;
    tokio::time::sleep(Duration::HOUR.to_std()).await;
    assert!(host.store.keys(Category::TRANSFER).is_empty());
}

#[tokio::test(start_paused = true)]
async fn write_completes_without_its_caller() {
    let host = Host::new().await;
    let shard = host.shard().await;
    host.store.plan("add_tasks", [Plan::Slow(Duration::SECOND)]);
    let write = shard.add_tasks(add_request([transfer_task()]));
    let limit = Duration::from_millis(100).to_std();
    assert!(tokio::time::timeout(limit, write).await.is_err());

    let first = Key::immediate((RANGE + 1) << BITS);
    let watermark = || shard.queue_exclusive_high_read_watermark(Category::TRANSFER);
    assert_eq!(watermark(), first);
    eventually("write", || !host.engines.last().take().is_empty()).await;
    assert_eq!(host.store.keys(Category::TRANSFER), [first]);
    assert_eq!(watermark(), Key::immediate(first.task_id + 1));
    assert_eq!(shard.range_id(), RANGE + 1);
}

/// The permit of the shard is taken, for example by a write that waits for a locked row.
#[tokio::test(start_paused = true)]
async fn caller_that_leaves_before_its_turn_writes_nothing() {
    let host = Host::new().await;
    let shard = host.shard().await;
    host.store.plan("add_tasks", [Plan::Slow(Duration::SECOND)]);
    let slow = shard.add_tasks(add_request([transfer_task()]));
    let left = async {
        tokio::task::yield_now().await;
        let limit = Duration::from_millis(100).to_std();
        let write = shard.add_tasks(add_request([transfer_task()]));
        assert!(tokio::time::timeout(limit, write).await.is_err());
    };
    let (slow, ()) = tokio::join!(slow, left);
    slow.unwrap();
    tokio::time::sleep(Duration::MINUTE.to_std()).await;
    assert_eq!(host.store.keys(Category::TRANSFER).len(), 1);
    shard
        .add_tasks(add_request([transfer_task()]))
        .await
        .unwrap();
}

#[tokio::test(start_paused = true)]
async fn writes_end_with_their_request_but_get_two_seconds() {
    for (left, takes, written) in [
        (1_000, 1_900, true),
        (1_000, 2_100, false),
        (5_000, 4_900, true),
        (5_000, 5_100, false),
        (30_000, 15_000, true),
    ] {
        let host = Host::new().await;
        let shard = host.shard().await;
        host.store
            .plan("add_tasks", [Plan::Slow(Duration::from_millis(takes))]);
        let deadline = tokio::time::Instant::now() + Duration::from_millis(left).to_std();
        let write = shard.add_tasks(add_request([transfer_task()]));
        let result = temporal_common::deadline::scope(deadline, write).await;
        assert_eq!(result.is_ok(), written, "{left} {takes}: {result:?}");
        assert_eq!(
            host.store.keys(Category::TRANSFER).len(),
            usize::from(written)
        );
    }
}

/// Two hosts have the shard. Only the one with the newer range ID can write.
#[tokio::test(start_paused = true)]
async fn previous_owner_cannot_write() {
    let host = Host::new().await;
    let old = host.shard().await;
    let old_engine = host.engines.last();
    let new = host.start_shard("other");
    new.engine().await.unwrap();
    assert!(old.is_valid(), "it does not know yet");

    let error = old
        .add_tasks(add_request([transfer_task()]))
        .await
        .unwrap_err();
    assert!(is_shard_ownership_lost(&error));
    assert!(!old.is_valid() && old.stopped_for_ownership_lost());
    assert!(host.store.keys(Category::TRANSFER).is_empty());
    assert!(old_engine.take().is_empty());
    stopped(&old).await;
    assert!(old_engine.is_stopped());

    // No calls of the store any more.
    let calls = host.store.count("add_tasks");
    let error = old
        .add_tasks(add_request([transfer_task()]))
        .await
        .unwrap_err();
    assert!(is_shard_ownership_lost(&error));
    assert_eq!(host.store.count("add_tasks"), calls);

    new.add_tasks(add_request([transfer_task()])).await.unwrap();
    assert_eq!(range_of(host.store.keys(Category::TRANSFER)[0]), RANGE + 2);
    assert_eq!(host.store.info(SHARD).owner, "other");
}

#[tokio::test(start_paused = true)]
async fn used_up_range_is_renewed() {
    const SMALL: u32 = 4;
    let host = Host::with(FakeStore::new(), |services| {
        services.config.range_size_bits = SMALL;
        services.config.shard_io_concurrency = Property::fixed(10);
    })
    .await;
    let shard = host.shard().await;
    let writes = (0..40).map(|_| {
        let request = add_request((0..5).map(|_| transfer_task()));
        shard.add_tasks(request)
    });
    for result in futures_util::future::join_all(writes).await {
        result.unwrap();
    }
    let keys = host.store.keys(Category::TRANSFER);
    assert_eq!(keys.len(), 200);
    // Three writes of five tasks fit into sixteen IDs.
    assert_eq!(host.store.range_id(SHARD), RANGE + 14);
    assert_eq!(host.store.info(SHARD).stolen_since_renew, 1);

    let request = add_request((0..17).map(|_| transfer_task()));
    let error = shard.add_tasks(request).await.unwrap_err();
    assert!(error.to_string().contains("more tasks than a range"));
    assert!(shard.is_valid());
}

#[tokio::test(start_paused = true)]
async fn generated_ids_do_not_run_out() {
    const SMALL: u32 = 5;
    let host = Host::with(FakeStore::new(), |services| {
        services.config.range_size_bits = SMALL;
    })
    .await;
    let shard = host.shard().await;
    let mut previous = 0;
    for _ in 0..200 {
        let ids = shard.generate_task_ids(1).unwrap();
        assert!(ids[0] > previous);
        previous = ids[0];
        tokio::time::sleep(std::time::Duration::from_millis(1)).await;
    }

    // Without time for the renewal it fails with a retryable error.
    let results: Vec<_> = (0..40).map(|_| shard.generate_task_ids(1)).collect();
    assert!(is_status_unknown(
        results.last().unwrap().as_ref().unwrap_err()
    ));
    let range = shard.range_id();
    eventually("renewal", || shard.range_id() > range).await;
    assert!(shard.generate_task_ids(1).unwrap()[0] > previous);
}

// Deletion

const ALL_STAGES: DeleteStage = DeleteStage(0b1_1111);

fn delete_request(namespace_id: &str) -> DeleteWorkflowExecution {
    let key = key(namespace_id);
    DeleteWorkflowExecution {
        archetype_id: 7,
        last_write_version: 11,
        branch_token: new_history_branch(key.run_id.as_str(), None, Vec::new()),
        close_visibility_task_id: 0,
        close_time: ZERO,
        start_time: start_time(),
        create_time: add(start_time(), -Duration::HOUR),
        is_retention_delete: true,
        key,
    }
}

fn delete_calls(host: &Host) -> [usize; 4] {
    [
        "add_tasks",
        "delete_current",
        "delete_mutable_state",
        "delete_history",
    ]
    .map(|call| host.store.count(call))
}

#[tokio::test(start_paused = true)]
async fn delete_in_stages() {
    use DeleteStage as D;
    let host = Host::new().await;
    let shard = host.shard().await;
    let request = delete_request(LOCAL_NS);
    let mut expected = [0; 4];
    for (done, calls) in [
        (0, [1, 1, 1, 1]),
        (D::VISIBILITY.0, [0, 1, 1, 1]),
        (D::VISIBILITY.0 | D::CURRENT.0, [0, 0, 1, 1]),
        (
            D::VISIBILITY.0 | D::CURRENT.0 | D::MUTABLE_STATE.0,
            [0, 0, 0, 1],
        ),
        (ALL_STAGES.0, [0, 0, 0, 0]),
    ] {
        let mut stage = DeleteStage(done);
        shard
            .delete_workflow_execution(request.clone(), &mut stage)
            .await
            .unwrap();
        assert_eq!(stage, ALL_STAGES);
        for (expected, calls) in expected.iter_mut().zip(calls) {
            *expected += calls;
        }
        assert_eq!(delete_calls(&host), expected, "{done}");
    }

    let tasks = host.store.tasks(Category::VISIBILITY);
    let expected = TaskKind::DeleteVisibility {
        archetype_id: 7,
        close_execution_visibility_task_id: 0,
        close_time: ZERO,
        start_time: request.start_time,
        create_time: request.create_time,
        is_retention_delete: true,
    };
    assert_eq!(tasks.len(), 1);
    assert_eq!(tasks[0].kind, expected);
    assert_eq!(tasks[0].workflow_key, request.key);
    assert!(host.store.keys(Category::REPLICATION).is_empty());
}

#[tokio::test(start_paused = true)]
async fn delete_goes_on_after_errors() {
    use DeleteStage as D;
    let host = Host::new().await;
    let shard = host.shard().await;
    let engine = host.engines.last();
    let request = delete_request(LOCAL_NS);
    let mut stage = DeleteStage::default();
    let first = D::VISIBILITY.0 | D::REPLICATION.0;
    for (call, done, notified) in [
        ("add_tasks", 0, 0),
        ("delete_current", first, 1),
        ("delete_mutable_state", first | D::CURRENT.0, 0),
        (
            "delete_history",
            first | D::CURRENT.0 | D::MUTABLE_STATE.0,
            0,
        ),
    ] {
        failing(&host, call, resource_exhausted()).await;
        let result = shard
            .delete_workflow_execution(request.clone(), &mut stage)
            .await;
        assert!(result.is_err(), "{call}");
        assert_eq!(stage, DeleteStage(done), "{call}");
        assert_eq!(engine.take().len(), notified, "{call}");
    }
    shard
        .delete_workflow_execution(request, &mut stage)
        .await
        .unwrap();
    assert_eq!(stage, ALL_STAGES);
    assert_eq!(delete_calls(&host), [2, 2, 2, 2]);
}

#[tokio::test(start_paused = true)]
async fn delete_in_other_clusters() {
    for (namespace_id, tasks, replicated) in [
        (ACTIVE_NS, 1, true),
        (STANDBY_NS, 1, false),
        ("deleted", 0, false),
    ] {
        let host = Host::new().await;
        let shard = host.shard().await;
        let mut stage = DeleteStage::default();
        shard
            .delete_workflow_execution(delete_request(namespace_id), &mut stage)
            .await
            .unwrap();
        assert_eq!(stage, ALL_STAGES);
        assert_eq!(host.store.keys(Category::VISIBILITY).len(), tasks);
        let replication = host.store.tasks(Category::REPLICATION);
        let kinds: Vec<_> = replication.into_iter().map(|task| task.kind).collect();
        let expected = TaskKind::DeleteExecutionReplication {
            archetype_id: 7,
            version: 11,
        };
        assert_eq!(kinds, vec![expected; usize::from(replicated)]);
    }
}

// Acquisition

async fn host_with_attempts(attempts: u32) -> Host {
    Host::with(FakeStore::new(), |services| {
        services.config.acquire_retry_policy =
            Exponential::new(Duration::MILLISECOND).max_attempts(attempts);
    })
    .await
}

#[tokio::test(start_paused = true)]
async fn lost_ownership_ends_acquisition() {
    let host = host_with_attempts(5).await;
    failing(&host, "update_shard", ownership_lost(SHARD)).await;
    let shard = host.start_shard("owner");
    assert!(is_shard_ownership_lost(
        &shard.engine().await.err().unwrap()
    ));
    stopped(&shard).await;
    assert!(shard.stopped_for_ownership_lost());
    assert_eq!(host.store.count("update_shard"), 1);
    assert!(host.engines.all().is_empty());
}

#[tokio::test(start_paused = true)]
async fn acquisition_is_retried() {
    for (failures, succeeds) in [(0, true), (1, true), (4, true), (5, false)] {
        let host = host_with_attempts(5).await;
        let fail = Plan::Fail(PersistenceError::DeadlineExceeded("test".into()));
        host.store.plan("update_shard", vec![fail; failures]);
        let shard = host.start_shard("owner");
        assert_eq!(shard.engine().await.is_ok(), succeeds);
        assert_eq!(shard.is_valid(), succeeds);
        assert_eq!(
            host.store.count("update_shard"),
            failures + usize::from(succeeds)
        );
        // It loads the shard only once.
        assert_eq!(host.store.count("get_or_create_shard"), 1);
        assert!(!shard.stopped_for_ownership_lost());
        assert_eq!(host.engines.all().len(), usize::from(succeeds));
    }
}

#[tokio::test(start_paused = true)]
async fn acquisition_wakes_all_queues() {
    let host = Host::new().await;
    let shard = host.start_shard("owner");
    shard.engine().await.unwrap();
    let engine = host.engines.last();
    eventually("notification", || !lock(&engine.notified).is_empty()).await;
    let tasks = engine.take().remove(0);
    for category in CategoryRegistry::default().iter() {
        assert_eq!(tasks[&category].len(), 1, "{category}");
    }
    let info = host.store.info(SHARD);
    assert_eq!(info.owner, "owner");
    assert_eq!((info.range_id, info.stolen_since_renew), (RANGE + 1, 1));
}

// Why shards stop

#[tokio::test(start_paused = true)]
async fn assertion_finds_new_owner() {
    let host = Host::new().await;
    let shard = host.shard().await;
    shard.assert_ownership().await.unwrap();
    failing(&host, "assert_shard_ownership", ownership_lost(SHARD)).await;
    assert!(shard.assert_ownership().await.is_err());
    assert!(!shard.is_valid() && shard.stopped_for_ownership_lost());
}

#[tokio::test(start_paused = true)]
async fn read_finds_new_owner() {
    let host = Host::new().await;
    let shard = host.shard().await;
    let request = || WorkflowKeyRequest {
        shard_id: 0,
        namespace_id: LOCAL_NS.into(),
        workflow_id: "wf".into(),
        run_id: String::new(),
        archetype_id: 0,
    };
    assert!(shard.get_current_execution(request()).await.is_err());
    assert!(shard.is_valid(), "the run does not exist");
    failing(&host, "get_current", ownership_lost(SHARD)).await;
    assert!(shard.get_current_execution(request()).await.is_err());
    assert!(!shard.is_valid() && shard.stopped_for_ownership_lost());
}

#[tokio::test(start_paused = true)]
async fn unload_and_close() {
    let host = Host::new().await;
    let shard = host.shard().await;
    shard.unload_for_ownership_lost();
    assert!(!shard.is_valid() && shard.stopped_for_ownership_lost());
    stopped(&shard).await;

    let shard = host.shard().await;
    let engine = host.engines.last();
    shard.finish_stop().await;
    shard.finish_stop().await;
    assert!(!shard.is_valid() && !shard.stopped_for_ownership_lost());
    assert_eq!(engine.stops.load(Ordering::Relaxed), 1);
    assert!(shard.engine().await.is_err());
}

/// Nobody else holds a reference to a shard after it stopped.
#[tokio::test(start_paused = true)]
async fn stopped_shard_is_freed() {
    let host = Host::new().await;
    let shard = host.shard().await;
    let weak = Arc::downgrade(&shard);
    shard.unload_for_ownership_lost();
    stopped(&shard).await;
    drop(shard);
    eventually("shard freed", || weak.strong_count() == 0).await;
}

// Transaction IDs

const SMALLER: i64 = 1 << 20;
const LARGER: i64 = 2 << 20;

async fn validating_host(validate: bool) -> Host {
    Host::with(FakeStore::new(), |services| {
        services
            .config
            .enable_history_node_transaction_id_validation = Property::fixed(validate);
    })
    .await
}

fn events() -> Vec<Stored<HistoryEvent>> {
    let event = HistoryEvent {
        event_id: 5,
        version: 1,
        ..Default::default()
    };
    vec![event.into()]
}

fn append(previous: i64, transaction_id: i64) -> AppendHistoryNodesRequest {
    AppendHistoryNodesRequest {
        shard_id: 0,
        is_new_branch: false,
        info: String::new(),
        branch_token: new_history_branch(key(LOCAL_NS).run_id, None, Vec::new()),
        events: events(),
        prev_transaction_id: previous,
        transaction_id,
    }
}

fn append_raw(previous: i64, transaction_id: i64) -> AppendRawHistoryNodesRequest {
    AppendRawHistoryNodesRequest {
        shard_id: 0,
        is_new_branch: false,
        info: String::new(),
        branch_token: new_history_branch(key(LOCAL_NS).run_id, None, Vec::new()),
        history: temporal_persistence::serialization::encode(
            &temporal_proto::temporal::api::history::v1::History {
                events: events().into_iter().map(Stored::into_message).collect(),
            },
        ),
        prev_transaction_id: previous,
        transaction_id,
        node_id: 5,
    }
}

fn is_invalid(error: &Error) -> bool {
    matches!(
        error,
        Error::Persistence(PersistenceError::InvalidPersistenceRequest(_))
    )
}

#[tokio::test(start_paused = true)]
async fn append_checks_transaction_ids() {
    let host = validating_host(true).await;
    let shard = host.shard().await;
    let size = shard
        .append_history_events(LOCAL_NS, append(SMALLER, SMALLER + 1))
        .await;
    assert!(size.unwrap() > 0);
    shard
        .append_raw_history_events(append_raw(SMALLER, SMALLER + 1))
        .await
        .unwrap();
    assert_eq!(host.store.count("append"), 2);
    assert_eq!(host.store.count("assert_shard_ownership"), 0);

    // As the owner.
    let result = shard
        .append_history_events(LOCAL_NS, append(LARGER, SMALLER))
        .await;
    assert!(is_invalid(&result.unwrap_err()));
    let result = shard
        .append_raw_history_events(append_raw(LARGER, SMALLER))
        .await;
    assert!(is_invalid(&result.unwrap_err()));
    assert!(shard.is_valid());
    assert_eq!(host.store.count("assert_shard_ownership"), 2);

    // The larger ID is that of a new owner.
    failing(&host, "assert_shard_ownership", ownership_lost(SHARD)).await;
    let result = shard
        .append_history_events(LOCAL_NS, append(LARGER, SMALLER))
        .await;
    assert!(is_shard_ownership_lost(&result.unwrap_err()));
    assert!(shard.stopped_for_ownership_lost());
    assert_eq!(host.store.count("append"), 2);
}

#[tokio::test(start_paused = true)]
async fn append_without_check_of_transaction_ids() {
    let host = validating_host(false).await;
    let shard = host.shard().await;
    let request = append(LARGER, SMALLER);
    shard
        .append_history_events(LOCAL_NS, request)
        .await
        .unwrap();
    assert_eq!(host.store.count("assert_shard_ownership"), 0);
}

fn execution_info() -> Stored<pb::WorkflowExecutionInfo> {
    let info = pb::WorkflowExecutionInfo {
        namespace_id: LOCAL_NS.into(),
        workflow_id: "wf".into(),
        execution_stats: Some(pb::ExecutionStats::default()),
        ..Default::default()
    };
    info.into()
}

fn execution_state(run_id: &str) -> Stored<pb::WorkflowExecutionState> {
    let state = pb::WorkflowExecutionState {
        run_id: run_id.into(),
        create_request_id: "request".into(),
        state: 2,
        status: 1,
        ..Default::default()
    };
    state.into()
}

fn snapshot(run_id: &str, tasks: TaskMap) -> WorkflowSnapshot<Task> {
    WorkflowSnapshot {
        execution_info: execution_info(),
        execution_state: execution_state(run_id),
        next_event_id: 6,
        activity_infos: BTreeMap::new(),
        timer_infos: BTreeMap::new(),
        child_execution_infos: BTreeMap::new(),
        request_cancel_infos: BTreeMap::new(),
        signal_infos: BTreeMap::new(),
        chasm_nodes: BTreeMap::new(),
        signal_requested_ids: Default::default(),
        tasks,
        condition: 0,
        db_record_version: 1,
        checksum: None,
    }
}

fn mutation(run_id: &str, tasks: TaskMap) -> WorkflowMutation<Task> {
    WorkflowMutation {
        execution_info: execution_info(),
        execution_state: execution_state(run_id),
        next_event_id: 6,
        upsert_activity_infos: BTreeMap::new(),
        delete_activity_infos: Default::default(),
        upsert_timer_infos: BTreeMap::new(),
        delete_timer_infos: Default::default(),
        upsert_child_execution_infos: BTreeMap::new(),
        delete_child_execution_infos: Default::default(),
        upsert_request_cancel_infos: BTreeMap::new(),
        delete_request_cancel_infos: Default::default(),
        upsert_signal_infos: BTreeMap::new(),
        delete_signal_infos: Default::default(),
        upsert_chasm_nodes: BTreeMap::new(),
        delete_chasm_nodes: Default::default(),
        upsert_signal_requested_ids: Default::default(),
        delete_signal_requested_ids: Default::default(),
        new_buffered_events: Vec::new(),
        clear_buffered_events: false,
        tasks,
        best_effort_delete_tasks: BTreeMap::new(),
        condition: 0,
        db_record_version: 1,
        checksum: None,
    }
}

fn workflow_events(run_id: &str, previous: i64, transaction_id: i64) -> WorkflowEvents {
    WorkflowEvents {
        namespace_id: LOCAL_NS.into(),
        workflow_id: "wf".into(),
        run_id: run_id.into(),
        branch_token: new_history_branch(run_id, None, Vec::new()),
        prev_transaction_id: previous,
        transaction_id,
        events: events(),
    }
}

const RUN: &str = "2f0c5ab1-7a7e-4d6e-9d23-2b7c6bb6f6a1";
const NEW_RUN: &str = "9a1d3c55-11b5-4b0c-8f5e-6a3d2d1f0c42";

fn create(events: Vec<WorkflowEvents>, tasks: TaskMap) -> CreateWorkflowExecutionRequest<Task> {
    CreateWorkflowExecutionRequest {
        shard_id: 0,
        range_id: 0,
        archetype_id: 0,
        mode: CreateWorkflowMode::BrandNew,
        previous_run_id: String::new(),
        previous_last_write_version: 0,
        check_run_already_exists: false,
        new_workflow_snapshot: snapshot(RUN, tasks),
        new_workflow_events: events,
    }
}

fn update(
    events: Vec<WorkflowEvents>,
    new_events: Vec<WorkflowEvents>,
    tasks: TaskMap,
    new_tasks: TaskMap,
) -> UpdateWorkflowExecutionRequest<Task> {
    UpdateWorkflowExecutionRequest {
        shard_id: 0,
        range_id: 0,
        archetype_id: 0,
        mode: UpdateWorkflowMode::IgnoreCurrent,
        check_run_already_exists: false,
        update_workflow_mutation: mutation(RUN, tasks),
        update_workflow_events: events,
        new_workflow_snapshot: Some(snapshot(NEW_RUN, new_tasks)),
        new_workflow_events: new_events,
    }
}

#[tokio::test(start_paused = true)]
async fn writes_check_transaction_ids() {
    let host = validating_host(true).await;
    let shard = host.shard().await;
    let good = || workflow_events(RUN, SMALLER, SMALLER + 1);
    let bad = || workflow_events(RUN, LARGER, SMALLER);

    let request = create(vec![good(), bad()], TaskMap::new());
    let error = shard.create_workflow_execution(request).await.unwrap_err();
    assert!(is_invalid(&error));

    let request = || update(vec![good()], vec![bad()], TaskMap::new(), TaskMap::new());
    let error = shard
        .update_workflow_execution(request())
        .await
        .unwrap_err();
    assert!(is_invalid(&error));

    let request_conflict = ConflictResolveWorkflowExecutionRequest {
        shard_id: 0,
        range_id: 0,
        archetype_id: 0,
        mode: ConflictResolveWorkflowMode::BypassCurrent,
        reset_workflow_snapshot: snapshot(RUN, TaskMap::new()),
        reset_workflow_events: vec![good()],
        new_workflow_snapshot: None,
        new_workflow_events: vec![good()],
        current_workflow_mutation: None,
        current_workflow_events: vec![bad()],
    };
    let result = shard.conflict_resolve_workflow_execution(request_conflict);
    assert!(is_invalid(&result.await.unwrap_err()));
    assert!(shard.is_valid());
    assert_eq!(host.store.count("assert_shard_ownership"), 3);

    failing(&host, "assert_shard_ownership", ownership_lost(SHARD)).await;
    let error = shard
        .update_workflow_execution(request())
        .await
        .unwrap_err();
    assert!(is_shard_ownership_lost(&error));
    assert!(shard.stopped_for_ownership_lost());
    for call in ["create", "update", "conflict_resolve"] {
        assert_eq!(host.store.count(call), 0, "{call}");
    }
}

/// `updateCloseTaskIDs`, and that all tasks of a write get their keys.
#[tokio::test(start_paused = true)]
async fn close_task_ids() {
    let host = Host::new().await;
    let shard = host.shard().await;
    let visibility = || {
        Task::new(
            key(LOCAL_NS),
            ZERO,
            TaskKind::CloseVisibility { version: 1 },
        )
    };
    let first = (RANGE + 1) << BITS;

    let tasks = add_request([transfer_task(), visibility()]).tasks;
    let written = shard
        .create_workflow_execution(create(Vec::new(), tasks))
        .await
        .unwrap();
    assert_eq!(written.close_transfer_task_id, Some(first));
    assert_eq!(written.close_visibility_task_id, Some(first + 1));

    let tasks = add_request([transfer_task()]).tasks;
    let new_tasks = add_request([visibility()]).tasks;
    let mut request = update(Vec::new(), Vec::new(), tasks, new_tasks);
    request.mode = UpdateWorkflowMode::UpdateCurrent;
    request.update_workflow_mutation.execution_state.state = 3;
    request.update_workflow_mutation.execution_state.status = 2;
    let written = shard.update_workflow_execution(request).await.unwrap();
    assert_eq!(written.updated.close_transfer_task_id, Some(first + 2));
    assert_eq!(written.updated.close_visibility_task_id, None);
    let new = written.new.unwrap();
    assert_eq!(new.close_transfer_task_id, None);
    assert_eq!(new.close_visibility_task_id, Some(first + 3));

    let ids = |category| host.store.keys(category).into_iter().map(|key| key.task_id);
    assert_eq!(
        ids(Category::TRANSFER).collect::<Vec<_>>(),
        [first, first + 2]
    );
    assert_eq!(
        ids(Category::VISIBILITY).collect::<Vec<_>>(),
        [first + 1, first + 3]
    );
    assert_eq!(host.engines.last().take().len(), 3);
}

// Replication

#[tokio::test(start_paused = true)]
async fn handover_of_a_namespace() {
    let host = Host::new().await;
    let shard = host.shard().await;
    let engine = host.engines.last();
    engine.take();
    let handover = |version| namespace(ReplicationState::Handover, version);
    let watermark = || {
        let (_, namespaces) = shard.replication_status(&[]);
        let info = namespaces.get("ns");
        info.map(|info| info.handover_replication_task_id)
    };
    let last = || {
        let key = shard.queue_exclusive_high_read_watermark(Category::REPLICATION);
        key.task_id - 1
    };

    shard.update_handover_namespace(&handover(1), false);
    assert_eq!(watermark(), Some(last()));
    let notified = engine.take();
    assert_eq!(notified.len(), 1);
    assert_eq!(notified[0][&Category::REPLICATION][0].task_id, last());
    shard.update_handover_namespace(&handover(1), true);
    assert_eq!(watermark(), None);
    assert!(engine.take().is_empty());

    // While the shard is not acquired, the last task is not known.
    host.store.plan("add_tasks", [Plan::LoseAnswer]);
    host.store
        .plan("update_shard", [Plan::Slow(Duration::SECOND)]);
    assert!(
        shard
            .add_tasks(add_request([transfer_task()]))
            .await
            .is_err()
    );
    engine.take();
    shard.update_handover_namespace(&handover(2), false);
    assert_eq!(watermark(), Some(i64::MAX));
    assert!(engine.take().is_empty());
    acquired(&shard).await;
    eventually("watermark", || watermark() == Some(last())).await;
    assert_eq!(last() >> BITS, RANGE + 1, "just before the new range");
}

#[tokio::test(start_paused = true)]
async fn remote_acks() {
    for (current_shards, remote_shards) in [(8, 4), (4, 8)] {
        let clusters = clusters(current_shards, remote_shards).await;
        let host = Host::with(FakeStore::new(), |services| services.clusters = clusters).await;
        let shard = host.shard().await;
        let status = || {
            let (status, _) = shard.replication_status(&[STANDBY.to_owned()]);
            assert_eq!(status.len(), 1);
            let status = &status[STANDBY];
            let time = status.acked_task_visibility_time;
            (status.acked_task_id, time.unwrap())
        };
        let time = |seconds| add(start_time(), Duration::from_secs(seconds));
        let expect = |id, seconds| (id, to_proto_timestamp(time(seconds)));

        shard.update_remote_cluster_info(STANDBY, 100, time(1));
        assert_eq!(status(), expect(100, 1));
        let reader = |shard| replication_reader_id(STANDBY_ID, shard);
        shard
            .update_remote_reader_info(reader(1), 300, time(3))
            .unwrap();
        if remote_shards == 8 {
            // Shards 1 and 5 of the other cluster have the workflows of this shard.
            assert_eq!(status(), expect(100, 1));
            shard
                .update_remote_reader_info(reader(5), 200, time(2))
                .unwrap();
            assert_eq!(status(), expect(200, 2));
        } else {
            assert_eq!(status(), expect(300, 3));
        }
        assert!(
            shard
                .update_remote_reader_info(replication_reader_id(9, 1), 1, ZERO)
                .is_err()
        );
    }
}

#[tokio::test(start_paused = true)]
async fn time_of_clusters() {
    let host = Host::new().await;
    let shard = host.shard().await;
    assert_eq!(shard.current_time(ACTIVE), start_time());
    let later = add(start_time(), Duration::HOUR);
    for report in [later, start_time()] {
        shard.sync_remote_time(STANDBY, report).await.unwrap();
        assert_eq!(shard.current_time(STANDBY), later);
        let notifications = host.engines.last().take();
        assert_eq!(notifications.len(), 1);
        let wake = &notifications[0];
        assert!(!wake.is_empty());
        for category in shard.services().categories.iter() {
            assert!(wake[&category].is_empty());
        }
    }
    assert!(shard.sync_remote_time(ACTIVE, later).await.is_err());
    assert!(host.engines.last().take().is_empty());
}

// Shard info

fn ack_state(key: Key) -> pb::QueueState {
    pb::QueueState {
        exclusive_reader_high_watermark: Some(to_persistence_task_key(key)),
        ..Default::default()
    }
}

/// Sets the state of queues without writing it.
fn set_acks(shard: &ShardImpl, acks: impl IntoIterator<Item = (Category, Key)>) {
    let states = acks
        .into_iter()
        .map(|(category, key)| (category.id, ack_state(key)));
    shard.state().info.queue_states = states.collect();
}

/// A replacement host with a slower clock must not insert a timer behind the cursor
/// persisted by the previous owner.
#[tokio::test(start_paused = true)]
async fn new_owner_respects_persisted_timer_cursor() {
    let host = Host::new().await;
    let first = host.shard().await;
    host.time.advance(Duration::HOUR);
    let cursor = first.queue_exclusive_high_read_watermark(Category::TIMER);
    first
        .set_queue_state(Category::TIMER, 1, ack_state(cursor))
        .await
        .unwrap();
    let next = Host::with(host.store.clone(), |_| {}).await;
    let second = next.start_shard("replacement");
    second.engine().await.unwrap();
    assert!(second.range_id() > first.range_id());
    assert_eq!(second.queue_state(Category::TIMER), Some(ack_state(cursor)));
    second
        .add_tasks(add_request([timer_task(start_time())]))
        .await
        .unwrap();
    let timers = host.store.keys(Category::TIMER);
    assert_eq!(timers.len(), 1);
    assert!(timers[0].fire_time > cursor.fire_time);
}

struct InfoTest {
    host: Host,
    shard: Arc<ShardImpl>,
    level: i64,
    writes: usize,
}

impl InfoTest {
    async fn new(min_tasks: i64) -> Self {
        let host = Host::with(FakeStore::new(), |services| {
            services.config.shard_update_min_tasks_completed = Property::fixed(min_tasks);
        })
        .await;
        let shard = host.shard().await;
        let writes = host.store.count("update_shard");
        Self {
            host,
            shard,
            level: 0,
            writes,
        }
    }

    /// Returns whether the update was written.
    async fn update(&mut self, tasks_completed: usize) -> bool {
        self.level += 1;
        let state = ack_state(Key::immediate(self.level));
        self.shard
            .set_queue_state(Category::TRANSFER, tasks_completed, state.clone())
            .await
            .unwrap();
        // It counts at once.
        assert_eq!(
            self.shard.queue_state(Category::TRANSFER),
            Some(state.clone())
        );
        let writes = self.host.store.count("update_shard");
        let written = writes > self.writes;
        self.writes = writes;
        let stored = self.host.store.info(SHARD);
        let stored = stored.queue_states.get(&Category::TRANSFER.id);
        assert_eq!(stored == Some(&state), written);
        written
    }

    fn pass(&self, time: Duration) {
        self.host.time.advance(time);
    }
}

#[tokio::test(start_paused = true)]
async fn info_is_written_after_some_time() {
    // Zero turns off the count of tasks.
    for min_tasks in [1000, 0] {
        let mut test = InfoTest::new(min_tasks).await;
        assert!(!test.update(1).await, "too early");
        test.pass(Duration::from_secs(10));
        assert!(test.update(1).await, "the first time is soon");
        assert_eq!(test.host.store.info(SHARD).stolen_since_renew, 0);
        test.pass(Duration::from_secs(15));
        assert!(!test.update(1).await);
        assert_eq!(test.shard.state().tasks_completed, 1);
        test.pass(Duration::from_mins(5));
        assert!(test.update(0).await);
        assert_eq!(test.shard.state().tasks_completed, 0);
        assert_eq!(test.update(10_000_000).await, min_tasks > 0);
    }
}

#[tokio::test(start_paused = true)]
async fn info_is_written_after_many_tasks() {
    let mut test = InfoTest::new(1000).await;
    assert!(test.update(1000).await);
    assert!(!test.update(999).await);
    assert!(test.update(1).await);
}

#[tokio::test(start_paused = true)]
async fn info_is_written_again_after_an_error() {
    let mut test = InfoTest::new(1000).await;
    failing(&test.host, "update_shard", resource_exhausted()).await;
    let state = ack_state(Key::immediate(77));
    let result = test
        .shard
        .set_queue_state(Category::TIMER, 1000, state.clone())
        .await;
    assert!(result.is_err());
    test.writes += 1;
    assert!(test.shard.is_valid());
    assert!(test.update(0).await);
    let info = test.host.store.info(SHARD);
    assert_eq!(info.queue_states[&Category::TIMER.id], state);
}

#[tokio::test(start_paused = true)]
async fn info_needs_an_acquired_shard() {
    let host = Host::new().await;
    host.store.plan("get_or_create_shard", [Plan::Hang]);
    let shard = host.start_shard("owner");
    let update = || shard.set_queue_state(Category::TRANSFER, 1, ack_state(Key::MIN));
    assert!(is_status_unknown(&update().await.unwrap_err()));
    shard.finish_stop().await;
    assert!(is_shard_ownership_lost(&update().await.unwrap_err()));
    assert!(shard.queue_state(Category::TRANSFER).is_none());
}

#[tokio::test(start_paused = true)]
async fn dlq_ack_level() {
    let host = Host::new().await;
    let shard = host.shard().await;
    assert_eq!(shard.replicator_dlq_ack_level(STANDBY), -1);
    shard
        .update_replicator_dlq_ack_level(STANDBY, 42)
        .await
        .unwrap();
    assert_eq!(shard.replicator_dlq_ack_level(STANDBY), 42);
}

/// Go keeps fields that it does not know, and so must this server.
#[tokio::test(start_paused = true)]
async fn fields_of_newer_servers_survive() {
    use prost::Message;
    let host = Host::new().await;
    let info = pb::ShardInfo {
        shard_id: SHARD,
        range_id: RANGE,
        ..Default::default()
    };
    let mut data = info.encode_to_vec();
    // Field 1000 with the value 7.
    let unknown = [0xc0, 0x3e, 0x07];
    data.extend(unknown);
    let blob = DataBlob {
        data,
        encoding_type: temporal_persistence::EncodingType::Proto3,
    };
    host.store.rows().shards.insert(SHARD, (RANGE, blob));
    let shard = host.shard().await;
    host.time.advance(Duration::HOUR);
    let state = ack_state(Key::immediate(1));
    shard
        .set_queue_state(Category::TRANSFER, 1, state)
        .await
        .unwrap();
    let stored = host.store.rows().shards[&SHARD].1.data.to_vec();
    assert!(stored.windows(unknown.len()).any(|bytes| bytes == unknown));
}

// Metrics

#[tokio::test(start_paused = true)]
async fn sizes_of_the_info() {
    let mut test = InfoTest::new(1000).await;
    let named = |test: &InfoTest, name| test.host.metrics.named(name);
    assert!(!test.update(1).await);
    assert!(named(&test, "shard_info_size").is_empty(), "not written");

    set_acks(
        &test.shard,
        [
            (Category::TRANSFER, Key::immediate(100)),
            (Category::TIMER, Key::immediate(200)),
        ],
    );
    assert!(test.update(1000).await);
    assert_eq!(named(&test, "shard_info_size").len(), 1);
    for name in ["queue_state_size", "queue_state_size_total"] {
        let recordings = named(&test, name);
        let categories: Vec<_> = recordings
            .iter()
            .map(|r| &r.tags["task_category"])
            .collect();
        assert_eq!(categories, ["transfer", "timer"], "{name}");
    }
}

async fn queue_metrics(host: &Host, shard: &ShardImpl) -> (Vec<(String, Duration)>, usize, usize) {
    let count = |name: &str| host.metrics.named(name).len();
    let names = [
        "shardinfo_immediate_queue_lag",
        "shardinfo_scheduled_queue_lag",
        "shardinfo_immediate_queue_backlog_age",
    ];
    let before = names.map(count);
    shard.emit_queue_metrics().await;
    let ages = host.metrics.named(names[2]).split_off(before[2]);
    let ages = ages.into_iter().map(|recording| {
        assert_eq!(recording.tags["operation"], "ShardInfo");
        let RecordedValue::Timer(age) = recording.value else {
            panic!("not a timer")
        };
        (recording.tags["task_category"].clone(), age)
    });
    let ages = ages.collect();
    (
        ages,
        count(names[0]) - before[0],
        count(names[1]) - before[1],
    )
}

#[tokio::test(start_paused = true)]
async fn age_of_the_backlog() {
    let host = Host::new().await;
    let shard = host.shard().await;
    let visibility = Task::new(key(LOCAL_NS), ZERO, TaskKind::UpsertVisibility);
    shard
        .add_tasks(add_request([transfer_task()]))
        .await
        .unwrap();
    host.time.advance(Duration::from_mins(59));
    shard.add_tasks(add_request([visibility])).await.unwrap();
    host.time.advance(Duration::MINUTE);

    let old = Key::immediate(100);
    let hour_ago = Key::new(start_time(), 0);
    let acks = [
        (Category::TRANSFER, old),
        (Category::VISIBILITY, old),
        (Category::TIMER, hour_ago),
    ];
    set_acks(&shard, acks);
    let transfer = ("transfer".to_owned(), Duration::HOUR);
    let visibility = ("visibility".to_owned(), Duration::MINUTE);
    let (mut ages, immediate, scheduled) = queue_metrics(&host, &shard).await;
    ages.sort_by(|a, b| a.0.cmp(&b.0));
    assert_eq!(ages, [transfer, visibility]);
    assert_eq!(
        (immediate, scheduled),
        (2, 1),
        "scheduled queues are not read"
    );
    for (caller, request) in &host.store.rows().reads {
        assert_eq!(caller, caller_type::PREEMPTABLE);
        assert_eq!(request.shard_id, SHARD);
        assert_eq!(request.inclusive_min_task_key, old);
        assert_eq!(request.batch_size, 1);
    }
    let watermark = shard.queue_exclusive_high_read_watermark(Category::TRANSFER);
    assert_eq!(
        host.store.rows().reads[0].1.exclusive_max_task_key,
        watermark
    );

    // One of the reads fails.
    failing(&host, "get_tasks", unavailable()).await;
    assert_eq!(queue_metrics(&host, &shard).await.0.len(), 1);

    // The clock of the host that wrote the task was ahead.
    host.time.update(add(start_time(), -Duration::MINUTE));
    set_acks(&shard, [(Category::TRANSFER, old)]);
    let (ages, ..) = queue_metrics(&host, &shard).await;
    assert_eq!(ages, [("transfer".to_owned(), Duration::ZERO)]);
}

#[tokio::test(start_paused = true)]
async fn no_age_without_a_backlog() {
    let host = Host::new().await;
    let shard = host.shard().await;
    set_acks(&shard, [(Category::TRANSFER, Key::immediate(100))]);
    assert_eq!(queue_metrics(&host, &shard).await, (vec![], 1, 0));
    assert_eq!(host.store.count("get_tasks"), 1, "nothing found");

    let watermark = shard.queue_exclusive_high_read_watermark(Category::TRANSFER);
    set_acks(&shard, [(Category::TRANSFER, watermark)]);
    assert_eq!(queue_metrics(&host, &shard).await, (vec![], 1, 0));

    set_acks(&shard, [(Category::TRANSFER, Key::immediate(100))]);
    shard.lifecycle.cancel();
    assert_eq!(queue_metrics(&host, &shard).await, (vec![], 1, 0));
    assert_eq!(host.store.count("get_tasks"), 1);

    let host = Host::with(FakeStore::new(), |services| {
        services.config.emit_immediate_queue_backlog_age = Property::fixed(false);
    })
    .await;
    let shard = host.shard().await;
    set_acks(&shard, [(Category::TRANSFER, Key::immediate(100))]);
    assert_eq!(queue_metrics(&host, &shard).await, (vec![], 1, 0));
    assert_eq!(host.store.count("get_tasks"), 0);
}

async fn create_cached_run(
    host: &Host,
    shard: &Arc<ShardImpl>,
    cache: &crate::workflow::cache::Cache,
) -> crate::workflow::cache::Lease {
    use crate::workflow::cache::{Write, WriteEffects};
    use crate::workflow::mutable_state::{MutableState, Settings, TransactionPolicy};
    use temporal_common::locks::Priority;
    use temporal_proto::temporal::api::common::v1::{WorkflowExecution, WorkflowType};
    use temporal_proto::temporal::api::taskqueue::v1::TaskQueue;
    use temporal_proto::temporal::api::workflowservice::v1::StartWorkflowExecutionRequest as Start;
    use temporal_proto::temporal::server::api::historyservice::v1::StartWorkflowExecutionRequest;

    let namespace = host.services.namespaces.by_id(LOCAL_NS).await.unwrap();
    let key = key(LOCAL_NS);
    let mut lease = cache.acquire(key.clone(), 0, Priority::High).await.unwrap();
    let mut state = MutableState::new(
        shard.clone(),
        Settings::default(),
        namespace,
        &key.workflow_id,
        &key.run_id,
        shard.now(),
    );
    let execution = WorkflowExecution {
        workflow_id: key.workflow_id.clone(),
        run_id: key.run_id.clone(),
    };
    let request = StartWorkflowExecutionRequest {
        attempt: 1,
        start_request: Some(Start {
            request_id: "request".into(),
            workflow_type: Some(WorkflowType {
                name: "type".into(),
            }),
            task_queue: Some(TaskQueue {
                name: "queue".into(),
                kind: 1,
                ..Default::default()
            }),
            workflow_task_timeout: Some(crate::time::to_proto_duration(Duration::from_secs(10))),
            workflow_run_timeout: Some(crate::time::to_proto_duration(Duration::HOUR)),
            ..Default::default()
        }),
        ..Default::default()
    };
    let started = state
        .add_workflow_execution_started(&execution, &request)
        .unwrap();
    state
        .add_first_workflow_task_scheduled(None, &started, false)
        .unwrap();
    state.create_history_branch().unwrap();
    lease.install(state).unwrap();
    let create = Write::Create {
        mode: CreateWorkflowMode::BrandNew,
        previous_run_id: String::new(),
        previous_last_write_version: 0,
        check_run_already_exists: false,
    };
    lease
        .persist(
            shard.as_ref(),
            create,
            TransactionPolicy::Active,
            None,
            WriteEffects::default(),
        )
        .await
        .unwrap()
}

#[tokio::test(start_paused = true)]
async fn heartbeat_failed_write_rolls_back_before_retry() {
    use crate::effect::Controller as _;
    use crate::workflow::cache::{Cache, Write, WriteEffects};
    use crate::workflow::mutable_state::{Settings, TransactionPolicy, WorkflowTaskStart};
    use temporal_common::locks::Priority;
    use temporal_proto::temporal::api::history::v1::WorkflowExecutionSignaledEventAttributes;

    let host = Host::new().await;
    let shard = host.shard().await;
    let notices = Arc::new(AtomicUsize::new(0));
    let observed = notices.clone();
    let cache =
        Cache::new(SHARD, 1, Duration::HOUR).with_heartbeat_notifier(move |state, event| {
            assert_eq!(event, "WorkflowExecutionSignaled");
            assert!(state.has_started_workflow_task());
            observed.fetch_add(1, Ordering::SeqCst);
        });
    let mut lease = create_cached_run(&host, &shard, &cache)
        .await
        .load_ready(shard.clone(), Settings::default())
        .await
        .unwrap();
    let state = lease.state().unwrap();
    state
        .add_workflow_task_started(WorkflowTaskStart {
            scheduled_event_id: state.execution_info().workflow_task_scheduled_event_id,
            request_id: "start-request".into(),
            task_queue: Some(state.current_task_queue()),
            identity: "worker".into(),
            ..Default::default()
        })
        .unwrap();
    let update = || Write::Update(UpdateWorkflowMode::UpdateCurrent);
    let mut lease = lease
        .persist(
            shard.as_ref(),
            update(),
            TransactionPolicy::Active,
            None,
            WriteEffects::default(),
        )
        .await
        .unwrap();
    let original = lease.state().unwrap().update_condition();
    lease.release().unwrap();
    let rollbacks = Arc::new(AtomicUsize::new(0));
    for conflict in [true, false] {
        let mut lease = cache
            .acquire(key(LOCAL_NS), 0, Priority::High)
            .await
            .unwrap();
        if !conflict {
            assert!(lease.state().is_none());
        }
        let mut lease = lease
            .load_ready(shard.clone(), Settings::default())
            .await
            .unwrap();
        let state = lease.state().unwrap();
        assert_eq!(state.update_condition(), original);
        assert!(state.first_heartbeat_input().is_none());
        state.add_signal_requested("retry");
        state
            .add_workflow_execution_signaled(
                WorkflowExecutionSignaledEventAttributes {
                    signal_name: "wake".into(),
                    ..Default::default()
                },
                Vec::new(),
            )
            .unwrap();
        let mut effects = WriteEffects::default();
        let observed = rollbacks.clone();
        effects.0.on_after_rollback(Box::new(move || {
            observed.fetch_add(1, Ordering::SeqCst);
        }));
        if conflict {
            failing(
                &host,
                "update",
                PersistenceError::ConditionFailed("conflict".into()),
            )
            .await;
        }
        let result = lease
            .persist(
                shard.as_ref(),
                update(),
                TransactionPolicy::Active,
                None,
                effects,
            )
            .await;
        if conflict {
            assert!(matches!(
                result,
                Err(Error::Persistence(PersistenceError::ConditionFailed(_)))
            ));
            assert!(host.store.rows().buffered_events.is_empty());
            assert_eq!(notices.load(Ordering::SeqCst), 0);
        } else {
            let mut lease = result.unwrap();
            assert_eq!(lease.state().unwrap().update_condition().1, original.1 + 1);
            assert_eq!(notices.load(Ordering::SeqCst), 1);
            lease.release().unwrap();
            assert_eq!(notices.load(Ordering::SeqCst), 1);
            assert_eq!(host.store.rows().buffered_events.len(), 1);
        }
        assert_eq!(rollbacks.load(Ordering::SeqCst), 1);
        for suffix in ["buffered_input", "estimated_first_buffered_input"] {
            let samples = host
                .metrics
                .named(&format!("workflow_heartbeat_notification_{suffix}"));
            assert_eq!(samples.len(), if conflict { 0 } else { 1 });
            for sample in samples {
                assert_eq!(sample.value, RecordedValue::Counter(1));
                assert_eq!(sample.tags["operation"], "WorkflowContext");
                assert_eq!(sample.tags["event_type"], "WorkflowExecutionSignaled");
            }
        }
    }
    let mut lease = cache
        .acquire(key(LOCAL_NS), 0, Priority::High)
        .await
        .unwrap()
        .load_ready(shard.clone(), Settings::default())
        .await
        .unwrap();
    for signal in ["later", "last"] {
        lease
            .state()
            .unwrap()
            .add_workflow_execution_signaled(
                WorkflowExecutionSignaledEventAttributes {
                    signal_name: signal.into(),
                    ..Default::default()
                },
                Vec::new(),
            )
            .unwrap();
    }
    lease
        .persist(
            shard.as_ref(),
            update(),
            TransactionPolicy::Active,
            None,
            WriteEffects::default(),
        )
        .await
        .unwrap()
        .release()
        .unwrap();
    assert_eq!(notices.load(Ordering::SeqCst), 1);
    assert_eq!(
        host.metrics
            .named("workflow_heartbeat_notification_buffered_input")
            .len(),
        3
    );
    assert_eq!(
        host.metrics
            .named("workflow_heartbeat_notification_estimated_first_buffered_input")
            .len(),
        1
    );
}

/// Exercise the shard, execution manager and cache with real encoded columns.
/// Simulate a newer server writing a field unknown to this reader.
#[tokio::test(start_paused = true)]
async fn cache_round_trip_preserves_future_fields() {
    use crate::workflow::cache::{Cache, Write, WriteEffects};
    use crate::workflow::mutable_state::{Settings, TransactionPolicy};
    use temporal_common::locks::Priority;

    let host = Host::new().await;
    let shard = host.shard().await;
    let key = key(LOCAL_NS);
    let cache = Cache::new(SHARD, 1, Duration::HOUR);
    let mut lease = create_cached_run(&host, &shard, &cache).await;
    let expected = lease.state().unwrap().update_condition();
    let stats = lease.state().unwrap().execution_info().execution_stats;
    lease.clear();
    lease.release().unwrap();

    // Varint field 50000, value 42.
    let unknown = [0x80, 0xb5, 0x18, 42];
    host.store
        .rows()
        .snapshot
        .as_mut()
        .unwrap()
        .execution_info
        .data
        .extend(unknown);
    let lease = cache
        .acquire_run(shard.as_ref(), key.clone(), 0, Priority::High)
        .await
        .unwrap();
    let mut lease = lease
        .load_ready(shard.clone(), Settings::default())
        .await
        .unwrap();
    let state = lease.state().unwrap();
    assert_eq!(state.update_condition(), expected);
    assert_eq!(state.execution_info().execution_stats, stats);
    state.add_signal_requested("after-reload");
    let lease = lease
        .persist(
            shard.as_ref(),
            Write::Update(UpdateWorkflowMode::UpdateCurrent),
            TransactionPolicy::Active,
            None,
            WriteEffects::default(),
        )
        .await
        .unwrap();
    lease.release().unwrap();
    {
        let rows = host.store.rows();
        let mutation = rows.mutation.as_ref().unwrap();
        assert!(
            mutation
                .upsert_signal_requested_ids
                .contains("after-reload")
        );
        assert!(
            mutation
                .execution_info
                .data
                .windows(unknown.len())
                .any(|field| field == unknown)
        );
        assert_eq!(mutation.db_record_version, expected.1 + 1);
    }

    // A write conflict after close must not cache the advanced record version.
    use crate::effect::Controller as _;
    let lease = cache.acquire(key.clone(), 0, Priority::High).await.unwrap();
    let mut lease = lease
        .load_ready(shard.clone(), Settings::default())
        .await
        .unwrap();
    let state = lease.state().unwrap();
    assert_eq!(state.update_condition().1, expected.1 + 1);
    state.add_signal_requested("conflict");
    let mut effects = WriteEffects::default();
    let cancelled = Arc::new(AtomicUsize::new(0));
    let observed = cancelled.clone();
    effects.0.on_after_rollback(Box::new(move || {
        observed.fetch_add(1, Ordering::SeqCst);
    }));
    effects
        .0
        .on_after_commit(Box::new(|| panic!("committed a failed write")));
    failing(
        &host,
        "update",
        PersistenceError::ConditionFailed("conflict".into()),
    )
    .await;
    let result = lease
        .persist(
            shard.as_ref(),
            Write::Update(UpdateWorkflowMode::UpdateCurrent),
            TransactionPolicy::Active,
            None,
            effects,
        )
        .await;
    assert!(matches!(
        result,
        Err(Error::Persistence(PersistenceError::ConditionFailed(_)))
    ));
    assert_eq!(cancelled.load(Ordering::SeqCst), 1);
    let mut fresh = cache.acquire(key, 0, Priority::High).await.unwrap();
    assert!(fresh.state().is_none());
    fresh.release().unwrap();
}

#[tokio::test(start_paused = true)]
async fn workflow_engine_checks_future_tokens_before_loading_a_run() {
    use crate::engine::WorkflowApi;
    use crate::handler::WorkflowEngineFactory;
    use crate::workflow::cache::Cache;
    use temporal_proto::temporal::api::common::v1::WorkflowExecution;
    use temporal_proto::temporal::server::api::historyservice::v1::IsWorkflowTaskValidRequest;

    let host = Host::with(FakeStore::new(), |services| {
        services.engine_factory = Arc::new(WorkflowEngineFactory {
            queues: services.engine_factory.clone(),
            workflows: |shard: &Arc<dyn ShardContext>| {
                WorkflowApi::new(
                    shard,
                    Cache::new(shard.shard_id(), 8, Duration::HOUR),
                    temporal_dynamicconfig::Collection::new(Arc::new(
                        temporal_dynamicconfig::StaticClient::default(),
                    )),
                    |_| Default::default(),
                )
            },
        });
    })
    .await;
    let shard = host.shard().await;
    let engine = shard.engine().await.unwrap();
    let api = engine.workflows().unwrap();
    let run = key(LOCAL_NS);
    let mut clock = shard.current_vector_clock();
    clock.clock += 1;
    let mut request = IsWorkflowTaskValidRequest {
        namespace_id: run.namespace_id,
        execution: Some(WorkflowExecution {
            workflow_id: run.workflow_id,
            run_id: run.run_id,
        }),
        clock: Some(clock),
        scheduled_event_id: 5,
        stamp: 0,
    };
    let result = api.is_workflow_task_valid(request.clone()).await;
    assert_eq!(result, Err(Error::invalid_argument("invalid task token")));
    assert_eq!(host.store.count("assert_shard_ownership"), 1);

    clock.cluster_id += 1;
    request.clock = Some(clock);
    let result = api.is_workflow_task_valid(request).await;
    assert!(matches!(
        result,
        Err(Error::Persistence(PersistenceError::NotFound(_)))
    ));
    assert_eq!(host.store.count("assert_shard_ownership"), 1);
    shard
        .add_tasks(add_request([transfer_task()]))
        .await
        .unwrap();
    assert_eq!(host.engines.last().take().len(), 1);
}

#[tokio::test(start_paused = true)]
async fn start_poll_complete_with_a_real_shard() {
    Box::pin(run_workflow(false)).await;
}

#[tokio::test(start_paused = true)]
async fn activity_round_trip_with_a_real_shard() {
    Box::pin(run_workflow(true)).await;
}

async fn run_workflow(with_activity: bool) {
    use crate::engine::WorkflowApi;
    use crate::workflow::cache::Cache;
    use temporal_proto::temporal::api::command::v1::{
        Command, CompleteWorkflowExecutionCommandAttributes, command::Attributes,
    };
    use temporal_proto::temporal::api::common::v1::{WorkflowExecution, WorkflowType};
    use temporal_proto::temporal::api::enums::v1::{CommandType, WorkflowExecutionStatus};
    use temporal_proto::temporal::api::taskqueue::v1::TaskQueue;
    use temporal_proto::temporal::api::workflowservice::v1 as frontend;
    use temporal_proto::temporal::server::api::historyservice::v1 as api;
    use temporal_proto::temporal::server::api::token::v1::Task as Token;

    let host = Host::new().await;
    let shard: Arc<dyn ShardContext> = host.shard().await;
    let api = WorkflowApi::new(
        &shard,
        Cache::new(SHARD, 8, Duration::HOUR),
        temporal_dynamicconfig::Collection::new(Arc::new(
            temporal_dynamicconfig::StaticClient::default(),
        )),
        |_| Default::default(),
    );
    let queue = TaskQueue {
        name: "task-queue".into(),
        kind: 1,
        ..Default::default()
    };
    let start = api
        .start_workflow_execution(api::StartWorkflowExecutionRequest {
            namespace_id: LOCAL_NS.into(),
            attempt: 1,
            start_request: Some(frontend::StartWorkflowExecutionRequest {
                workflow_id: "wf".into(),
                request_id: "start".into(),
                task_queue: Some(queue.clone()),
                workflow_type: Some(WorkflowType {
                    name: "type".into(),
                }),
                ..Default::default()
            }),
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(start.started);
    assert_eq!(host.store.keys(Category::TRANSFER).len(), 1);
    let execution = WorkflowExecution {
        workflow_id: "wf".into(),
        run_id: start.run_id.clone(),
    };
    let transfer = host.store.tasks(Category::TRANSFER).pop().unwrap();
    let dispatch = api
        .prepare_workflow_transfer(&transfer)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(dispatch.execution.as_ref(), Some(&execution));
    assert_eq!(dispatch.task_queue.as_ref(), Some(&queue));
    assert_eq!(dispatch.clock.unwrap().clock, transfer.task_id);
    let request = api::RecordWorkflowTaskStartedRequest {
        namespace_id: LOCAL_NS.into(),
        workflow_execution: Some(execution.clone()),
        scheduled_event_id: dispatch.scheduled_event_id,
        stamp: dispatch.stamp,
        request_id: "poll".into(),
        clock: start.clock,
        poll_request: Some(frontend::PollWorkflowTaskQueueRequest {
            identity: "test-worker".into(),
            task_queue: Some(queue.clone()),
            ..Default::default()
        }),
        ..Default::default()
    };
    let task = api
        .record_workflow_task_started(request.clone())
        .await
        .unwrap();
    assert_eq!(task.started_event_id, 3);
    assert!(
        api.prepare_workflow_transfer(&transfer)
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(task.history.as_ref().unwrap().events.len(), 3);
    assert_eq!(
        api.record_workflow_task_started(request.clone())
            .await
            .unwrap(),
        task
    );
    assert_eq!(host.store.count("update"), 1);
    let mut token = Token {
        namespace_id: LOCAL_NS.into(),
        workflow_id: "wf".into(),
        run_id: start.run_id,
        scheduled_event_id: task.scheduled_event_id,
        started_event_id: task.started_event_id,
        attempt: task.attempt,
        version: task.version,
        clock: task.clock,
        ..Default::default()
    };
    if with_activity {
        use temporal_proto::temporal::api::command::v1::ScheduleActivityTaskCommandAttributes;
        use temporal_proto::temporal::api::common::v1::ActivityType;
        let schedule = ScheduleActivityTaskCommandAttributes {
            use_workflow_build_id: true,
            activity_id: "echo-1".into(),
            task_queue: Some(queue),
            activity_type: Some(ActivityType {
                name: "echo".into(),
            }),
            start_to_close_timeout: Some(crate::time::to_proto_duration(Duration::from_secs(10))),
            ..Default::default()
        };
        let command = Command {
            command_type: CommandType::ScheduleActivityTask as i32,
            attributes: Some(Attributes::ScheduleActivityTaskCommandAttributes(schedule)),
            ..Default::default()
        };
        api.respond_workflow_task_completed(
            token.clone(),
            api::RespondWorkflowTaskCompletedRequest {
                namespace_id: LOCAL_NS.into(),
                complete_request: Some(frontend::RespondWorkflowTaskCompletedRequest {
                    commands: vec![command],
                    ..Default::default()
                }),
            },
        )
        .await
        .unwrap();
        let activity = host.store.tasks(Category::TRANSFER).pop().unwrap();
        let dispatch = api
            .prepare_activity_transfer(&activity)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(dispatch.scheduled_event_id, 5);
        assert_eq!(dispatch.clock.unwrap().clock, activity.task_id);
        let poll = api::RecordActivityTaskStartedRequest {
            namespace_id: LOCAL_NS.into(),
            workflow_execution: Some(execution.clone()),
            scheduled_event_id: dispatch.scheduled_event_id,
            request_id: "activity-poll".into(),
            stamp: dispatch.stamp,
            clock: dispatch.clock,
            poll_request: Some(frontend::PollActivityTaskQueueRequest {
                task_queue: dispatch.task_queue,
                identity: "echo-worker".into(),
                ..Default::default()
            }),
            ..Default::default()
        };
        let started = Box::pin(api.record_activity_task_started(poll.clone()))
            .await
            .unwrap();
        assert_eq!(started.scheduled_event.as_ref().unwrap().event_id, 5);
        assert_eq!(
            Box::pin(api.record_activity_task_started(poll))
                .await
                .unwrap(),
            api::RecordActivityTaskStartedResponse {
                scheduled_event: started.scheduled_event.clone(),
                current_attempt_scheduled_time: started.current_attempt_scheduled_time,
                started_time: started.started_time,
                attempt: started.attempt,
                clock: started.clock,
                priority: started.priority.clone(),
                ..Default::default()
            }
        );
        assert!(
            api.prepare_activity_transfer(&activity)
                .await
                .unwrap()
                .is_none()
        );
        let complete = api::RespondActivityTaskCompletedRequest {
            namespace_id: LOCAL_NS.into(),
            complete_request: Some(frontend::RespondActivityTaskCompletedRequest {
                identity: "echo-worker".into(),
                ..Default::default()
            }),
        };
        let activity_token = Token {
            namespace_id: LOCAL_NS.into(),
            workflow_id: execution.workflow_id.clone(),
            run_id: execution.run_id.clone(),
            scheduled_event_id: 5,
            activity_id: "echo-1".into(),
            attempt: started.attempt,
            clock: started.clock,
            version: started.version,
            start_version: started.start_version,
            ..Default::default()
        };
        Box::pin(api.respond_activity_task_completed(activity_token.clone(), complete.clone()))
            .await
            .unwrap();
        assert!(
            Box::pin(api.respond_activity_task_completed(activity_token, complete))
                .await
                .is_err()
        );
        let next = host.store.tasks(Category::TRANSFER).pop().unwrap();
        let dispatch = api.prepare_workflow_transfer(&next).await.unwrap().unwrap();
        assert_eq!(dispatch.scheduled_event_id, 8);
        let next = api
            .record_workflow_task_started(api::RecordWorkflowTaskStartedRequest {
                scheduled_event_id: dispatch.scheduled_event_id,
                stamp: dispatch.stamp,
                clock: dispatch.clock,
                request_id: "poll-2".into(),
                ..request
            })
            .await
            .unwrap();
        assert_eq!(next.previous_started_event_id, 3);
        assert_eq!(next.started_event_id, 9);
        token.scheduled_event_id = next.scheduled_event_id;
        token.started_event_id = next.started_event_id;
        token.attempt = next.attempt;
        token.clock = next.clock;
        token.version = next.version;
    }
    let command = Command {
        command_type: CommandType::CompleteWorkflowExecution as i32,
        attributes: Some(Attributes::CompleteWorkflowExecutionCommandAttributes(
            CompleteWorkflowExecutionCommandAttributes::default(),
        )),
        ..Default::default()
    };
    let wait = Box::pin(api.get_mutable_state(
        api::GetMutableStateRequest {
            namespace_id: LOCAL_NS.into(),
            execution: Some(execution.clone()),
            expected_next_event_id: token.started_event_id + 1,
            ..Default::default()
        },
        None,
    ));
    let finish = Box::pin(api.respond_workflow_task_completed(
        token,
        api::RespondWorkflowTaskCompletedRequest {
            namespace_id: LOCAL_NS.into(),
            complete_request: Some(frontend::RespondWorkflowTaskCompletedRequest {
                commands: vec![command],
                identity: "test-worker".into(),
                ..Default::default()
            }),
        },
    ));
    let (snapshot, _) = tokio::time::timeout(std::time::Duration::from_secs(1), async {
        tokio::try_join!(biased; wait, finish)
    })
    .await
    .unwrap()
    .unwrap();
    assert_eq!(
        snapshot.workflow_status,
        WorkflowExecutionStatus::Completed as i32
    );
    let response = api
        .get_workflow_execution_history(api::GetWorkflowExecutionHistoryRequest {
            namespace_id: LOCAL_NS.into(),
            request: Some(frontend::GetWorkflowExecutionHistoryRequest {
                execution: Some(execution),
                maximum_page_size: 100,
                ..Default::default()
            }),
        })
        .await
        .unwrap();
    let count = if with_activity { 11 } else { 5 };
    assert_eq!(response.history.unwrap().events.len(), count);
    let rows = host.store.rows();
    let mutation = rows.mutation.as_ref().unwrap();
    let state = Stored::<pb::WorkflowExecutionState>::from_blob(&mutation.execution_state).unwrap();
    assert_eq!(state.status(), WorkflowExecutionStatus::Completed);
    assert_eq!(mutation.next_event_id, count as i64 + 1);
}
