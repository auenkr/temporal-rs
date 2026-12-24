use std::collections::HashSet;

use temporal_common::tqid::Partition;
use temporal_proto::temporal::{
    api::{
        enums::v1::TaskQueueType,
        session::v1::{
            MultiSessionOptions, WorkerSessionOptions, worker_session_options::Admission,
        },
        worker::v1::{WorkerHeartbeat, WorkerHostInfo},
    },
    server::api::taskqueue::v1::{TaskQueuePartition, task_queue_partition::PartitionId},
};
use tonic::Code;

use super::*;

const NAMESPACE_ID: &str = "test-namespace-id";

fn shutdown() -> ShutdownWorkerRequest {
    ShutdownWorkerRequest {
        namespace: NAMESPACE.into(),
        sticky_task_queue: "sticky-task-queue".into(),
        identity: "worker".into(),
        reason: "graceful shutdown".into(),
        worker_instance_key: "worker-instance-123".into(),
        task_queue: "my-task-queue".into(),
        ..Default::default()
    }
}

fn partitions(count: i64) -> (&'static str, Value) {
    let key = keys::MATCHING_NUM_TASKQUEUE_READ_PARTITIONS.key();
    (key, Value::from(count))
}

fn matching_fan_out(enabled: bool) -> (&'static str, Value) {
    let key = keys::ENABLE_MATCHING_FAN_OUT_FOR_POLL_CANCELLATION.key();
    (key, Value::from(enabled))
}

/// The names and types of the partitions whose polls were ended.
fn cancelled(matching: &Matching) -> Vec<(String, TaskQueueType)> {
    let requests = lock(&matching.requests);
    let mut cancelled: Vec<_> = requests
        .cancel_worker
        .iter()
        .map(|request| {
            assert_eq!(request.namespace_id, NAMESPACE_ID);
            assert_eq!(request.worker_instance_key, "worker-instance-123");
            assert_eq!(request.worker_identity, "worker");
            let name = request.task_queue.as_ref().unwrap().name.clone();
            (name, request.task_queue_type())
        })
        .collect();
    cancelled.sort();
    cancelled
}

#[track_caller]
fn assert_unloaded(matching: &Matching) {
    let expected = matching::ForceUnloadTaskQueuePartitionRequest {
        namespace_id: NAMESPACE_ID.into(),
        task_queue_partition: Some(TaskQueuePartition {
            task_queue: "sticky-task-queue".into(),
            task_queue_type: TaskQueueType::Workflow.into(),
            partition_id: None,
        }),
    };
    assert_eq!(lock(&matching.requests).unload, [expected]);
}

#[tokio::test]
async fn unloads_the_sticky_queue() {
    let (handler, matching) = handler_and_matching(&[]);
    // There is nothing to cancel without a key or a queue.
    for request in [
        ShutdownWorkerRequest {
            worker_instance_key: String::new(),
            ..shutdown()
        },
        ShutdownWorkerRequest {
            task_queue: String::new(),
            ..shutdown()
        },
    ] {
        handler
            .shutdown_worker(Request::new(request))
            .await
            .unwrap();
        assert_unloaded(&matching);
        assert!(cancelled(&matching).is_empty());
        lock(&matching.requests).unload.clear();
    }
    let error = Status::unavailable("unload");
    lock(&matching.errors).push(("force_unload_task_queue_partition", error));
    let result = handler.shutdown_worker(Request::new(shutdown())).await;
    assert_error(result, &ErrorKind::Unavailable, "unload");
    let disabled = (
        keys::ENABLE_CANCEL_WORKER_POLLS_ON_SHUTDOWN.key(),
        Value::from(false),
    );
    let (handler, matching) = handler_and_matching(&[disabled]);
    handler
        .shutdown_worker(Request::new(shutdown()))
        .await
        .unwrap();
    assert!(cancelled(&matching).is_empty());
}

#[tokio::test]
async fn cancels_polls_at_the_root() {
    let settings = [matching_fan_out(true), partitions(2)];
    let (handler, matching) = handler_and_matching(&settings);
    handler
        .shutdown_worker(Request::new(shutdown()))
        .await
        .unwrap();
    assert_unloaded(&matching);
    let queue = "my-task-queue".to_owned();
    let expected = [
        (queue.clone(), TaskQueueType::Workflow),
        (queue.clone(), TaskQueueType::Activity),
    ];
    assert_eq!(cancelled(&matching), expected);

    lock(&matching.requests).cancel_worker.clear();
    let request = ShutdownWorkerRequest {
        task_queue_types: vec![TaskQueueType::Nexus.into()],
        ..shutdown()
    };
    handler
        .shutdown_worker(Request::new(request))
        .await
        .unwrap();
    assert_eq!(cancelled(&matching), [(queue, TaskQueueType::Nexus)]);
}

#[tokio::test]
async fn cancels_polls_at_all_partitions() {
    let settings = [matching_fan_out(false), partitions(2)];
    let (handler, matching) = handler_and_matching(&settings);
    handler
        .shutdown_worker(Request::new(shutdown()))
        .await
        .unwrap();
    assert_unloaded(&matching);
    let cancelled = cancelled(&matching);
    assert_eq!(cancelled.len(), 4);
    assert_eq!(cancelled.iter().collect::<HashSet<_>>().len(), 4);
}

/// The first two partitions are at one host, and the others at another one.
struct TwoHosts;

impl MatchingRoutes for TwoHosts {
    fn host(&self, partition: &Partition) -> Result<String, ServiceError> {
        Ok(if partition.partition_id() < 2 {
            "a"
        } else {
            "b"
        }
        .into())
    }
}

struct NoHosts;

impl MatchingRoutes for NoHosts {
    fn host(&self, _: &Partition) -> Result<String, ServiceError> {
        Err(ServiceError::unavailable("no hosts"))
    }
}

#[tokio::test]
async fn cancels_polls_once_per_host() {
    let routes: [(Arc<dyn MatchingRoutes>, usize); 2] =
        [(Arc::new(TwoHosts), 4), (Arc::new(NoHosts), 8)];
    for (routes, calls) in routes {
        let matching = Arc::new(Matching::default());
        let services = Services {
            history: Arc::new(History::default()),
            matching: matching.clone(),
            matching_routes: Some(routes),
            worker_states: Arc::new(WorkerStates::default()),
            stores: visibility::stores(),
        };
        let config = testing::config(&[matching_fan_out(false), partitions(4)]);
        let store = testing::Store::new(vec![testing::namespace(NAMESPACE, CURRENT)]);
        let handler: Arc<dyn WorkflowService> = handler_with(&config, store.registry(), services);
        handler
            .shutdown_worker(Request::new(shutdown()))
            .await
            .unwrap();
        assert_unloaded(&matching);
        assert_eq!(cancelled(&matching).len(), calls);
    }
}

#[tokio::test]
async fn shuts_down_even_if_polls_are_not_cancelled() {
    let method = "cancel_outstanding_worker_polls";
    let unimplemented = Status::unimplemented("method not implemented");
    for errors in [
        vec![(method, unimplemented.clone()), (method, unimplemented)],
        vec![(method, Status::unavailable("temporary error"))],
    ] {
        let (handler, matching) = handler_and_matching(&[matching_fan_out(true)]);
        *lock(&matching.errors) = errors;
        handler
            .shutdown_worker(Request::new(shutdown()))
            .await
            .unwrap();
        assert_unloaded(&matching);
        assert_eq!(cancelled(&matching).len(), 2);
        assert!(lock(&matching.errors).is_empty());
    }
}

#[tokio::test]
async fn drains_queues_of_sessions() {
    let (handler, matching) = handler_and_matching(&[]);
    let heartbeat = WorkerHeartbeat {
        worker_instance_key: "key".into(),
        session_options: Some(WorkerSessionOptions {
            admission: Some(Admission::MultiSession(MultiSessionOptions::default())),
        }),
        ..Default::default()
    };
    let request = ShutdownWorkerRequest {
        worker_heartbeat: Some(heartbeat.clone()),
        ..shutdown()
    };
    let result = handler.shutdown_worker(Request::new(request.clone()));
    result.await.unwrap();
    {
        let requests = lock(&matching.requests);
        let recorded = requests.heartbeat[0].heartbeart_request.as_ref().unwrap();
        assert_eq!(recorded.worker_heartbeat, [heartbeat]);
        assert_eq!(recorded.identity, "worker");
        assert!(requests.unload.is_empty());
        let drained = requests.drain.iter().map(|request| {
            assert_eq!(request.namespace_id, NAMESPACE_ID);
            request.task_queue_partition.clone().unwrap()
        });
        let expected = [TaskQueueType::Workflow, TaskQueueType::Activity];
        let expected = expected.map(|kind| TaskQueuePartition {
            task_queue: "my-task-queue".into(),
            task_queue_type: kind.into(),
            partition_id: Some(PartitionId::StickyName("key".into())),
        });
        assert_eq!(drained.collect::<Vec<_>>(), expected);
    }
    // The heartbeat may fail, but not the drain.
    lock(&matching.errors).extend([
        ("record_worker_heartbeat", Status::unavailable("heartbeat")),
        ("drain_session_worker_queue", Status::unavailable("drain")),
    ]);
    let result = handler.shutdown_worker(Request::new(request)).await;
    assert_error(result, &ErrorKind::Unavailable, "drain");
}

fn heartbeat(worker: &str, group: &str) -> WorkerHeartbeat {
    WorkerHeartbeat {
        worker_instance_key: worker.into(),
        worker_identity: "worker-identity".into(),
        task_queue: "task-queue".into(),
        host_info: Some(WorkerHostInfo {
            worker_grouping_key: group.into(),
            host_name: "host".into(),
            process_id: "process".into(),
            ..Default::default()
        }),
        ..Default::default()
    }
}

/// Records heartbeats of workers and their groups. Both services answer only after both were asked
/// if `both` is set.
async fn record(
    heartbeats: &[(&str, &str)],
    durable: bool,
    both: bool,
    errors: [Option<Status>; 2],
) -> (
    Result<Response<RecordWorkerHeartbeatResponse>, Status>,
    Vec<worker::RecordHeartbeatRequest>,
) {
    let barrier = both.then(|| Arc::new(Barrier::new(2)));
    let [matching_error, durable_error] = errors;
    let matching_error = matching_error.map(|error| ("record_worker_heartbeat", error));
    let matching = Arc::new(Matching {
        errors: Mutex::new(matching_error.into_iter().collect()),
        heartbeats: barrier.clone(),
        ..Default::default()
    });
    let states = Arc::new(WorkerStates {
        error: durable_error,
        barrier,
        ..Default::default()
    });
    let services = Services {
        history: Arc::new(History::default()),
        matching: matching.clone(),
        matching_routes: None,
        worker_states: states.clone(),
        stores: visibility::stores(),
    };
    let key = keys::worker::ENABLE_DURABLE_WORKER_HEARTBEATS.key();
    let config = testing::config(&[(key, Value::from(durable))]);
    let store = testing::Store::new(vec![testing::namespace(NAMESPACE, CURRENT)]);
    let handler: Arc<dyn WorkflowService> = handler_with(&config, store.registry(), services);
    let heartbeats = heartbeats.iter();
    let request = RecordWorkerHeartbeatRequest {
        namespace: NAMESPACE.into(),
        identity: "client-identity".into(),
        worker_heartbeat: heartbeats
            .map(|(key, group)| heartbeat(key, group))
            .collect(),
        ..Default::default()
    };
    let result = handler.record_worker_heartbeat(Request::new(request.clone()));
    let result = tokio::time::timeout(Duration::from_secs(5), result);
    let result = result.await.expect("both services should be asked at once");
    // Matching always gets everything.
    let recorded = matching::RecordWorkerHeartbeatRequest {
        namespace_id: NAMESPACE_ID.into(),
        heartbeart_request: Some(request),
    };
    assert_eq!(lock(&matching.requests).heartbeat, [recorded]);
    let states = std::mem::take(&mut lock(&states.requests).heartbeat);
    (result, states)
}

#[tokio::test]
async fn records_heartbeats_independently() {
    let matching = || Some(Status::unavailable("matching unavailable"));
    let durable = || Some(Status::unavailable("durable heartbeat unavailable"));
    for (errors, expected) in [
        ([None, None], None),
        ([matching(), None], matching()),
        ([None, durable()], durable()),
        ([matching(), durable()], matching()),
    ] {
        let (result, durable) = record(&[("worker", "group")], true, true, errors).await;
        assert_eq!(durable.len(), 1);
        match expected {
            None => {
                result.unwrap();
            }
            Some(error) => assert_error(result, &ErrorKind::Unavailable, error.message()),
        }
    }
}

#[tokio::test]
async fn forwards_heartbeats_without_details() {
    let workers = [("worker-1", "group"), ("worker-2", "group")];
    let (result, durable) = record(&workers, true, false, [None, None]).await;
    result.unwrap();
    let workers = ["worker-1", "worker-2"].map(|key| WorkerHeartbeat {
        worker_instance_key: key.into(),
        ..Default::default()
    });
    let expected = worker::RecordHeartbeatRequest {
        namespace_id: NAMESPACE_ID.into(),
        worker_grouping_key: "group".into(),
        frontend_request: Some(RecordWorkerHeartbeatRequest {
            namespace: NAMESPACE.into(),
            identity: "client-identity".into(),
            resource_id: "group".into(),
            worker_heartbeat: workers.into(),
            ..Default::default()
        }),
    };
    assert_eq!(durable, [expected]);
}

#[tokio::test]
async fn skips_durable_heartbeats() {
    // Disabled, without workers, and without a group.
    for (workers, enabled) in [
        (&[("worker", "group")][..], false),
        (&[], true),
        (&[("worker", "")], true),
    ] {
        let (result, durable) = record(workers, enabled, false, [None, None]).await;
        result.unwrap();
        assert!(durable.is_empty());
    }
    let workers = [("worker-1", "group"), ("worker-2", "other-group")];
    let (result, durable) = record(&workers, true, false, [None, None]).await;
    assert_invalid(result, "worker heartbeats must have the same grouping key");
    assert!(durable.is_empty());
}

#[tokio::test]
async fn ignores_disabled_heartbeats() {
    let disabled = (keys::WORKER_HEARTBEATS_ENABLED.key(), Value::from(false));
    let (handler, matching) = handler_and_matching(&[disabled]);
    // Not even the namespace is checked.
    let request = RecordWorkerHeartbeatRequest::default();
    let result = handler.record_worker_heartbeat(Request::new(request));
    result.await.unwrap();
    assert!(lock(&matching.requests).metadata.is_empty());
}

#[tokio::test]
async fn describes_workers() {
    let (handler, matching) = handler_and_matching(&[]);
    let list = ListWorkersRequest {
        namespace: NAMESPACE.into(),
        query: "query".into(),
        ..Default::default()
    };
    let result = handler.list_workers(Request::new(list.clone()));
    assert_eq!(result.await.unwrap().into_inner().next_page_token, "next");
    let count = CountWorkersRequest {
        namespace: NAMESPACE.into(),
        ..Default::default()
    };
    let result = handler.count_workers(Request::new(count.clone()));
    assert_eq!(result.await.unwrap().into_inner().count, 7);
    let describe = DescribeWorkerRequest {
        namespace: NAMESPACE.into(),
        worker_instance_key: "key".into(),
    };
    let result = handler.describe_worker(Request::new(describe.clone()));
    assert!(result.await.unwrap().into_inner().worker_info.is_some());
    let requests = lock(&matching.requests);
    assert_eq!(requests.list_workers[0].namespace_id, NAMESPACE_ID);
    assert_eq!(requests.list_workers[0].list_request, Some(list));
    assert_eq!(requests.count_workers[0].count_request, Some(count));
    assert_eq!(requests.describe_worker[0].request, Some(describe));
}

#[tokio::test]
async fn does_not_configure_workers() {
    let (handler, _) = handler_and_matching(&[]);
    let result = handler
        .fetch_worker_config(Request::new(Default::default()))
        .await;
    let message = "FetchWorkerConfig command is not enabled.";
    assert_error(result, &ErrorKind::Unimplemented, message);

    let result = handler
        .update_worker_config(Request::new(Default::default()))
        .await;
    assert_invalid(result, "WorkerConfig is not set");
    let request = UpdateWorkerConfigRequest {
        namespace: NAMESPACE.into(),
        worker_config: Some(Default::default()),
        ..Default::default()
    };
    let result = handler.update_worker_config(Request::new(request)).await;
    let message = "UpdateWorkerConfig command is not enabled.";
    assert_error(result, &ErrorKind::Unimplemented, message);

    let disabled = (keys::WORKER_COMMANDS_ENABLED.key(), Value::from(false));
    let (handler, _) = handler_and_matching(&[disabled]);
    let result = handler
        .update_worker_config(Request::new(Default::default()))
        .await;
    assert_eq!(result.unwrap_err().code(), Code::Unimplemented);
}
