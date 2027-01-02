use super::*;
use serde_json::{Value, json};
use std::sync::Mutex;
use temporal_proto::temporal::server::api::historyservice::v1::{
    GetReplicationStatusRequest, GetReplicationStatusResponse, HandoverNamespaceInfo,
    ShardReplicationStatusPerCluster,
};
use temporal_workflow::{ActivityInfo, Duration};
use tonic::Request;
use tonic::{Response, Status};

const NS: &str = "evals-migration-handover";
#[derive(Default)]
struct History(Mutex<(&'static str, i32)>);
#[async_trait]
impl HistoryService for History {
    async fn get_replication_status(
        &self,
        req: Request<GetReplicationStatusRequest>,
    ) -> Result<Response<GetReplicationStatusResponse>, Status> {
        assert_eq!(req.get_ref().remote_clusters, ["remote"]);
        let caller = CallerInfo::from_metadata(req.metadata());
        assert_eq!(
            (
                caller.name.as_str(),
                caller.kind.as_str(),
                caller.origin.as_str()
            ),
            (NS, "api", "")
        );
        let mut trace = self.0.lock().unwrap();
        trace.1 += 1;
        let (mode, n) = *trace;
        assert!(n <= 2);
        if mode == "offline" || (mode == "late-error" && n == 2) {
            return Err(Status::unavailable("offline"));
        }

        let report = |shard_id, acked_task_id, goal: Option<i64>| ShardReplicationStatus {
            shard_id,
            remote_clusters: [(
                "remote".to_owned(),
                ShardReplicationStatusPerCluster {
                    acked_task_id,
                    ..Default::default()
                },
            )]
            .into_iter()
            .collect(),
            handover_namespaces: goal
                .map(|handover_replication_task_id| {
                    (
                        NS.to_owned(),
                        HandoverNamespaceInfo {
                            handover_replication_task_id,
                        },
                    )
                })
                .into_iter()
                .collect(),
            ..Default::default()
        };
        let ready = report(1, 10, Some(10));
        let lag = report(1, 9, Some(10));
        let missing = |shard_id| ShardReplicationStatus {
            shard_id,
            ..Default::default()
        };
        let shards = match (mode, n) {
            ("multi", 1) => vec![ready, report(2, 7, Some(8))],
            ("multi", _) => vec![ready, report(2, 8, Some(8))],
            (_, 2) => vec![ready],
            ("ahead", _) => vec![report(1, 11, Some(10))],
            ("lag" | "late-error", _) => vec![lag],
            ("refresh", _) => vec![report(1, 12, None)],
            ("newer", _) => vec![lag, ready],
            ("older" | "count", _) => vec![ready, lag],
            ("tie", _) => vec![report(1, 10, None), ready],
            ("tie-ready", _) => vec![ready, report(1, 10, None)],
            ("missing", _) => vec![missing(3), missing(2)],
            ("duplicate-missing", _) => vec![ready, missing(1)],
            _ => vec![ready],
        };
        Ok(Response::new(GetReplicationStatusResponse { shards }))
    }
}
fn context(queue: &str, name: &str) -> ActivityContext {
    ActivityContext {
        cancel: Default::default(),
        heartbeat: None,
        info: ActivityInfo {
            activity_id: "1".into(),
            activity_type: name.into(),
            namespace: NS.into(),
            task_queue: queue.into(),
            attempt: 1,
            workflow_type: "probe".into(),
            workflow_execution: Default::default(),
            scheduled_time: Default::default(),
            started_time: Default::default(),
            deadline: Default::default(),
            heartbeat_timeout: Duration::ZERO,
            is_local: false,
            heartbeat_details: None,
        },
    }
}

fn input(mode: &str) -> Option<Payloads> {
    let count = if matches!(mode, "multi" | "count") {
        2
    } else {
        1
    };
    Some(value::single(value::json(
        &json!({"Namespace":NS,"RemoteCluster":"remote","ShardCount":count}),
    )))
}
#[tokio::test(start_paused = true)]
async fn routes() {
    let history = Arc::new(History::default());
    let queues = crate::global::isolation::wait_queues(NS, history.clone());
    let mut rows = Vec::new();
    for (index, name) in [(0, CLASSIC), (0, SHARDED), (1, CLASSIC), (2, SHARDED)] {
        let (queue, registry) = &queues[index];
        for mode in [
            "equal",
            "ahead",
            "lag",
            "refresh",
            "multi",
            "newer",
            "older",
            "tie",
            "tie-ready",
            "missing",
            "duplicate-missing",
            "count",
            "offline",
            "late-error",
        ] {
            *history.0.lock().unwrap() = (mode, 0);
            let mut ctx = context(queue, name);
            let (tx, rx) = tokio::sync::watch::channel(None);
            ctx.heartbeat = Some(tx.clone());
            let start = tokio::time::Instant::now();
            let result = registry.dispatch_for_test(ctx, input(mode)).await.unwrap();
            let calls = history.0.lock().unwrap().1;
            let beats = i32::from(rx.has_changed().unwrap());
            assert_eq!(calls, beats + 1);
            assert!(rx.borrow().is_none());
            assert_eq!(start.elapsed().as_secs(), beats as u64);
            let failure = match result {
                Ok(None) => Value::Null,
                Err(e) => {
                    let app = e.application_info().unwrap();
                    json!([app.r#type, app.non_retryable, e.failure().message])
                }
                _ => panic!("unexpected output"),
            };
            rows.push(json!([queue, name, mode, calls, beats, failure]));
        }
    }
    if let Some(dir) = std::env::var_os("WAIT_RESULTS") {
        std::fs::write(
            std::path::PathBuf::from(dir).join("rust.json"),
            serde_json::to_vec(&rows).unwrap(),
        )
        .unwrap();
    }
}

#[tokio::test(start_paused = true)]
async fn cancel_during_lag() {
    let history = Arc::new(History(Mutex::new(("lag", 0))));
    let start = tokio::time::Instant::now();
    let queues = registries(NS, history.clone()).unwrap();
    let (queue, registry) = &queues[2];
    let ctx = context(queue, SHARDED);
    let cancel = ctx.cancel.clone();
    let stop = async {
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
        cancel.cancel();
    };
    let (result, ()) = tokio::join!(registry.dispatch_for_test(ctx, input("lag")), stop);
    assert_eq!(
        result.unwrap().unwrap_err().failure().message,
        "context canceled"
    );
    assert_eq!(start.elapsed(), std::time::Duration::from_millis(500));
    assert_eq!(history.0.lock().unwrap().1, 1);
}

#[tokio::test]
async fn rejects_out_of_scope() {
    let history = Arc::new(History::default());
    for ns in [
        "temporal-system",
        "evals-other",
        "evals-migration-",
        "evals-migration-a/b",
    ] {
        assert!(registries(ns, history.clone()).is_err());
    }
    let queues = registries(NS, history.clone()).unwrap();
    for (queue, registry) in &queues {
        for name in [
            "GenerateReplicationTasks",
            "ShardedReplicateBatch",
            "UpdateActiveCluster",
        ] {
            assert!(
                registry
                    .dispatch_for_test(context(queue, name), None)
                    .await
                    .is_err()
            );
        }
    }
    for (index, name) in [(1, SHARDED), (2, CLASSIC)] {
        assert!(
            queues[index]
                .1
                .dispatch_for_test(context(queues[index].0, name), None)
                .await
                .is_err()
        );
    }
    for i in 0..5 {
        let mut ctx = context(DEFAULT_WORKER_TASK_QUEUE, CLASSIC);
        let mut input = input("equal");
        match i {
            0 => ctx.info.namespace = "temporal-system".into(),
            1 => ctx.info.task_queue = MIGRATION_SHARDED_ACTIVITY_TASK_QUEUE.into(),
            2 => ctx.info.is_local = true,
            3 => {
                input = Some(value::single(value::json(
                    &json!({"Namespace":"temporal-system"}),
                )))
            }
            _ => input = None,
        }
        let error = queues[0]
            .1
            .dispatch_for_test(ctx, input)
            .await
            .unwrap()
            .unwrap_err();
        assert!(error.application_info().unwrap().non_retryable);
    }
    assert_eq!(history.0.lock().unwrap().1, 0);
}

use temporal_proto::temporal::server::api::historyservice::v1::history_service_client::HistoryServiceClient;
struct LiveMarker(HistoryServiceClient<tonic::transport::Channel>);

#[async_trait]
impl HistoryService for LiveMarker {
    async fn get_replication_status(
        &self,
        req: Request<GetReplicationStatusRequest>,
    ) -> Result<Response<GetReplicationStatusResponse>, Status> {
        assert_eq!(req.get_ref().remote_clusters, ["standby"]);
        let caller = CallerInfo::from_metadata(req.metadata());
        assert_eq!(caller.name, std::env::var("MARKER_NAMESPACE").unwrap());
        assert_eq!(caller.kind, "api");
        self.0.clone().get_replication_status(req).await
    }
}

#[tokio::test]
#[ignore = "disposable three-cluster Actions fixture only"]
async fn live_markers() {
    assert_eq!(std::env::var("GITHUB_ACTIONS").unwrap(), "true");
    assert_eq!(std::env::var("SQL_HOST").unwrap(), "127.0.0.1");
    let ns = std::env::var("MARKER_NAMESPACE").unwrap();
    uuid::Uuid::parse_str(ns.strip_prefix("evals-migration-").unwrap()).unwrap();
    let history = Arc::new(LiveMarker(
        HistoryServiceClient::connect("http://127.0.0.1:7234")
            .await
            .unwrap(),
    ));
    let queues = crate::global::isolation::wait_queues_for(&ns, history, "standby");
    for (i, name) in [(0, CLASSIC), (0, SHARDED), (1, CLASSIC), (2, SHARDED)] {
        let (queue, registry) = &queues[i];
        let mut ctx = context(queue, name);
        ctx.info.namespace = ns.clone();
        let (tx, mut rx) = tokio::sync::watch::channel(None);
        ctx.heartbeat = Some(tx);
        let payload = value::single(value::json(
            &json!({"Namespace":ns,"RemoteCluster":"standby","ShardCount":4}),
        ));
        let dispatch = registry.dispatch_for_test(ctx, Some(payload));
        tokio::pin!(dispatch);
        if i == 0 && name == CLASSIC {
            tokio::select! {
                result=&mut dispatch=>panic!("finished before native ACK: {result:?}"),
                beat=rx.changed()=>beat.unwrap(),
            }
            assert!(rx.borrow().is_none());
            std::fs::write(std::env::var_os("MARKER_BEAT").unwrap(), []).unwrap();
        }
        assert!(dispatch.await.unwrap().unwrap().is_none());
        println!("marker success=rust queue={queue} name={name}");
    }
}
