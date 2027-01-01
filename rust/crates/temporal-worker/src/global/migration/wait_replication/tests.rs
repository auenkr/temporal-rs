use super::*;
use serde_json::{Value, json};
use std::sync::Mutex;
use temporal_proto::temporal::server::api::historyservice::v1::{
    GetReplicationStatusResponse, ShardReplicationStatusPerCluster,
};
use temporal_workflow::{ActivityInfo, Duration};
use tonic::{Response, Status};
mod heartbeat;
mod live;

const NS: &str = "evals-migration-wait";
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
            ("system", "preemptable", "")
        );
        let mut trace = self.0.lock().unwrap();
        trace.1 += 1;
        let (mode, n) = *trace;
        assert!(n <= 2);
        if mode == "offline" || (mode == "late-error" && n == 2) {
            return Err(Status::unavailable("offline"));
        }
        let (ack, time) = match mode {
            "tasks" => (8, Some(10)),
            "time" | "null-map" => (7, Some(11)),
            "minimum" => (6, Some(20)),
            "unset" => (0, None),
            "initialized" => (0, Some(10)),
            _ => (7, Some(10)),
        };
        let progress = ShardReplicationStatusPerCluster {
            acked_task_id: if n == 2 || mode == "equal" { 10 } else { ack },
            acked_task_visibility_time: time
                .map(|nanos| prost_types::Timestamp { seconds: 0, nanos }),
        };
        let shard = ShardReplicationStatus {
            shard_id: 1,
            max_replication_task_id: 10,
            max_replication_task_visibility_time: Some(prost_types::Timestamp {
                seconds: 0,
                nanos: 20,
            }),
            remote_clusters: [("remote".to_owned(), progress)].into_iter().collect(),
            ..Default::default()
        };
        let shards = if mode == "missing" {
            vec![
                ShardReplicationStatus {
                    shard_id: 3,
                    ..Default::default()
                },
                shard,
                ShardReplicationStatus {
                    shard_id: 2,
                    ..Default::default()
                },
            ]
        } else {
            vec![shard]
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
    let mut p = json!({"Namespace":NS,"RemoteCluster":"remote","ShardCount":1,"WaitForTaskIds":{"1":7},"AllowedLaggingTasks":2,"AllowedLagging":9});
    match mode {
        "equal" => p["WaitForTaskIds"]["1"] = json!(99),
        "unset" | "initialized" => {
            p["WaitForTaskIds"] = Value::Null;
            p["AllowedLaggingTasks"] = json!(10);
        }
        "null-map" => p["WaitForTaskIds"] = Value::Null,
        "count" => p["ShardCount"] = json!(2),
        "missing" => p["ShardCount"] = json!(3),
        _ => {}
    }
    Some(value::single(value::json(&p)))
}

#[tokio::test(start_paused = true)]
async fn routes() {
    let history = Arc::new(History::default());
    let queues = registries(NS, history.clone()).unwrap();
    let mut rows = Vec::new();
    for (index, name) in [(0, CLASSIC), (0, SHARDED), (1, CLASSIC), (2, SHARDED)] {
        let (queue, registry) = &queues[index];
        for mode in [
            "equal",
            "tasks",
            "time",
            "lag",
            "minimum",
            "unset",
            "initialized",
            "null-map",
            "count",
            "missing",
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
    let history = Arc::new(History::default());
    let queues = registries(NS, history.clone()).unwrap();
    let (queue, registry) = &queues[2];
    let ctx = context(queue, SHARDED);
    let cancel = ctx.cancel.clone();
    let stop = async {
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
        cancel.cancel();
    };
    let (result, ()) = tokio::join!(registry.dispatch_for_test(ctx, input("lag")), stop);
    assert!(result.unwrap().is_err());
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
    for i in 0..4 {
        let mut ctx = context(DEFAULT_WORKER_TASK_QUEUE, CLASSIC);
        let mut input = input("equal");
        match i {
            0 => ctx.info.namespace = "temporal-system".into(),
            1 => ctx.info.task_queue = MIGRATION_SHARDED_ACTIVITY_TASK_QUEUE.into(),
            2 => ctx.info.is_local = true,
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

#[tokio::test]
async fn scoped_waits_reject_other_targets_before_reading() {
    let history = Arc::new(History::default());
    let queues = crate::global::isolation::wait_queues(NS, history.clone());
    assert_eq!(queues.len(), 3);
    for (queue, registry) in queues {
        for name in registry
            .activity_names()
            .filter(|name| name.ends_with("WaitReplication"))
        {
            for (ns, remote) in [(NS, "other"), ("other", "remote")] {
                let p = json!({"Namespace":ns,"RemoteCluster":remote,"ShardCount":1});
                let result = registry
                    .dispatch_for_test(context(queue, name), Some(value::single(value::json(&p))))
                    .await
                    .unwrap();
                assert!(result.is_err());
            }
        }
    }
    assert_eq!(history.0.lock().unwrap().1, 0);
}
