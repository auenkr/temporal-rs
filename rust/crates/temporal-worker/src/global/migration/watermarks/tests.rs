use super::*;
use serde_json::{Value, json};
use std::sync::Mutex;
use temporal_proto::temporal::server::api::historyservice::v1::{
    GetReplicationStatusResponse, ShardReplicationStatus,
};
use temporal_workflow::{ActivityInfo, Duration};
use tonic::{Response, Status};
mod live;

const NS: &str = "evals-migration-watermarks";
#[derive(Default)]
struct History(Mutex<(&'static str, Vec<Value>)>);
#[async_trait]
impl HistoryService for History {
    async fn get_replication_status(
        &self,
        req: Request<GetReplicationStatusRequest>,
    ) -> Result<Response<GetReplicationStatusResponse>, Status> {
        assert_eq!(req.get_ref(), &GetReplicationStatusRequest::default());
        let caller = CallerInfo::from_metadata(req.metadata());
        let mut trace = self.0.lock().unwrap();
        trace
            .1
            .push(json!([caller.name, caller.kind, caller.origin]));
        let pairs = match trace.0 {
            "empty" => vec![],
            "sparse" => vec![(2, i64::MAX), (10, 0), (1, -1)],
            "duplicate" => vec![(9, 77), (9, 13)],
            "offline" => return Err(Status::unavailable("offline")),
            "missing" => return Err(Status::not_found("missing")),
            _ => panic!("unexpected History call"),
        };
        Ok(Response::new(GetReplicationStatusResponse {
            shards: pairs
                .into_iter()
                .map(
                    |(shard_id, max_replication_task_id)| ShardReplicationStatus {
                        shard_id,
                        max_replication_task_id,
                        ..Default::default()
                    },
                )
                .collect(),
        }))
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

#[tokio::test]
async fn routes() {
    let history = Arc::new(History::default());
    let queues = registries(NS, history.clone()).unwrap();
    let mut rows = Vec::new();
    for (index, name) in [(0, CLASSIC), (0, SHARDED), (1, CLASSIC), (2, SHARDED)] {
        let (queue, registry) = &queues[index];
        for mode in ["empty", "sparse", "duplicate", "offline", "missing"] {
            history.0.lock().unwrap().0 = mode;
            let result = registry
                .dispatch_for_test(context(queue, name), None)
                .await
                .unwrap();
            let calls = std::mem::take(&mut history.0.lock().unwrap().1);
            assert_eq!(calls.len(), 1);
            let (output, failure) = match result {
                Ok(Some(p)) => {
                    assert_eq!(p.payloads.len(), 1);
                    assert_eq!(&p.payloads[0].metadata["encoding"][..], b"json/plain");
                    (
                        String::from_utf8(p.payloads[0].data.to_vec()).unwrap(),
                        Value::Null,
                    )
                }
                Err(e) => {
                    let app = e.application_info().unwrap();
                    (
                        String::new(),
                        json!([app.r#type, app.non_retryable, e.failure().message]),
                    )
                }
                _ => panic!("missing status"),
            };
            rows.push(json!([queue, name, mode, calls, output, failure]));
        }
    }
    assert_eq!(rows.len(), 20);
    if let Some(dir) = std::env::var_os("WATERMARK_RESULTS") {
        std::fs::write(
            std::path::PathBuf::from(dir).join("rust.json"),
            serde_json::to_vec(&rows).unwrap(),
        )
        .unwrap();
    }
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
        let mut input = None;
        match i {
            0 => ctx.info.namespace = "temporal-system".into(),
            1 => ctx.info.task_queue = MIGRATION_SHARDED_ACTIVITY_TASK_QUEUE.into(),
            2 => ctx.info.is_local = true,
            _ => input = Some(value::single(value::json("unexpected"))),
        }
        let error = queues[0]
            .1
            .dispatch_for_test(ctx, input)
            .await
            .unwrap()
            .unwrap_err();
        assert!(error.application_info().unwrap().non_retryable);
    }
    assert!(history.0.lock().unwrap().1.is_empty());
}
