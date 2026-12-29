use super::*;
use temporal_common::headers::scope;
use temporal_proto::temporal::api::common::v1::Payloads;
use temporal_workflow::{ActivityContext, ActivityInfo};

const ENSURE: &str = "EnsureNoExecutionsAdvVisibilityActivity";

#[tokio::test]
#[ignore = "disposable Actions SQL and loopback gRPC fixture"]
async fn heartbeat_transport() {
    use temporal_rpc::client::{Connection, Target};
    assert_eq!(std::env::var("GITHUB_ACTIONS").unwrap(), "true");
    let port: u16 = std::env::var("ENSURE_FIXTURE_PORT")
        .unwrap()
        .parse()
        .unwrap();
    assert!(port >= 1024 && port != 7233);
    let connection = Connection::new(
        Target::Host(format!("127.0.0.1:{port}")),
        Default::default(),
    )
    .unwrap();
    run_transport(connection, 4, "ensure-fixture", "stop-rust").await;
}

#[tokio::test]
#[ignore = "isolated Actions Go Frontend and History"]
async fn live_retry() {
    use temporal_proto::temporal::api::workflowservice::v1::DescribeNamespaceRequest;
    use temporal_rpc::client::{Connection, Target};
    use temporal_workflow::worker::Frontend;
    for (key, want) in [
        ("GITHUB_ACTIONS", "true"),
        ("SQL_HOST", "127.0.0.1"),
        ("DBNAME", "temporal_ensure_eval"),
        ("VISIBILITY_DBNAME", "temporal_visibility_ensure_eval"),
    ] {
        assert_eq!(std::env::var(key).unwrap(), want);
    }
    let id = std::env::var("ENSURE_NS_ID").unwrap();
    let nonce = std::env::var("ENSURE_NONCE").unwrap();
    uuid::Uuid::parse_str(&id).unwrap();
    uuid::Uuid::parse_str(&nonce).unwrap();
    let connection =
        Connection::new(Target::Host("127.0.0.1:7233".into()), Default::default()).unwrap();
    let info = Frontend::new(connection.clone())
        .describe_namespace(DescribeNamespaceRequest {
            namespace: "evals-reclaim-full".into(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner()
        .namespace_info
        .unwrap();
    assert_eq!(info.id, id);
    assert_eq!(info.name, "evals-reclaim-full");
    assert_eq!(info.description, nonce);
    run_transport(connection, 8, "ensure-rust", "stop-live-rust").await;
}

async fn run_transport(
    connection: temporal_rpc::client::Connection,
    expected: usize,
    identity: &str,
    stop_file: &str,
) {
    use temporal_workflow::worker::{self, Frontend, WorkerConfig};
    use tokio_util::sync::CancellationToken;
    let ns = "evals-reclaim-full";
    let counter = Arc::new(Traced(
        Reads(manager().await, Mutex::default()),
        Mutex::default(),
    ));
    let (queue, registry) =
        ReclaimVisibility::new(ns, "11111111-1111-4111-8111-111111111111", counter.clone())
            .unwrap()
            .ensure_registry();
    let mut config = WorkerConfig::new(ns, queue, identity);
    config.activity_pollers = 1;
    config.concurrent_activities = 1;
    let stop = CancellationToken::new();
    let signal = std::path::PathBuf::from(std::env::var_os("RESULTS").unwrap()).join(stop_file);
    assert!(!signal.exists());
    let shutdown = stop.clone();
    tokio::spawn(async move {
        while !signal.exists() {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        shutdown.cancel();
    });
    worker::run(Frontend::new(connection), config, Arc::new(registry), stop)
        .await
        .unwrap();
    let calls = counter.1.lock().unwrap();
    assert_eq!(calls.len(), expected);
    assert!(calls.iter().all(|r| r[5] == 6));
}
struct Traced(Reads, Mutex<Vec<Value>>);

#[async_trait]
impl WorkflowCounter for Traced {
    async fn count_workflows(
        &self,
        id: &str,
        name: &str,
        query: &str,
    ) -> Result<i64, ServiceError> {
        let caller = scope::current_caller();
        let count = self.0.count_workflows(id, name, query).await?;
        self.1
            .lock()
            .unwrap()
            .push(json!([id, name, query, caller.name, caller.kind, count]));
        Ok(count)
    }
}

#[tokio::test]
#[ignore = "isolated Actions PostgreSQL"]
async fn registered() {
    assert_eq!(std::env::var("GITHUB_ACTIONS").unwrap(), "true");
    let cases: Vec<(i64, i64, i32, Option<i64>)> = serde_json::from_str(include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../../evals/scripts/worker-ensure-sql.json"
    )))
    .unwrap();
    assert_eq!(cases.len(), 9);
    let counter = Arc::new(Traced(
        Reads(manager().await, Mutex::default()),
        Mutex::default(),
    ));
    let mut rows = Vec::new();
    for (expected, remaining, attempt, previous) in cases {
        let (ns, id) = if expected == 0 {
            (
                "evals-reclaim-empty",
                "22222222-2222-4222-8222-222222222222",
            )
        } else {
            ("evals-reclaim-full", "11111111-1111-4111-8111-111111111111")
        };
        let (queue, registry) = ReclaimVisibility::new(ns, id, counter.clone())
            .unwrap()
            .ensure_registry();
        let (tx, rx) = tokio::sync::watch::channel(None);
        let mut ctx = ActivityContext {
            cancel: Default::default(),
            heartbeat: Some(tx),
            info: ActivityInfo {
                activity_id: "1".into(),
                activity_type: "DeleteExecutionsActivity".into(),
                namespace: ns.into(),
                task_queue: queue.into(),
                attempt,
                workflow_type: "fixture".into(),
                workflow_execution: Default::default(),
                scheduled_time: Default::default(),
                started_time: Default::default(),
                deadline: Default::default(),
                heartbeat_timeout: Duration::from_secs(10),
                is_local: false,
                heartbeat_details: previous.map(|n| value::single(value::json(&n))),
            },
        };
        let missing = registry
            .dispatch_for_test(ctx.clone(), None)
            .await
            .unwrap_err();
        assert!(missing.contains("unable to find activity type: DeleteExecutionsActivity"));
        assert!(counter.1.lock().unwrap().is_empty());
        ctx.info.activity_type = ENSURE.into();
        let args = Payloads {
            payloads: vec![value::json(id), value::json(ns), value::json(&remaining)],
        };
        let outcome = match registry.dispatch_for_test(ctx, Some(args)).await.unwrap() {
            Ok(None) => Value::Null,
            Ok(Some(_)) => panic!("unexpected payload"),
            Err(e) => {
                let app = e.application_info().unwrap();
                let details: i64 = value::from_json(value::first(app.details.as_ref())).unwrap();
                json!([app.r#type, app.non_retryable, e.failure().message, details])
            }
        };
        let beats: Vec<i64> = rx
            .borrow()
            .iter()
            .map(|d| value::from_json(value::first(Some(d))).unwrap())
            .collect();
        let calls = std::mem::take(&mut *counter.1.lock().unwrap());
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0][5], expected);
        rows.push(json!([queue, ENSURE, calls, beats, outcome]));
    }
    let dir = std::path::PathBuf::from(std::env::var_os("RESULTS").unwrap());
    std::fs::write(dir.join("rust.json"), serde_json::to_vec(&rows).unwrap()).unwrap();
}
