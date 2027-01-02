use super::*;
use std::sync::atomic::{AtomicUsize, Ordering};
use temporal_workflow::worker::{self, WorkerConfig};
use tokio_util::sync::CancellationToken;

struct Gated(AtomicUsize, std::path::PathBuf);

#[async_trait]
impl HistoryService for Gated {
    async fn get_replication_status(
        &self,
        req: Request<GetReplicationStatusRequest>,
    ) -> Result<Response<GetReplicationStatusResponse>, Status> {
        let n = self.0.fetch_add(1, Ordering::SeqCst);
        match std::env::var("WAIT_PHASE").as_deref() {
            Ok("cancel") => {
                return History(Mutex::new(("lag", 0)))
                    .get_replication_status(req)
                    .await;
            }
            Ok("receiver") => {
                return History(Mutex::new(("lag", 1)))
                    .get_replication_status(req)
                    .await;
            }
            Ok("sender" | "timeout") if n > 0 => return std::future::pending().await,
            _ => {}
        }
        assert!(n < 8);
        if n % 2 == 1 {
            let gate = self.1.join(format!("release-rust-{}", n / 2));
            while !gate.exists() {
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            }
        }
        History(Mutex::new(("lag", (n % 2) as i32)))
            .get_replication_status(req)
            .await
    }
}
#[tokio::test]
#[ignore = "isolated Actions only"]
async fn transport() {
    use temporal_proto::temporal::api::workflowservice::v1::DescribeNamespaceRequest;
    use temporal_rpc::client::{Connection, Target};
    use temporal_workflow::worker::Frontend;
    for (key, want) in [("GITHUB_ACTIONS", "true"), ("SQL_HOST", "127.0.0.1")] {
        assert_eq!(std::env::var(key).unwrap(), want);
    }
    let id = std::env::var("WAIT_NS_ID").unwrap();
    let nonce = std::env::var("WAIT_NONCE").unwrap();
    uuid::Uuid::parse_str(&id).unwrap();
    uuid::Uuid::parse_str(&nonce).unwrap();
    let connection =
        Connection::new(Target::Host("127.0.0.1:7233".into()), Default::default()).unwrap();
    let info = Frontend::new(connection.clone())
        .describe_namespace(DescribeNamespaceRequest {
            namespace: NS.into(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner()
        .namespace_info
        .unwrap();
    assert_eq!(info.id, id);
    assert_eq!(info.name, NS);
    assert_eq!(info.description, nonce);

    let kind = std::env::var("HISTORY_KIND").unwrap();
    assert!(matches!(kind.as_str(), "go" | "rust"));
    assert_eq!(
        std::env::var("DBNAME").unwrap(),
        format!("temporal_wait_{kind}")
    );
    assert_eq!(
        std::env::var("VISIBILITY_DBNAME").unwrap(),
        format!("temporal_visibility_wait_{kind}")
    );
    let dir = std::path::PathBuf::from(std::env::var_os("RESULTS").unwrap());
    let signal = dir.join("stop-live-rust");
    assert!(!signal.exists());
    let history = Arc::new(Gated(AtomicUsize::new(0), dir));
    let stop = CancellationToken::new();
    let mut tasks = tokio::task::JoinSet::new();
    for (queue, registry) in crate::global::isolation::wait_queues(NS, history.clone()) {
        let mut config = WorkerConfig::new(NS, queue, "wait-rust");
        config.activity_pollers = 1;
        config.concurrent_activities = 1;
        tasks.spawn(worker::run(
            Frontend::new(connection.clone()),
            config,
            Arc::new(registry),
            stop.clone(),
        ));
    }
    while !signal.exists() {
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    stop.cancel();
    while let Some(task) = tasks.join_next().await {
        task.unwrap().unwrap();
    }
    match std::env::var("WAIT_PHASE").as_deref() {
        Ok("receiver") => assert_eq!(history.0.load(Ordering::SeqCst), 1),
        Ok("cancel") => assert!(history.0.load(Ordering::SeqCst) >= 2),
        _ => assert_eq!(history.0.load(Ordering::SeqCst), 8),
    }
}
