use super::*;
use temporal_proto::temporal::server::api::historyservice::v1::history_service_client::HistoryServiceClient;

use std::sync::atomic::{AtomicUsize, Ordering};
struct Live(HistoryServiceClient<tonic::transport::Channel>, AtomicUsize);
#[async_trait]
impl HistoryService for Live {
    async fn get_replication_status(
        &self,
        req: Request<GetReplicationStatusRequest>,
    ) -> Result<Response<GetReplicationStatusResponse>, Status> {
        assert_eq!(req.get_ref().remote_clusters, ["evals-absent"]);
        assert_eq!(self.1.fetch_add(1, Ordering::SeqCst), 0);
        let caller = CallerInfo::from_metadata(req.metadata());
        assert_eq!(
            (
                caller.name.as_str(),
                caller.kind.as_str(),
                caller.origin.as_str()
            ),
            ("system", "preemptable", "")
        );
        self.0.clone().get_replication_status(req).await
    }
}

#[tokio::test]
#[ignore = "disposable Actions History only"]
async fn read() {
    assert_eq!(std::env::var("GITHUB_ACTIONS").unwrap(), "true");
    let client = HistoryServiceClient::connect("http://127.0.0.1:7234")
        .await
        .unwrap();
    let history = Arc::new(Live(client, AtomicUsize::new(0)));
    let queues = registries(NS, history.clone()).unwrap();
    let disabled = std::env::var("CHECK_DISABLED").unwrap() == "1";
    let mut rows = Vec::new();
    for (index, name) in [(0, CLASSIC), (0, SHARDED), (1, CLASSIC), (2, SHARDED)] {
        let (queue, registry) = &queues[index];

        for count in [4, 5] {
            if disabled && count == 5 {
                continue;
            }
            let mut ctx = context(queue, name);
            let (tx, rx) = tokio::sync::watch::channel(None);
            ctx.heartbeat = Some(tx.clone());
            let input = value::single(value::json(
                &json!({"Namespace":NS,"RemoteCluster":"evals-absent","ShardCount":count}),
            ));
            let error = registry
                .dispatch_for_test(ctx, Some(input))
                .await
                .unwrap()
                .unwrap_err();
            assert_eq!(history.1.swap(0, Ordering::SeqCst), 1);
            assert!(!rx.has_changed().unwrap());
            let app = error.application_info().unwrap();
            assert!(!app.non_retryable);
            rows.push(json!([
                queue,
                name,
                count,
                app.r#type,
                app.non_retryable,
                error.failure().message
            ]));
        }
    }
    std::fs::write(
        std::path::PathBuf::from(std::env::var_os("RESULTS").unwrap()).join("rust.json"),
        serde_json::to_vec(&rows).unwrap(),
    )
    .unwrap();
}
