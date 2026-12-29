use super::*;
use temporal_proto::temporal::server::api::historyservice::v1::history_service_client::HistoryServiceClient;

struct Live(HistoryServiceClient<tonic::transport::Channel>);
#[async_trait]
impl HistoryService for Live {
    async fn get_replication_status(
        &self,
        req: Request<GetReplicationStatusRequest>,
    ) -> Result<Response<GetReplicationStatusResponse>, Status> {
        assert_eq!(req.get_ref(), &GetReplicationStatusRequest::default());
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
    let queues = registries(NS, Arc::new(Live(client))).unwrap();
    let mut rows = Vec::new();
    for (index, name) in [(0, CLASSIC), (0, SHARDED), (1, CLASSIC), (2, SHARDED)] {
        let (queue, registry) = &queues[index];
        let p = registry
            .dispatch_for_test(context(queue, name), None)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(p.payloads.len(), 1);
        assert_eq!(&p.payloads[0].metadata["encoding"][..], b"json/plain");
        rows.push(json!([
            queue,
            name,
            std::str::from_utf8(&p.payloads[0].data).unwrap()
        ]));
    }
    std::fs::write(
        std::path::PathBuf::from(std::env::var_os("RESULTS").unwrap()).join("rust.json"),
        serde_json::to_vec(&rows).unwrap(),
    )
    .unwrap();
}
