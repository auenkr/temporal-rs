
struct Delivery(tonic::transport::Channel, Mutex<Vec<String>>);

#[tonic::async_trait]
impl history::history_service_server::HistoryService for Delivery {
    async fn get_mutable_state(
        &self, req: Request<history::GetMutableStateRequest>,
    ) -> Result<Response<history::GetMutableStateResponse>, Status> {
        let id = &req.get_ref().execution.as_ref().unwrap().workflow_id;
        lock(&self.1).push(format!("probe {id}"));
        history::history_service_client::HistoryServiceClient::new(self.0.clone())
            .get_mutable_state(req).await
    }

    async fn get_workflow_execution_history(
        &self, req: Request<history::GetWorkflowExecutionHistoryRequest>,
    ) -> Result<Response<history::GetWorkflowExecutionHistoryResponse>, Status> {
        let id = &req.get_ref().request.as_ref().unwrap().execution.as_ref().unwrap().workflow_id;
        lock(&self.1).push(format!("live {id}"));
        history::history_service_client::HistoryServiceClient::new(self.0.clone())
            .get_workflow_execution_history(req).await
    }
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn archive_delivery() {
    use temporal_namespace::archival::ArchivalMetadata;
    use temporal_persistence::archival::HistoryProvider;
    use temporal_proto::temporal::api::workflowservice::v1::workflow_service_server::WorkflowServiceServer;
    use tonic::transport::{Server, server::TcpIncoming};

    let config = testing::config(&[]);
    let registry = testing::Store::new(vec![testing::namespace(NAMESPACE, CURRENT)]).registry();
    let endpoint = format!("http://{}", std::env::var("HISTORY_ADDR").unwrap());
    let channel = tonic::transport::Endpoint::from_shared(endpoint).unwrap().connect().await.unwrap();
    let recorder = Arc::new(Delivery(channel, Mutex::default()));
    let mut archival = Default::default();
    assert!(!ArchivalMetadata::new(&config, &archival, &Default::default()).unwrap().history.is_read_enabled());
    archival.history.state = "enabled".into();
    archival.history.enable_read = true;
    let metadata = ArchivalMetadata::new(&config, &archival, &Default::default()).unwrap();
    assert!(metadata.history.is_read_enabled());
    let provider = HistoryProvider::register(&archival.history).unwrap();
    let base = new_handler(&config, registry, Arc::default(), Arc::default());
    let mut handler = Arc::try_unwrap(base).ok().unwrap().with_archive_reads(metadata.history, provider);
    handler.history = recorder.clone();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(Server::builder()
        .add_service(WorkflowServiceServer::new(handler))
        .serve_with_incoming(TcpIncoming::from(listener)));
    let output = tokio::task::spawn_blocking(move || {
        std::process::Command::new("timeout")
            .args(["20", "/tmp/cancel-client", &address.to_string(), NAMESPACE, "rust"])
            .output().unwrap()
    }).await.unwrap();
    server.abort();
    println!("{}", String::from_utf8_lossy(&output.stdout));
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    let attempts = lock(&recorder.1);
    println!("attempts {attempts:?}");
    assert_eq!(attempts.as_slice(), ["live skip", "probe cancel", "probe complete", "live complete"]);
}
