
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn archive_caller_deadline() {
    use temporal_namespace::archival::ArchivalMetadata;
    use temporal_persistence::archival::HistoryProvider;
    use temporal_proto::temporal::api::workflowservice::v1::workflow_service_server::WorkflowServiceServer;
    use tonic::transport::{Server, server::TcpIncoming};

    let config = testing::config(&[]);
    let registry = testing::Store::new(vec![testing::namespace(NAMESPACE, CURRENT)]).registry();
    let mock = Arc::new(History::default());
    for _ in 0..4 {
        mock.answers.push("get_workflow_execution_history", Ok(history::GetWorkflowExecutionHistoryResponse {
            response: Some(GetWorkflowExecutionHistoryResponse {
                history: Some(Events {
                    events: vec![HistoryEvent { event_id: 7, ..Default::default() }],
                }),
                next_page_token: "live-next".into(),
                ..Default::default()
            }),
            ..Default::default()
        }));
    }
    let metadata = ArchivalMetadata::new(&config, &Default::default(), &Default::default()).unwrap();
    assert!(!metadata.history.is_read_enabled());
    let provider = HistoryProvider::register(&Default::default()).unwrap();
    let base = new_handler(&config, registry, mock.clone(), Arc::default());
    let handler = Arc::try_unwrap(base).ok().unwrap().with_archive_reads(metadata.history, provider);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(Server::builder()
        .add_service(WorkflowServiceServer::new(handler))
        .serve_with_incoming(TcpIncoming::from(listener)));
    let output = tokio::task::spawn_blocking(move || {
        std::process::Command::new("timeout")
            .args(["20", "/tmp/deadline-client", &address.to_string(), NAMESPACE, "rust"])
            .output().unwrap()
    }).await.unwrap();
    server.abort();
    println!("{}", String::from_utf8_lossy(&output.stdout));
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    let calls = lock(&mock.requests);
    assert!(calls.state.is_empty());
    let skips: Vec<_> = calls.get_history.iter()
        .map(|call| call.request.as_ref().unwrap().skip_archival).collect();
    assert_eq!(skips, [true, true, false, false]);
}
