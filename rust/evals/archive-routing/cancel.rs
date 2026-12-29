
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn archive_caller_cancel() {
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
    let mut archival = Default::default();
    assert!(!ArchivalMetadata::new(&config, &archival, &Default::default()).unwrap().history.is_read_enabled());
    archival.history.state = "enabled".into();
    archival.history.enable_read = true;
    let metadata = ArchivalMetadata::new(&config, &archival, &Default::default()).unwrap();
    assert!(metadata.history.is_read_enabled());
    let provider = HistoryProvider::register(&archival.history).unwrap();
    let base = new_handler(&config, registry, mock.clone(), Arc::default());
    let handler = Arc::try_unwrap(base).ok().unwrap().with_archive_reads(metadata.history, provider);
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
    let calls = lock(&mock.requests);
    assert_eq!(calls.state.len(), 2);
    let skips: Vec<_> = calls.get_history.iter()
        .map(|call| call.request.as_ref().unwrap().skip_archival).collect();
    let trace = std::fs::read_to_string(std::env::var_os("PROBE_TRACE").unwrap()).unwrap();
    println!("PROBES {trace:?} LIVE skip flags {skips:?}");
    assert_eq!(trace, "dropped\nready\n");
    assert_eq!(skips, [true, false]);
}

pub(super) async fn delayed_probe() {
    struct Probe(bool);
    impl Drop for Probe {
        fn drop(&mut self) {
            use std::io::Write;
            let mut log = std::fs::OpenOptions::new().create(true).append(true)
                .open(std::env::var_os("PROBE_TRACE").unwrap()).unwrap();
            writeln!(log, "{}", if self.0 { "ready" } else { "dropped" }).unwrap();
        }
    }
    let mut guard = Probe(false);
    std::fs::write(std::env::var_os("PROBE_STARTED").unwrap(), []).unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(1200)).await;
    guard.0 = true;
}
