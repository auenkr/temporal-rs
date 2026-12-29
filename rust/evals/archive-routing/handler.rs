
#[tokio::test]
async fn disabled_archive_routing() {
    use temporal_namespace::archival::ArchivalMetadata;
    use temporal_persistence::archival::HistoryProvider;
    for skip in [false, true] {
        for (probe, status) in [None, Some(Status::not_found("probe")),
            Some(Status::unavailable("probe")), Some(Status::deadline_exceeded("probe"))]
            .into_iter().enumerate()
        {
            for (live, error) in [None, Some(Status::not_found("live")), Some(Status::unavailable("live"))]
                .into_iter().enumerate()
            {
                let config = testing::config(&[]);
                let registry = testing::Store::new(vec![testing::namespace(NAMESPACE, CURRENT)]).registry();
                let mock = Arc::new(History::default());
                if let Some(err) = status.clone() {
                    mock.answers.push::<history::GetMutableStateResponse>("get_mutable_state", Err(err));
                }
                let reply = GetWorkflowExecutionHistoryResponse {
                    history: Some(Events {
                        events: vec![HistoryEvent { event_id: 7, ..Default::default() }],
                    }),
                    next_page_token: "live-next".into(),
                    ..Default::default()
                };
                let answer = match error.clone() {
                    Some(err) => Err(err),
                    None => Ok(history::GetWorkflowExecutionHistoryResponse {
                        response: Some(reply.clone()), ..Default::default()
                    }),
                };
                mock.answers.push("get_workflow_execution_history", answer);
                let metadata = ArchivalMetadata::new(&config, &Default::default(), &Default::default()).unwrap();
                assert!(!metadata.history.is_read_enabled());
                let provider = HistoryProvider::register(&Default::default()).unwrap();
                let base = new_handler(&config, registry, mock.clone(), Arc::default());
                let handler: Arc<dyn WorkflowService> = Arc::new(Arc::try_unwrap(base).ok().unwrap()
                    .with_archive_reads(metadata.history, provider));
                let mut req = request(10);
                req.skip_archival = skip;
                let got = handler.get_workflow_execution_history(Request::new(req.clone())).await;
                if let Some(err) = error {
                    let actual = got.unwrap_err();
                    assert_eq!(actual.code(), err.code());
                    assert_eq!(actual.message(), err.message());
                } else {
                    assert_eq!(got.unwrap().into_inner(), reply);
                }
                let calls = lock(&mock.requests);
                assert!(calls.state.is_empty());
                assert_eq!(calls.get_history.len(), 1);
                let forwarded = calls.get_history[0].request.as_ref().unwrap();
                assert_eq!(forwarded.execution, req.execution);
                assert_eq!(forwarded.skip_archival, skip);
                println!("ROUTE skip={skip} probe={probe} live={live}");
            }
        }
    }
}
