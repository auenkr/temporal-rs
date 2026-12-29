use super::*;
use base64::{Engine, engine::general_purpose::STANDARD};
use temporal_worker::{delete_namespace::executions::NEXT_PAGE, global::VisibilityPages};

#[async_trait]
impl VisibilityPages for Reader {
    async fn next_token(
        &self,
        id: &str,
        name: &str,
        query: &str,
        size: i64,
        token: Option<&[u8]>,
    ) -> Result<Vec<u8>, ServiceError> {
        self.0.lock().unwrap().push(json!([
            id,
            name,
            query,
            size,
            token.map(|b| STANDARD.encode(b))
        ]));
        match self.1 {
            0 => Ok(vec![0, 255, 128]),
            1 => Ok(vec![1, 0]),
            2 | 3 => Ok(vec![]),
            4 => Err(ServiceError::unavailable("offline")),
            5 => Err(ServiceError::not_found("missing")),
            _ => panic!("out of scope list"),
        }
    }
}

#[tokio::test]
async fn registered_pages() {
    let mut rows = Vec::new();
    for (i, (id, ns, size, token)) in [
        (ID, NS, 1, None),
        (ID, NS, 2, Some("AP+A")),
        (ID, NS, 3, Some("AQA=")),
        (ID, NS, 1000, Some("")),
        (ID, NS, 7, None),
        (ID, NS, 9, Some("/w==")),
        ("wrong", NS, 1, None),
        (ID, "temporal-system", 1, None),
        (ID, NS, 1, Some("!")),
    ]
    .into_iter()
    .enumerate()
    {
        let pages = Arc::new(Reader(Mutex::default(), i));
        let mut registry = Registry::new();
        let reader = ReclaimVisibility::new(NS, ID, Arc::new(Reader::default()))
            .unwrap()
            .with_pages(pages.clone())
            .unwrap();
        assert!(reader.clone().with_pages(pages.clone()).is_err());
        reader.register(&mut registry);
        registry.workflow("ValidatedSequence", move |ctx, _| async move {
            let arg = value::json(
                &json!({"Namespace":ns,"NamespaceID":id,"PageSize":size,"NextPageToken":token}),
            );
            let options = LocalActivityOptions {
                start_to_close: Duration::from_secs(30),
                retry_policy: Some(RetryPolicy {
                    maximum_attempts: 1,
                    ..Default::default()
                }),
                ..Default::default()
            };
            Ok(ctx
                .execute_local_activity(options, NEXT_PAGE, [arg])
                .get()
                .await?)
        });
        let (mut task, _, _) = first_task();
        let mut run = Run::new(Arc::new(registry), Default::default());
        let Some(Completion::Task(request)) = run.process(&mut task, &Offline).await.unwrap()
        else {
            panic!("no completion")
        };
        assert_eq!(request.commands.len(), 2);
        let Some(Command::RecordMarkerCommandAttributes(marker)) = &request.commands[0].attributes
        else {
            panic!("missing marker")
        };
        assert_eq!(marker.marker_name, "LocalActivity");
        let data: Value = value::from_json(value::first(marker.details.get("data"))).unwrap();
        assert_eq!(data["ActivityType"], NEXT_PAGE);
        let calls = std::mem::take(&mut *pages.0.lock().unwrap());
        assert_eq!(calls.len(), usize::from(i < 6));
        if i < 4 {
            assert!(marker.failure.is_none());
            let Some(Command::CompleteWorkflowExecutionCommandAttributes(end)) =
                &request.commands[1].attributes
            else {
                panic!("no success")
            };
            let result = &marker.details["result"];
            assert_eq!(end.result.as_ref(), Some(result));
            assert_eq!(result.payloads.len(), 1);
            let payload = &result.payloads[0];
            assert_eq!(&payload.metadata["encoding"][..], b"binary/plain");
            let hex: String = payload.data.iter().map(|b| format!("{b:02x}")).collect();
            rows.push(json!([NEXT_PAGE, calls, hex, "", false, ""]));
        } else {
            assert!(matches!(
                &request.commands[1].attributes,
                Some(Command::FailWorkflowExecutionCommandAttributes(_))
            ));
            let f = marker.failure.as_ref().unwrap();
            let Some(FailureInfo::ApplicationFailureInfo(app)) = &f.failure_info else {
                panic!("expected application error")
            };
            assert_eq!(app.non_retryable, i >= 6);
            if i < 6 {
                rows.push(json!([
                    NEXT_PAGE,
                    calls,
                    "",
                    app.r#type,
                    app.non_retryable,
                    f.message
                ]));
            }
        }
    }
    assert_eq!(rows.len(), 6);
    if let Some(dir) = std::env::var_os("PAGE_RESULTS") {
        std::fs::write(
            std::path::PathBuf::from(dir).join("rust.json"),
            serde_json::to_vec(&rows).unwrap(),
        )
        .unwrap();
    }
}
