// Included in dual::tests in the isolated Actions checkout.
#[tokio::test]
async fn joined_write_errors() {
    for primary_first in [true, false] {
        for primary_permanent in [false, true] {
            for secondary_permanent in [false, true] {
                let m = managers("dual", false, false);
                let failure = |store: &str, permanent: bool| {
                    if permanent {
                        PersistenceError::InvalidArgument(format!("{store} invalid"))
                    } else {
                        PersistenceError::Unavailable(format!("{store} unavailable"))
                    }
                };
                let sql = failure("sql", primary_permanent);
                let es = failure("es", secondary_permanent);
                m.primary.fail_with(sql.clone());
                m.secondary.fail_with(es.clone());
                let ready = tokio::sync::Notify::new();
                let request = DeleteWorkflowExecutionRequest::default();
                let err = m
                    .dual
                    .write(|store| {
                        let first = (store.read_store_name("ns") == "primary") == primary_first;
                        let ready = &ready;
                        let request = &request;
                        Box::pin(async move {
                            if !first {
                                ready.notified().await;
                            }
                            let result = store.delete_workflow_execution(request).await;
                            if first {
                                ready.notify_one();
                            }
                            result
                        })
                    })
                    .await
                    .unwrap_err();
                assert_eq!(
                    err,
                    PersistenceError::Joined {
                        primary: Box::new(sql),
                        secondary: Box::new(es),
                    }
                );
                assert_eq!((m.primary.calls(), m.secondary.calls()), (1, 1));
                println!("dual-case {primary_first} {:?}", err.to_string());
            }
        }
    }
}
