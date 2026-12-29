//! Isolated build-ID dry run. No Matching client is supplied.
use super::schedule_invariants::{NAMESPACE, store, target};
use super::*;
use temporal_common::error::ServiceError;
use temporal_persistence_visibility_manager::{CountWorkflowExecutionsRequest, VisibilityManager};
use temporal_worker::{
    global::{Global, Scanner},
    scanner::build_id::{Scan, WorkflowCounter},
};

struct Visibility(Arc<dyn VisibilityManager>);
#[async_trait]
impl WorkflowCounter for Visibility {
    async fn count_workflows(
        &self,
        id: &str,
        name: &str,
        query: &str,
    ) -> Result<i64, ServiceError> {
        self.0
            .count_workflow_executions(&CountWorkflowExecutionsRequest {
                namespace_id: id.into(),
                namespace: name.into(),
                query: query.into(),
            })
            .await
            .map(|r| r.count)
            .map_err(ServiceError::from)
    }
}

pub(super) async fn bind(shared: &Shared, mut global: Global) -> Result<Global, String> {
    if std::env::var("TEMPORAL_WORKER_BUILD_ID_DRY_RUN").as_deref() != Ok("1")
        || !keys::BUILD_ID_SCAVENGER_ENABLED
            .get(&shared.dynamic_config)
            .get()
    {
        return Ok(global);
    }
    let p = &shared.config.persistence;
    target(
        p,
        &std::env::var(GLOBAL_NAMESPACE).map_err(|e| e.to_string())?,
    )?;
    let visibility = store(
        p,
        &shared.dynamic_config,
        shared.namespaces.clone(),
        shared.metrics.clone(),
    )
    .await?;
    let scan = Arc::new(Scan {
        metadata: shared
            .persistence
            .metadata_manager()
            .map_err(|e| e.to_string())?,
        tasks: shared
            .persistence
            .task_manager()
            .map_err(|e| e.to_string())?,
        namespaces: shared.namespaces.clone(),
        cluster: shared.cluster.current_cluster_name().into(),
        namespace: NAMESPACE.into(),
        config: shared.dynamic_config.clone(),
        visibility: Arc::new(Visibility(visibility)),
    });
    global.bind_scanner(Scanner::BuildId, move |ctx, input| {
        let scan = scan.clone();
        async move {
            let input = input.ok_or_else(|| {
                temporal_workflow::Error::application("missing build ID input", "TypeError", true)
            })?;
            scan.run(ctx, input, |proposal| {
                tracing::info!(?proposal, "build ID dry run only")
            })
            .await
        }
    })?;
    Ok(global)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;
    use temporal_common::metrics::Handler;
    use temporal_persistence::{
        manager::{Calls, ExecutionOptions, ManagerFactory, RetryPolicy},
        sql::SqlFactory,
    };
    use temporal_worker::scanner::family::BuildIdInput;
    use temporal_workflow::{ActivityContext, ActivityInfo, value};

    struct Trace(Visibility, Mutex<Vec<String>>);
    #[async_trait]
    impl WorkflowCounter for Trace {
        async fn count_workflows(
            &self,
            id: &str,
            name: &str,
            query: &str,
        ) -> Result<i64, ServiceError> {
            let n = self.0.count_workflows(id, name, query).await?;
            self.1.lock().unwrap().push(format!("{query} {n}"));
            Ok(n)
        }
    }

    #[tokio::test]
    #[ignore = "Actions-only disposable read-only PostgreSQL"]
    async fn paired() {
        let p = super::super::schedule_invariants::tests::fixture();
        target(&p, NAMESPACE).unwrap();
        let config = Collection::noop();
        assert!(!keys::BUILD_ID_SCAVENGER_ENABLED.get(&config).get());
        let metrics = Handler::noop();
        let sql = p.data_stores["default"].sql.as_ref().unwrap();
        let stores = Arc::new(SqlFactory::new(sql, "active").await.unwrap());
        let factory = ManagerFactory::new(
            stores,
            "active",
            Calls::new(RetryPolicy::NEVER, None),
            ExecutionOptions::default(),
            metrics.clone(),
        );
        let metadata = factory.metadata_manager().unwrap();
        let namespaces = temporal_namespace::Registry::new(
            Arc::new(temporal_namespace_store::Namespaces(metadata.clone())),
            "active",
            keys::NAMESPACE_CACHE_REFRESH_INTERVAL.get(&config),
            keys::FORCE_SEARCH_ATTRIBUTES_CACHE_REFRESH_ON_READ.get(&config),
            &metrics,
        );
        namespaces.start().await.unwrap();
        let trace = Arc::new(Trace(
            Visibility(
                store(&p, &config, namespaces.clone(), metrics)
                    .await
                    .unwrap(),
            ),
            Mutex::default(),
        ));
        let scan = Scan {
            metadata,
            tasks: factory.task_manager().unwrap(),
            namespaces,
            cluster: "active".into(),
            namespace: NAMESPACE.into(),
            config,
            visibility: trace.clone(),
        };
        let mut report = String::new();
        for mode in ["normal", "ignore", "resume", "corrupt", "cancel"] {
            let (sender, receiver) = tokio::sync::watch::channel(None);
            let cancel = CancellationToken::new();
            if mode == "cancel" {
                cancel.cancel()
            }
            let details = match mode {
                "resume" => Some(value::single(value::json(
                    &serde_json::json!({"TaskQueueNextPageToken":"eyJMYXN0VGFza1F1ZXVlTmFtZSI6ImEifQ=="}),
                ))),
                "corrupt" => Some(value::single(value::json(
                    &serde_json::json!({"NamespaceNextPageToken":"!"}),
                ))),
                _ => None,
            };
            let spec = Scanner::BuildId.spec();
            let ctx = ActivityContext {
                cancel,
                heartbeat: Some(sender),
                info: ActivityInfo {
                    activity_id: "5".into(),
                    activity_type: spec.activity.into(),
                    attempt: 1,
                    namespace: NAMESPACE.into(),
                    task_queue: spec.queue.into(),
                    workflow_type: spec.workflow.into(),
                    workflow_execution: Default::default(),
                    scheduled_time: Default::default(),
                    started_time: Default::default(),
                    deadline: Default::default(),
                    heartbeat_timeout: temporal_workflow::Duration::from_secs(30),
                    is_local: false,
                    heartbeat_details: details,
                },
            };
            let proposals = Mutex::new(Vec::new());
            let outcome = scan
                .run(
                    ctx,
                    BuildIdInput {
                        namespace_list_page_size: 1,
                        task_queue_list_page_size: 1,
                        ignore_retention_time: mode == "ignore",
                    },
                    |item| proposals.lock().unwrap().push(item),
                )
                .await;
            let proposals = proposals.into_inner().unwrap();
            if mode == "cancel" || mode == "corrupt" {
                let error = outcome.unwrap_err();
                assert_eq!(error.is_canceled(), mode == "cancel");
                assert!(proposals.is_empty() && trace.1.lock().unwrap().is_empty());
                continue;
            }
            outcome.unwrap();
            assert!(receiver.borrow().is_some());
            assert_eq!(proposals.len(), 1);
            let proposal = &proposals[0];
            let expected = if mode == "ignore" {
                "unused,former-default,young,old"
            } else {
                "unused,former-default,old"
            };
            assert_eq!(proposal.build_ids.join(","), expected);
            for query in trace.1.lock().unwrap().drain(..) {
                report.push_str(&format!("{mode} {query}\n"))
            }
            report.push_str(&format!(
                "{mode} {} {} {} {expected}\n",
                proposal.namespace_id, proposal.task_queue, proposal.known_user_data_version
            ));
        }
        assert_eq!(
            report,
            std::fs::read_to_string(std::env::var("SCAN_ORACLE").unwrap()).unwrap()
        );
        println!("{report}");
        scan.namespaces.stop();
        trace.0.0.close().await;
    }
}
