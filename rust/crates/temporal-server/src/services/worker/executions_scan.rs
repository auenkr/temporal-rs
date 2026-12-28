//! Explicit SQL key inventory only. This binding has no Admin or History repair client.
use super::{
    GLOBAL_NAMESPACE, Shared,
    schedule_invariants::{NAMESPACE, target},
};
use std::sync::Arc;
use temporal_dynamicconfig::keys;
use temporal_worker::{
    global::{Global, Scanner},
    scanner::executions::dry_run::{Inventory, Scan, check_config},
};

pub(super) fn bind(shared: &Shared, mut global: Global) -> Result<Global, String> {
    if std::env::var("TEMPORAL_WORKER_EXECUTIONS_DRY_RUN").as_deref() != Ok("1")
        || !keys::EXECUTIONS_SCANNER_ENABLED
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
    check_config(&shared.dynamic_config)?;
    let inventory = Inventory::parse(
        &std::env::var("TEMPORAL_WORKER_EXECUTIONS_KEYS").map_err(|e| e.to_string())?,
        p.num_history_shards,
    )?;
    let scan = Arc::new(Scan {
        inventory,
        namespace: NAMESPACE.into(),
        executions: shared
            .persistence
            .execution_manager()
            .map_err(|e| e.to_string())?,
        namespaces: shared.namespaces.clone(),
        metrics: shared.metrics.clone(),
        config: shared.dynamic_config.clone(),
    });
    global.bind_scanner(Scanner::Executions,move |ctx,_|{
        let scan=scan.clone();
        async move{scan.run(ctx,|f|tracing::info!(workflow=%f.key.workflow_id,run=%f.key.run_id,findings=?f.tags,would_delete=f.would_delete,"execution scanner dry run")).await}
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

    use temporal_dynamicconfig::{Collection, MemoryClient};
    use temporal_persistence::{PersistenceError, types::PageRequest};
    use temporal_workflow::{ActivityContext, ActivityInfo};
    #[tokio::test]
    #[ignore = "Actions-only disposable read-only PostgreSQL"]
    async fn paired() {
        let p = super::super::schedule_invariants::tests::fixture();
        target(&p, NAMESPACE).unwrap();

        let client = MemoryClient::new();
        let config = Collection::new(client.clone());
        assert!(check_config(&config).is_err());
        let _guard =
            client.override_setting(&keys::EXECUTION_SCANNER_HISTORY_EVENT_ID_VALIDATOR, false);
        check_config(&config).unwrap();
        let path = std::env::var("SCAN_ORACLE").unwrap();
        let raw = std::fs::read_to_string(format!("{path}.keys")).unwrap();
        assert!(Inventory::parse(&raw, 1).is_err());
        assert!(Inventory::parse(&raw.replace("execution-read-", "other-"), 2).is_err());
        assert!(
            Inventory::parse(
                &format!("[{},{}]", &raw[1..raw.len() - 1], &raw[1..raw.len() - 1]),
                2
            )
            .is_err()
        );
        assert!(Inventory::parse("[]", 2).is_err());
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

        let executions = factory.execution_manager().unwrap();
        assert!(matches!(
            executions
                .list_concrete_executions(
                    1,
                    &PageRequest {
                        page_size: 3,
                        next_page_token: vec![]
                    }
                )
                .await,
            Err(PersistenceError::Unimplemented(_))
        ));
        let scan = Scan {
            inventory: Inventory::parse(&raw, 2).unwrap(),
            namespace: NAMESPACE.into(),
            executions,
            namespaces,
            config,
            metrics,
        };
        for canceled in [true, false] {
            let (sender, mut receiver) = tokio::sync::watch::channel(None);
            let spec = Scanner::Executions.spec();
            let ctx = ActivityContext {
                cancel: Default::default(),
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
                    heartbeat_details: None,
                },
            };

            if canceled {
                ctx.cancel.cancel()
            }
            let report = Mutex::new(String::new());
            let outcome = scan
                .run(ctx, |f| {
                    let k = f.key;
                    report.lock().unwrap().push_str(&format!(
                        "{} {} {} {} {}\n",
                        k.shard_id,
                        k.workflow_id,
                        k.run_id,
                        f.would_delete,
                        f.tags.join(",")
                    ));
                })
                .await;
            let report = report.into_inner().unwrap();
            if canceled {
                assert!(outcome.unwrap_err().is_canceled());
                assert!(report.is_empty());
                continue;
            }
            outcome.unwrap();
            receiver.changed().await.unwrap();
            assert_eq!(report.lines().count(), 7);
            assert_eq!(report.matches(" true ").count(), 1);
            assert_eq!(report, std::fs::read_to_string(&path).unwrap());
            println!("{report}");
        }
        scan.namespaces.stop();
    }
}
