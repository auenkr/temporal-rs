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
        async move{scan.run(ctx,|f|tracing::info!(workflow=%f.key.workflow_id,run=%f.key.run_id,findings=?f.tags,would_delete=f.proposal.is_some(),"execution scanner dry run")).await}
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

    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use temporal_common::error::ServiceError;
    use temporal_dynamicconfig::{Collection, MemoryClient};
    use temporal_namespace::{Lookup, NamespacePage, NamespacePersistence, NamespaceRecord};
    use temporal_namespace_store::Namespaces;
    use temporal_persistence::{PersistenceError, types::PageRequest};
    use temporal_workflow::{ActivityContext, ActivityInfo};

    const ID: &str = "11111111-1111-4111-8111-111111111111";

    #[derive(Debug, Clone, Copy, PartialEq)]
    enum PolicyChange {
        Missing,
        Transient,
        Extended,
    }

    struct MetadataFault {
        sql: Namespaces,
        change: PolicyChange,
        recovered: AtomicBool,
        reads: AtomicUsize,
    }

    #[async_trait::async_trait]
    impl NamespacePersistence for MetadataFault {
        async fn get_namespace(&self, lookup: Lookup<'_>) -> Result<NamespaceRecord, ServiceError> {
            if let Lookup::Id(id) = lookup {
                assert_eq!(id, ID);
                self.reads.fetch_add(1, Ordering::SeqCst);
                if !self.recovered.load(Ordering::SeqCst) {
                    return match self.change {
                        PolicyChange::Missing => Err(ServiceError::namespace_not_found(id)),
                        PolicyChange::Transient => {
                            Err(ServiceError::unavailable("metadata outage"))
                        }
                        PolicyChange::Extended => {
                            let mut record = self.sql.get_namespace(lookup).await?;
                            record
                                .namespace
                                .config
                                .as_mut()
                                .unwrap()
                                .retention
                                .as_mut()
                                .unwrap()
                                .seconds = 20 * 86400;
                            record.notification_version += 1;
                            Ok(record)
                        }
                    };
                }
                let mut record = self.sql.get_namespace(lookup).await?;
                record.notification_version += 2;
                return Ok(record);
            }
            self.sql.get_namespace(lookup).await
        }

        async fn list_namespaces(&self, _: i32, _: Vec<u8>) -> Result<NamespacePage, ServiceError> {
            // Simulate eviction on full refresh without changing the SQL namespace.
            Ok(NamespacePage::default())
        }
    }

    async fn recovery(
        scan: &Scan,
        store: Arc<MetadataFault>,
        mut ctx: ActivityContext,
        oracle: &str,
        changed: &str,
    ) {
        let first = tokio::sync::Notify::new();
        for recovered in [false, true] {
            if recovered {
                store.recovered.store(true, Ordering::SeqCst);
                scan.namespaces.refresh_by_id(ID).await.unwrap();
                ctx.info.attempt += 1;
            }
            let rows = Mutex::new(String::new());
            let activity = scan.run(ctx.clone(), |finding| {
                let mut rows = rows.lock().unwrap();
                if rows.is_empty() {
                    assert!(scan.namespaces.cached(Lookup::Id(ID)).is_some());
                    first.notify_one();
                }
                if let Some(request) = &finding.proposal {
                    assert!(recovered);
                    assert_eq!(request.namespace, NAMESPACE);
                    assert_eq!(request.archetype, "workflow.workflow");
                    let execution = request.execution.as_ref().unwrap();
                    assert_eq!(execution.workflow_id, "execution-read-expired");
                    assert_eq!(execution.run_id, "22222222-2222-4222-8222-000000000003");
                }
                let key = finding.key;
                rows.push_str(&format!(
                    "{} {} {} {} {}\n",
                    key.shard_id,
                    key.workflow_id,
                    key.run_id,
                    finding.proposal.is_some(),
                    finding.tags.join(",")
                ));
            });
            let outcome = if recovered {
                activity.await
            } else {
                let evict = async {
                    first.notified().await;
                    scan.namespaces.start().await.unwrap();
                    scan.namespaces.stop();
                    assert!(scan.namespaces.cached(Lookup::Id(ID)).is_none());
                };
                let ((), result) = tokio::join!(biased; evict, activity);
                result
            };
            if store.change == PolicyChange::Transient && !recovered {
                let error = outcome.unwrap_err();
                assert_eq!(error.application_info().unwrap().r#type, "ScannerRead");
                assert!(error.is_retryable(&[]));
            } else {
                outcome.unwrap();
            }
            let reads = store.reads.load(Ordering::SeqCst) - usize::from(recovered);
            match store.change {
                // The second lookup can hit the one-second negative cache.
                PolicyChange::Missing => assert!((1..=2).contains(&reads)),
                PolicyChange::Transient => assert_eq!(reads, 2),
                PolicyChange::Extended => assert_eq!(reads, 1),
            }
            let rows = rows.into_inner().unwrap();
            if recovered {
                assert_eq!(rows, oracle);
            } else {
                assert_eq!(rows, changed);
            }
            println!(
                "policy={:?} recovered={recovered} rows=12 fault_phase_reads={reads}",
                store.change
            );
        }
    }
    #[tokio::test]
    #[ignore = "Actions-only disposable read-only PostgreSQL"]
    async fn paired() {
        let p = super::super::schedule_invariants::tests::fixture();
        target(&p, NAMESPACE).unwrap();

        let client = MemoryClient::new();
        let config = Collection::new(client.clone());
        assert!(
            keys::EXECUTION_SCANNER_HISTORY_EVENT_ID_VALIDATOR
                .get(&config)
                .get()
        );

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
        use temporal_persistence::types::{WorkflowKeyRequest, workflow_archetype_id};
        use temporal_worker::scanner::executions::dry_run::missing_first_batch;
        let mut stale = WorkflowKeyRequest {
            shard_id: 2,
            namespace_id: "11111111-1111-4111-8111-111111111111".into(),
            workflow_id: "execution-read-absent".into(),
            run_id: "22222222-2222-4222-8222-000000000008".into(),
            archetype_id: workflow_archetype_id(),
        };
        let state = scan
            .executions
            .get_workflow_execution(&stale)
            .await
            .unwrap()
            .state;
        let token = &state
            .execution_info
            .version_histories
            .as_ref()
            .unwrap()
            .histories[0]
            .branch_token;
        assert!(
            missing_first_batch(&scan.executions, &stale, token)
                .await
                .unwrap()
        );
        stale.run_id = "33333333-3333-4333-8333-333333333333".into();
        assert!(
            !missing_first_batch(&scan.executions, &stale, token)
                .await
                .unwrap()
        );
        for deep in [false, true] {
            let _guard =
                client.override_setting(&keys::EXECUTION_SCANNER_HISTORY_EVENT_ID_VALIDATOR, deep);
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
                    .run(ctx.clone(), |f| {
                        let k = f.key;
                        if let Some(request) = &f.proposal {
                            assert_eq!(request.namespace, NAMESPACE);
                            assert_eq!(request.archetype, "workflow.workflow");
                            let target = request.execution.as_ref().unwrap();
                            assert_eq!(target.workflow_id, k.workflow_id);
                            assert_eq!(target.run_id, k.run_id);
                        }
                        report.lock().unwrap().push_str(&format!(
                            "{} {} {} {} {}\n",
                            k.shard_id,
                            k.workflow_id,
                            k.run_id,
                            f.proposal.is_some(),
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
                assert_eq!(report.lines().count(), 12);
                assert_eq!(report.matches(" true ").count(), 1);
                let expected = if deep {
                    format!("{path}.deep")
                } else {
                    path.clone()
                };
                assert_eq!(report, std::fs::read_to_string(expected).unwrap());
                println!("deep={deep}\n{report}");
                if deep {
                    for change in [
                        PolicyChange::Missing,
                        PolicyChange::Transient,
                        PolicyChange::Extended,
                    ] {
                        let changed =
                            std::fs::read_to_string(format!("{path}.{change:?}")).unwrap();
                        assert_eq!(changed.lines().count(), 12);
                        assert!(!changed.contains(" true "));
                        let store = Arc::new(MetadataFault {
                            sql: Namespaces(metadata.clone()),
                            change,
                            recovered: AtomicBool::new(false),
                            reads: AtomicUsize::new(0),
                        });
                        let probe = Scan {
                            inventory: Inventory::parse(&raw, 2).unwrap(),
                            namespace: NAMESPACE.into(),
                            executions: scan.executions.clone(),
                            namespaces: temporal_namespace::Registry::new(
                                store.clone(),
                                "active",
                                keys::NAMESPACE_CACHE_REFRESH_INTERVAL.get(&scan.config),
                                keys::FORCE_SEARCH_ATTRIBUTES_CACHE_REFRESH_ON_READ
                                    .get(&scan.config),
                                &scan.metrics,
                            ),
                            config: scan.config.clone(),
                            metrics: scan.metrics.clone(),
                        };
                        tokio::time::timeout(
                            std::time::Duration::from_secs(90),
                            recovery(&probe, store, ctx.clone(), &report, &changed),
                        )
                        .await
                        .unwrap();
                    }
                }
            }
        }
        scan.namespaces.stop();
    }
}
