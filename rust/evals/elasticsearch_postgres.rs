// Appended to the workflow task test module only in the Actions checkout.
impl Run {
    pub(super) async fn postgres_run() -> Self {
        use temporal_persistence::{sql::SqlFactory, store::DataStoreFactory};
        let partial = std::env::var_os("PARTIAL_SEED").is_some();
        let sql = temporal_config::Sql {
            plugin_name: "postgres12".into(),
            database_name: if partial {
                "partial_seed"
            } else {
                "history_eval"
            }
            .into(),
            user: "postgres".into(),
            password: "disposable".into(),
            connect_addr: "127.0.0.1:5432".into(),
            connect_protocol: "tcp".into(),
            max_conns: 6,
            max_idle_conns: 4,
            ..Default::default()
        };
        let db = SqlFactory::new(&sql, ACTIVE).await.unwrap();
        // Reuse the host's test clock, namespaces and engine notifications only.
        let host = Host::with(FakeStore::new(), |services| {
            services.config.shard_update_min_tasks_completed = Property::fixed(1);
            services.config.shard_update_min_interval = Property::fixed(Duration::ZERO);
            services.config.shard_first_update_interval = Property::fixed(Duration::ZERO);
            let calls = Calls::new(RetryPolicy::NEVER, None);
            services.shard_manager =
                ShardManager::new(db.new_shard_store().unwrap(), calls.clone());
            services.execution_manager = ExecutionManager::new(
                db.new_execution_store().unwrap(),
                calls,
                ExecutionOptions::default(),
            );
        })
        .await;
        let shard: Arc<dyn ShardContext> = host.shard().await;
        let api = WorkflowApi::new(
            &shard,
            Cache::new(SHARD, 8, Duration::HOUR),
            Collection::new(Arc::new(temporal_dynamicconfig::StaticClient::default())),
            |_| Default::default(),
        );
        let mut run = Self {
            host,
            _shard: shard,
            api,
            execution: WorkflowExecution {
                workflow_id: "wf".into(),
                run_id: String::new(),
            },
            polls: 0,
        };
        {
            for id in ["123", "wf", "other"]
                .into_iter()
                .take(if partial { 3 } else { 2 })
            {
                let started = Box::pin(run.api.start_workflow_execution(
                    api::StartWorkflowExecutionRequest {
                        namespace_id: LOCAL_NS.into(),
                        attempt: 1,
                        start_request: Some(frontend::StartWorkflowExecutionRequest {
                            workflow_id: id.into(),
                            request_id: format!("{id}-start"),
                            task_queue: Some(queue()),
                            workflow_type: Some(WorkflowType {
                                name: "type".into(),
                            }),
                            ..Default::default()
                        }),
                        ..Default::default()
                    },
                ))
                .await
                .unwrap();
                if id == "wf" {
                    run.execution.run_id = started.run_id;
                }
            }
        }
        let tasks = run.persisted(Category::VISIBILITY).await;
        assert_eq!(tasks.len(), if partial { 3 } else { 2 });
        if partial {
            let rows = tasks
                .iter()
                .map(|t| {
                    format!(
                        "{}~{} {}\n",
                        t.workflow_key.workflow_id, t.workflow_key.run_id, t.task_id
                    )
                })
                .collect::<String>();
            std::fs::write(
                std::path::PathBuf::from(std::env::var_os("NODE_RESULTS").unwrap())
                    .join("partial.ids"),
                rows,
            )
            .unwrap();
        }
        let wf = tasks
            .iter()
            .find(|t| t.workflow_key.workflow_id == "wf")
            .unwrap();
        {
            assert_eq!(run.execution.run_id, wf.workflow_key.run_id);
        }
        let ids: Vec<_> = tasks.iter().map(|t| t.task_id).collect();
        println!(
            "PostgreSQL seed=true range={} tasks={ids:?} run={}",
            run._shard.range_id(),
            run.execution.run_id
        );
        run
    }
    pub(super) async fn persisted(&self, category: Category) -> Vec<Task> {
        let rows = self
            ._shard
            .get_history_tasks(types::GetHistoryTasksRequest {
                shard_id: SHARD,
                task_category: category,
                inclusive_min_task_key: Key::immediate(0),
                exclusive_max_task_key: Key::immediate(i64::MAX),
                batch_size: 100,
                next_page_token: vec![],
            })
            .await
            .unwrap();
        assert!(rows.next_page_token.is_empty());
        rows.tasks
            .into_iter()
            .map(|row| crate::tasks::serialization::deserialize(category, &row.blob).unwrap())
            .collect()
    }
}
