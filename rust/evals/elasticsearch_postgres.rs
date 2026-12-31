// Appended to the workflow task test module only in the Actions checkout.
impl Run {
    pub(super) async fn postgres_run(seed: bool) -> Self {
        use temporal_persistence::{sql::SqlFactory, store::DataStoreFactory};
        let sql = temporal_config::Sql {
            plugin_name: "postgres12".into(),
            database_name: "history_eval".into(),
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
        if seed {
            for id in ["wf", "peer"] {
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
        assert_eq!(tasks.len(), 2);
        let wf = tasks
            .iter()
            .find(|t| t.workflow_key.workflow_id == "wf")
            .unwrap();
        if seed {
            assert_eq!(run.execution.run_id, wf.workflow_key.run_id);
        } else {
            run.execution.run_id = wf.workflow_key.run_id.clone();
        }
        let ids: Vec<_> = tasks.iter().map(|t| t.task_id).collect();
        println!(
            "PostgreSQL seed={seed} range={} tasks={ids:?} run={}",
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
    pub(super) async fn complete_visibility(&self, tasks: &[&Task]) {
        for task in tasks {
            self.host
                .services
                .execution_manager
                .complete_history_task(&types::CompleteHistoryTaskRequest {
                    shard_id: SHARD,
                    task_category: Category::VISIBILITY,
                    task_key: Key::immediate(task.task_id),
                    best_effort: false,
                })
                .await
                .unwrap();
        }
        assert!(self.persisted(Category::VISIBILITY).await.is_empty());
    }
}
