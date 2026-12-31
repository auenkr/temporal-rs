//! Installed as a child of shard::tests::queues only in the disposable CI checkout.
use super::super::workflow_tasks::{Run, command, queue};
use super::*;
use crate::queues::QueuedTask;
use crate::tasks::TaskState;
use prost::Message as _;
use std::{num::NonZeroUsize, path::PathBuf};
use temporal_common::metrics::Handler;
use temporal_persistence_visibility::{
    Manager, ManagerConfig, ManagerParams,
    elasticsearch::{
        BulkProcessor, BulkRequest, BulkResponse, BulkTransport, HttpBulkTransport,
        ProcessorConfig, WriteStore,
    },
    query::ChasmMapper,
    store::{ChasmRegistry, SearchAttributeSources},
};
use temporal_persistence_visibility_manager::VisibilityManager;
use temporal_proto::temporal::api::{
    command::v1::{UpsertWorkflowSearchAttributesCommandAttributes, command::Attributes},
    common::v1::{SearchAttributes, WorkflowType},
    enums::v1::CommandType,
    workflowservice::v1 as frontend,
};
use temporal_proto::temporal::server::api::historyservice::v1 as api;
use temporal_searchattribute::{
    encode_keyword,
    testing::{TestMapper, TestMapperProvider, TestProvider},
};
use tokio::sync::RwLock;

const INDEX: &str = "temporal_visibility_v1_eval_history_rust";
const NODE: &str = "http://127.0.0.1:19200";

struct NoChasm;
impl ChasmRegistry for NoChasm {
    fn mapper(&self, _: u32) -> Option<Arc<dyn ChasmMapper>> {
        None
    }
}

struct InjectOnce {
    http: HttpBulkTransport,
    batches: Mutex<Vec<Vec<i64>>>,
}

#[async_trait]
impl BulkTransport for InjectOnce {
    async fn submit(&self, batch: &[BulkRequest]) -> Option<BulkResponse> {
        let first = {
            let mut batches = lock(&self.batches);
            batches.push(batch.iter().map(|r| r.version).collect());
            batches.len() == 1
        };
        if first {
            assert_eq!(batch.len(), 2);
            let mut bad = batch.to_vec();
            let victim = bad.iter_mut().find(|r| r.id.starts_with("wf~")).unwrap();
            victim
                .document
                .as_mut()
                .unwrap()
                .insert("HistoryLength".into(), serde_json::json!("not-a-long"));
            return self.http.submit(&bad).await;
        }
        self.http.submit(batch).await
    }
}

struct VisibilityExecutor {
    run: RwLock<Run>,
    manager: Manager,
    attempts: Mutex<Vec<(i64, i64, bool)>>,
}

#[async_trait]
impl Executor for VisibilityExecutor {
    async fn execute(&self, executable: &dyn Executable) -> ExecuteResponse {
        let task = executable.task();
        let result = self
            .run
            .read()
            .await
            .api
            .process_visibility(task, &self.manager)
            .await
            .map_err(history_queues::TaskError::from);
        if let Err(e) = &result {
            assert_eq!(e.service().unwrap().code(), tonic::Code::Unavailable, "{e}");
            assert!(e.to_string().contains("visibility task received NACK"));
        }
        lock(&self.attempts).push((task.task_id, executable.attempt(), result.is_ok()));
        ExecuteResponse {
            metric_tags: vec![],
            executed_as_active: true,
            result,
        }
    }
}

async fn snapshot(run: &Run, stage: &str, task: &Task, client: &reqwest::Client) {
    let state = run
        .describe(true, &run.execution.run_id)
        .await
        .unwrap()
        .database_mutable_state
        .unwrap();
    let dir = PathBuf::from(std::env::var_os("NODE_RESULTS").unwrap());
    std::fs::write(dir.join(format!("{stage}.pb")), state.encode_to_vec()).unwrap();
    let url = format!("{NODE}/{INDEX}/_doc/wf~{}", run.execution.run_id);
    let data = client
        .get(url)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .bytes()
        .await
        .unwrap();
    let read: serde_json::Value = serde_json::from_slice(&data).unwrap();
    assert_eq!(read["_version"], task.task_id);
    assert_eq!(read["_source"]["WorkflowId"], "wf");
    if stage == "close" {
        assert_eq!(read["_source"]["ExecutionStatus"], "Completed");
    } else {
        assert_eq!(read["_source"]["ExecutionStatus"], "Running");
    }
    if stage != "start" {
        assert_eq!(read["_source"]["Keyword01"], "blue");
    }
    std::fs::write(dir.join(format!("{stage}.json")), data).unwrap();
    std::fs::write(dir.join(format!("{stage}.task")), task.task_id.to_string()).unwrap();
    // An ACK does not make an Elasticsearch write searchable. Refresh only in this fixture.
    client
        .post(format!("{NODE}/{INDEX}/_refresh"))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    let pending = dir.join(format!("{stage}.pending"));
    std::fs::write(&pending, &run.execution.run_id).unwrap();
    std::fs::rename(pending, dir.join(format!("{stage}.ready"))).unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(45), async {
        while !dir.join(format!("{stage}.verified")).exists() {
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("Frontend did not verify History stage");
}

async fn submit(
    workers: &FifoScheduler<dyn Executable>,
    ctx: &Arc<QueueContext>,
    tasks: Vec<Task>,
) {
    let mut queued = Vec::new();
    for task in tasks {
        let item = QueuedTask::new(ctx.clone(), task, 0);
        workers.submit(item.clone()).await;
        queued.push(item);
    }
    tokio::time::timeout(
        std::time::Duration::from_secs(30),
        eventually("visibility ACK", || {
            queued.iter().all(|item| item.state() == TaskState::Acked)
        }),
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn elasticsearch_history_path() {
    let mut run = Run::start(None).await;
    let translator = temporal_validation::search_attributes::testing::translator(TestMapper {
        namespace: "local".into(),
        with_custom_schedule_id: false,
    });
    let search = crate::engine::HistorySearchAttributes::new(
        &Collection::noop(),
        translator,
        Handler::noop(),
    );
    run.api = run.api.with_search_attributes(Arc::new(search));
    Box::pin(
        run.api
            .start_workflow_execution(api::StartWorkflowExecutionRequest {
                namespace_id: LOCAL_NS.into(),
                attempt: 1,
                start_request: Some(frontend::StartWorkflowExecutionRequest {
                    workflow_id: "peer".into(),
                    request_id: "peer-start".into(),
                    task_queue: Some(queue()),
                    workflow_type: Some(WorkflowType {
                        name: "type".into(),
                    }),
                    ..Default::default()
                }),
                ..Default::default()
            }),
    )
    .await
    .unwrap();
    let client = reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(std::time::Duration::from_secs(10))
        .build()
        .unwrap();
    let transport = Arc::new(InjectOnce {
        http: HttpBulkTransport::new(client.clone(), NODE.parse().unwrap(), true),
        batches: Mutex::default(),
    });
    let processor = BulkProcessor::new(
        ProcessorConfig {
            workers: NonZeroUsize::MIN,
            actions: NonZeroUsize::new(2),
            bytes: None,
            interval: std::time::Duration::from_secs(1),
        },
        transport.clone(),
    );
    let attributes = SearchAttributeSources {
        types: Arc::new(TestProvider::Elasticsearch),
        mappers: Arc::new(TestMapperProvider::new(TestMapper::default())),
    };
    let store = WriteStore::start(
        INDEX.into(),
        attributes.types.clone(),
        processor,
        Duration::from_secs(15),
    )
    .await;
    let services = run.host.services.clone();
    let params = ManagerParams {
        attributes,
        namespaces: services.namespaces.clone(),
        chasm: Arc::new(NoChasm),
        custom_store: None,
        metrics: Handler::noop(),
    };
    let config = ManagerConfig {
        max_read_qps: Property::fixed(1000),
        max_write_qps: Property::fixed(1000),
        operator_rps_ratio: Property::fixed(0.2),
        slow_query_threshold: Property::fixed(Duration::from_secs(10)),
        read_from_secondary: Property::fixed(false),
        shadow_read: Property::fixed(false),
        secondary_writing_mode: Property::fixed("off".to_owned()),
    };
    let starts = run.host.store.tasks(Category::VISIBILITY);
    assert_eq!(starts.len(), 2);
    assert!(
        starts
            .iter()
            .all(|t| matches!(t.kind, TaskKind::StartVisibility { .. }))
    );
    let start = starts
        .iter()
        .find(|t| t.workflow_key.workflow_id == "wf")
        .unwrap()
        .clone();
    let peer = starts
        .iter()
        .find(|t| t.workflow_key.workflow_id == "peer")
        .unwrap()
        .clone();
    let executor = Arc::new(VisibilityExecutor {
        run: RwLock::new(run),
        manager: Manager::new(Arc::new(store), &params, &config),
        attempts: Mutex::default(),
    });
    let workers = Arc::new(FifoScheduler::<dyn Executable>::new(8, Property::fixed(2)));
    workers.start();
    let ctx = queue_context(&services, executor.clone(), workers.clone()).await;
    submit(&workers, &ctx, starts).await;
    {
        let mut attempts = lock(&executor.attempts).clone();
        attempts.sort();
        let mut expected = vec![
            (start.task_id, 1, false),
            (start.task_id, 2, true),
            (peer.task_id, 1, true),
        ];
        expected.sort();
        assert_eq!(attempts, expected);
        let batches = lock(&transport.batches);
        assert_eq!(batches.len(), 2);
        assert_eq!(batches[1], [start.task_id]);
        println!("History retry attempts {attempts:?}, bulk versions {batches:?}");
    }
    let peer_url = format!("{NODE}/{INDEX}/_doc/peer~{}", peer.workflow_key.run_id);
    let peer_data = client
        .get(peer_url)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .bytes()
        .await
        .unwrap();
    let peer_doc: serde_json::Value = serde_json::from_slice(&peer_data).unwrap();
    assert_eq!(peer_doc["_version"], peer.task_id);
    let upsert = {
        let mut run = executor.run.write().await;
        snapshot(&run, "start", &start, &client).await;
        let (_, token) = run.poll().await;
        let attr = UpsertWorkflowSearchAttributesCommandAttributes {
            search_attributes: Some(SearchAttributes {
                indexed_fields: [("AliasForKeyword01".to_owned(), encode_keyword("blue"))].into(),
            }),
        };
        run.complete(
            &token,
            frontend::RespondWorkflowTaskCompletedRequest {
                commands: vec![command(
                    CommandType::UpsertWorkflowSearchAttributes,
                    Attributes::UpsertWorkflowSearchAttributesCommandAttributes(attr),
                )],
                force_create_new_workflow_task: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();
        run.host
            .store
            .tasks(Category::VISIBILITY)
            .into_iter()
            .find(|t| matches!(t.kind, TaskKind::UpsertVisibility))
            .unwrap()
    };
    submit(&workers, &ctx, vec![upsert.clone()]).await;
    let close = {
        let mut run = executor.run.write().await;
        snapshot(&run, "upsert", &upsert, &client).await;
        run.host.time.advance(Duration::from_secs(3));
        run.close().await;
        run.host
            .store
            .tasks(Category::VISIBILITY)
            .into_iter()
            .find(|t| matches!(t.kind, TaskKind::CloseVisibility { .. }))
            .unwrap()
    };
    submit(&workers, &ctx, vec![close.clone()]).await;
    let run = executor.run.read().await;
    snapshot(&run, "close", &close, &client).await;
    assert_eq!(lock(&executor.attempts).len(), 5);
    assert_eq!(lock(&transport.batches).len(), 4);
    workers.stop().await;
    executor.manager.close().await;
}
