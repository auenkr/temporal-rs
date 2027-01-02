//! Runs in temporal-server's startup integration suite on the disposable runner.
use super::*;
use prost::Message;
use std::{num::NonZeroUsize, path::PathBuf};
use temporal_dynamicconfig::{
    Collection, ConstrainedValue, Constraints, StaticClient, Value, Values,
};
use temporal_history::{
    engine::WorkflowApi,
    queues::convert,
    shard::ShardContext,
    tasks::{Category, Key, Task, serialization},
};
use temporal_persistence::{Stored, types::GetHistoryTasksRequest};
use temporal_persistence_visibility::{
    elasticsearch::{
        BulkFailure, BulkProcessor, BulkRequest, BulkResponse, BulkTransport, HttpBulkTransport,
        ProcessorConfig,
    },
    store::SearchAttributeSources,
};
use temporal_proto::temporal::{
    api::{
        command::v1::{
            Command, CompleteWorkflowExecutionCommandAttributes,
            UpsertWorkflowSearchAttributesCommandAttributes, command::Attributes,
        },
        common::v1::{SearchAttributes, WorkflowExecution},
        enums::v1::{CommandType, NamespaceState},
        taskqueue::v1::TaskQueue,
        workflowservice::v1 as frontend,
    },
    server::api::{historyservice::v1 as api, persistence::v1 as pb, token::v1::Task as Token},
};
use temporal_searchattribute::{
    encode_keyword,
    testing::{TestMapper, TestMapperProvider, TestProvider},
};
use temporal_server::services::history::{
    ElasticsearchVisibility, ShardController, build_with_elasticsearch,
    build_with_elasticsearch_secondary,
};
const NS: &str = "07f740a0-f6bb-4157-a30f-22063109b9e6";
const INDEX: &str = "temporal_visibility_v1_eval_history_rust";
const NODE: &str = "http://127.0.0.1:19200";
fn dir() -> PathBuf {
    PathBuf::from(std::env::var_os("NODE_RESULTS").unwrap())
}
struct Target {
    http: HttpBulkTransport,
    versions: Mutex<Vec<i64>>,
}
#[async_trait]
impl BulkTransport for Target {
    async fn submit(&self, batch: &[BulkRequest]) -> Result<BulkResponse, BulkFailure> {
        self.versions.lock().unwrap().extend(
            batch
                .iter()
                .filter(|r| {
                    std::env::var_os("ADMIN_MERGE").is_none()
                        || r.id.starts_with("wf~")
                        || r.id.starts_with("other~")
                        || r.id.starts_with("123~")
                })
                .map(|r| r.version),
        );
        let response = self.http.submit(batch).await;
        println!("Elasticsearch bulk {response:?}");
        response
    }

    async fn existing(&self, batch: &[BulkRequest]) -> Result<Vec<bool>, BulkFailure> {
        self.http.existing(batch).await
    }
}
struct Startup {
    controller: Mutex<Option<Arc<ShardController>>>,
    target: Arc<Target>,
}
#[async_trait]
impl Services for Startup {
    async fn build(&self, shared: &Shared) -> Result<Box<dyn Service>, String> {
        let mut shared = shared.clone();
        let mut values: std::collections::BTreeMap<_, _> = [
            ("system.secondaryvisibilitywritingmode", "dual"),
            ("history.shardfirstupdateinterval", "0s"),
            ("history.shardupdatemininterval", "0s"),
            ("history.visibilityprocessorupdateackinterval", "100ms"),
        ]
        .into_iter()
        .map(|(key, value)| {
            (
                key.to_string(),
                Arc::new(Values::from(vec![ConstrainedValue::new(
                    Constraints::default(),
                    Value::String(value.into()),
                )])),
            )
        })
        .collect();
        if std::env::var_os("MAPPING_DLQ").is_some() {
            values.insert(
                "history.taskdlqunexpectederrorattempts".to_string(),
                Arc::new(Values::from(vec![ConstrainedValue::new(
                    Constraints::default(),
                    Value::Int(2),
                )])),
            );
        }
        shared.dynamic_config = Collection::new(Arc::new(StaticClient::new(values)));
        let target = ElasticsearchVisibility {
            processor: BulkProcessor::new(
                ProcessorConfig {
                    workers: NonZeroUsize::MIN,
                    actions: NonZeroUsize::new(2),
                    bytes: None,
                    interval: Duration::from_millis(250),
                },
                self.target.clone(),
            ),
            http: self.target.http.clone(),
            ack_timeout: Duration::from_secs(10).into(),
            attributes: SearchAttributeSources {
                types: Arc::new(TestProvider::Sql),
                mappers: Arc::new(TestMapperProvider::new(TestMapper {
                    namespace: "local".into(),
                    with_custom_schedule_id: false,
                })),
            },
        };
        let secondary = temporal_config::elasticsearch::Config {
            indices: [("visibility".into(), INDEX.into())].into(),
            ..Default::default()
        };
        let (service, controller) = if std::env::var_os("SINGLE_HISTORY").is_some() {
            build_with_elasticsearch(&shared, target).await?
        } else {
            build_with_elasticsearch_secondary(&shared, &secondary, target).await?
        };
        *self.controller.lock().unwrap() = Some(controller);
        Ok(service)
    }
}
async fn pending(db: &ManagerFactory) -> Vec<Task> {
    let category = Category::VISIBILITY;
    db.execution_manager()
        .unwrap()
        .get_history_tasks(&GetHistoryTasksRequest {
            shard_id: 1,
            task_category: category,
            inclusive_min_task_key: Key::immediate(0),
            exclusive_max_task_key: Key::immediate(i64::MAX),
            batch_size: 100,
            next_page_token: vec![],
        })
        .await
        .unwrap()
        .tasks
        .into_iter()
        .map(|row| serialization::deserialize(category, &row.blob).unwrap())
        .collect()
}
async fn checkpoint(db: &ManagerFactory, min: i64) -> i64 {
    let store = db.shard_manager().unwrap();
    let (range, high) = eventually("automatic visibility checkpoint", async || {
        let info = store.get_or_create_shard(1, None).await.unwrap();
        let state = info.queue_states.get(&Category::VISIBILITY.id)?;
        let high = convert::key_from_proto(state.exclusive_reader_high_watermark.as_ref()).task_id;
        (high > min && pending(db).await.is_empty()).then_some((info.range_id, high))
    })
    .await;
    println!("durable visibility checkpoint range={range} high={high} tasks=[]");
    high
}
async fn mutate(
    api: &WorkflowApi,
    execution: &WorkflowExecution,
    info: &pb::WorkflowExecutionInfo,
    close: bool,
) {
    let task = Box::pin(
        api.record_workflow_task_started(api::RecordWorkflowTaskStartedRequest {
            namespace_id: NS.into(),
            workflow_execution: Some(execution.clone()),
            scheduled_event_id: info.workflow_task_scheduled_event_id,
            stamp: info.workflow_task_stamp,
            request_id: format!("poll-{close}"),
            poll_request: Some(frontend::PollWorkflowTaskQueueRequest {
                identity: "worker".into(),
                task_queue: Some(TaskQueue {
                    name: "task-queue".into(),
                    kind: 1,
                    ..Default::default()
                }),
                ..Default::default()
            }),
            ..Default::default()
        }),
    )
    .await
    .unwrap();
    let token = Token {
        namespace_id: NS.into(),
        workflow_id: execution.workflow_id.clone(),
        run_id: execution.run_id.clone(),
        scheduled_event_id: task.scheduled_event_id,
        started_event_id: task.started_event_id,
        started_time: task.started_time,
        attempt: task.attempt,
        clock: task.clock,
        version: task.version,
        ..Default::default()
    };
    let (kind, attrs) = if close {
        (
            CommandType::CompleteWorkflowExecution,
            Attributes::CompleteWorkflowExecutionCommandAttributes(
                CompleteWorkflowExecutionCommandAttributes::default(),
            ),
        )
    } else {
        (
            CommandType::UpsertWorkflowSearchAttributes,
            Attributes::UpsertWorkflowSearchAttributesCommandAttributes(
                UpsertWorkflowSearchAttributesCommandAttributes {
                    search_attributes: Some(SearchAttributes {
                        indexed_fields: [("AliasForKeyword01".into(), encode_keyword("blue"))]
                            .into(),
                    }),
                },
            ),
        )
    };
    Box::pin(api.respond_workflow_task_completed(
        token,
        api::RespondWorkflowTaskCompletedRequest {
            namespace_id: NS.into(),
            complete_request: Some(frontend::RespondWorkflowTaskCompletedRequest {
                commands: vec![Command {
                    command_type: kind as i32,
                    attributes: Some(attrs),
                    ..Default::default()
                }],
                force_create_new_workflow_task: !close,
                ..Default::default()
            }),
            ..Default::default()
        },
    ))
    .await
    .unwrap();
}
async fn lifecycle(
    api: &WorkflowApi,
    db: &ManagerFactory,
    starts: &[Task],
    client: &reqwest::Client,
) {
    let start = starts
        .iter()
        .find(|t| t.workflow_key.workflow_id == "wf")
        .unwrap();
    let execution = WorkflowExecution {
        workflow_id: "wf".into(),
        run_id: start.workflow_key.run_id.clone(),
    };
    let mut version = start.task_id;
    for stage in ["start", "upsert", "close"] {
        let url = format!("{NODE}/{INDEX}/_doc/wf~{}", execution.run_id);
        let (data, read) = eventually(stage, async || {
            let data = client
                .get(&url)
                .send()
                .await
                .unwrap()
                .bytes()
                .await
                .unwrap();
            let read: serde_json::Value = serde_json::from_slice(&data).unwrap();
            let id = read["_version"].as_i64()?;
            (if stage == "start" {
                id == version
            } else {
                id > version
            })
            .then_some((data, read))
        })
        .await;
        version = read["_version"].as_i64().unwrap();
        checkpoint(db, version).await;
        let state = Box::pin(
            api.describe_mutable_state(api::DescribeMutableStateRequest {
                namespace_id: NS.into(),
                execution: Some(execution.clone()),
                skip_force_reload: true,
                ..Default::default()
            }),
        )
        .await
        .unwrap()
        .database_mutable_state
        .unwrap();
        let dir = dir();
        std::fs::write(dir.join(format!("{stage}.pb")), state.encode_to_vec()).unwrap();
        std::fs::write(dir.join(format!("{stage}.json")), data).unwrap();
        std::fs::write(dir.join(format!("{stage}.task")), version.to_string()).unwrap();
        client
            .post(format!("{NODE}/{INDEX}/_refresh"))
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap();
        let pending = dir.join(format!("{stage}.pending"));
        std::fs::write(&pending, &execution.run_id).unwrap();
        std::fs::rename(pending, dir.join(format!("{stage}.ready"))).unwrap();
        eventually("Frontend verification", async || {
            dir.join(format!("{stage}.verified")).exists().then_some(())
        })
        .await;
        if stage != "close" {
            Box::pin(mutate(
                api,
                &execution,
                state.execution_info.as_ref().unwrap(),
                stage == "upsert",
            ))
            .await;
        }
    }
}
async fn service(settled: bool, outage: bool) {
    assert_eq!(std::env::var("GITHUB_ACTIONS").unwrap(), "true");
    let mapping = std::env::var_os("MAPPING_REJECT").is_some();
    let dlq = std::env::var_os("MAPPING_DLQ").is_some();
    let single = std::env::var_os("SINGLE_HISTORY").is_some();
    let redrive = std::env::var_os("REDRIVE_TASK");
    let handoff = std::env::var("HANDOFF_DB").ok();
    let database = handoff.as_deref().unwrap_or(match (single, dlq) {
        (true, true) => "single_rust_dlq",
        (true, false) => "single_rust",
        (false, true) => "mapping_dlq",
        (false, false) => "history_eval",
    });
    let partial = database.starts_with("partial_");
    let mut cfg = config(database);
    temporal_common::log::init(&cfg.log).unwrap();
    // PostgreSQL stores the membership port in a signed SMALLINT.
    let history = cfg.services.get_mut("history").unwrap();
    history.rpc.grpc_port = 17234;
    history.rpc.membership_port = 16934;
    if handoff.is_some() {
        history.rpc.grpc_port = 7234;
        history.rpc.membership_port = 6934;
        for (name, port) in [("frontend", 7233), ("matching", 7235), ("worker", 7239)] {
            let rpc = &mut cfg.services.get_mut(name).unwrap().rpc;
            rpc.grpc_port = port;
            rpc.membership_port = port - 300;
        }
        cfg.cluster_metadata
            .as_mut()
            .unwrap()
            .cluster_information
            .get_mut(CLUSTER)
            .unwrap()
            .rpc_address = "127.0.0.1:7233".into();
    }
    cfg.persistence.num_history_shards = 1;
    cfg.persistence.data_stores.get_mut("db").unwrap().sql = Some(Sql {
        plugin_name: "postgres12".into(),
        database_name: database.into(),
        user: "postgres".into(),
        password: "disposable".into(),
        connect_addr: "127.0.0.1:5432".into(),
        connect_protocol: "tcp".into(),
        max_conns: 16,
        max_idle_conns: 8,
        ..Default::default()
    });
    cfg.persistence.visibility_store = "primary".into();
    let mut primary = cfg.persistence.data_stores["db"].clone();
    primary.sql.as_mut().unwrap().database_name = "visibility_eval".into();
    cfg.persistence
        .data_stores
        .insert("primary".into(), primary);
    if single {
        cfg.persistence.data_stores.insert(
            "primary".into(),
            DataStore {
                elasticsearch: Some(temporal_config::elasticsearch::Config {
                    indices: [(
                        "visibility".into(),
                        format!(
                            "temporal_visibility_v1_eval_{}",
                            handoff.as_deref().unwrap_or("single_rust")
                        ),
                    )]
                    .into(),
                    ..Default::default()
                }),
                ..Default::default()
            },
        );
    }
    let db = managers(&cfg).await;
    let starts = pending(&db).await;
    let saved = db
        .shard_manager()
        .unwrap()
        .get_or_create_shard(1, None)
        .await
        .unwrap();
    let old = saved
        .queue_states
        .get(&Category::VISIBILITY.id)
        .map(|s| convert::key_from_proto(s.exclusive_reader_high_watermark.as_ref()).task_id);
    if !settled && redrive.is_none() {
        assert_eq!(
            starts.len(),
            if partial {
                3
            } else if outage || mapping {
                2
            } else {
                1
            }
        );
        println!(
            "PostgreSQL tasks={:?}",
            starts.iter().map(|t| t.task_id).collect::<Vec<_>>()
        );
        if database == "partial_seed" || (outage && std::env::var_os("BOTH_STORES_DOWN").is_some())
        {
            db.metadata_manager()
                .unwrap()
                .create_namespace(
                    &Stored::new(pb::NamespaceDetail {
                        info: Some(pb::NamespaceInfo {
                            id: NS.into(),
                            name: "local".into(),
                            state: NamespaceState::Registered as i32,
                            ..Default::default()
                        }),
                        config: Some(pb::NamespaceConfig {
                            retention: Some(temporal_common::timestamp::to_proto_duration(
                                temporal_common::go::Duration::HOUR,
                            )),
                            ..Default::default()
                        }),
                        replication_config: Some(pb::NamespaceReplicationConfig {
                            active_cluster_name: CLUSTER.into(),
                            clusters: vec![CLUSTER.into()],
                            ..Default::default()
                        }),
                        ..Default::default()
                    }),
                    false,
                )
                .await
                .unwrap();
        }
    } else {
        assert!(starts.is_empty());
        assert!(old.is_some());
    }
    if database == "partial_seed" {
        // Leave all three starts untouched for the first owner of each clone.
        return;
    }
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(10))
        .build()
        .unwrap();
    let target = Arc::new(Target {
        http: HttpBulkTransport::new(
            client.clone(),
            (if single {
                "http://127.0.0.1:19201"
            } else {
                NODE
            })
            .parse()
            .unwrap(),
            true,
        ),
        versions: Mutex::default(),
    });
    let services = Arc::new(Startup {
        controller: Mutex::default(),
        target: target.clone(),
    });
    let (stop, stopped) = oneshot::channel();
    let mut server = tokio::spawn({
        let services = services.clone();
        async move {
            run_until(cfg, &[ServiceName::History], true, &*services, async {
                stopped.await.unwrap()
            })
            .await
        }
    });
    let controller = tokio::select! {result=&mut server=>panic!("History startup: {result:?}"),controller=eventually("History service",async ||services.controller.lock().unwrap().clone())=>controller};
    tokio::time::timeout(
        Duration::from_secs(30),
        controller.initial_shards_acquired(),
    )
    .await
    .unwrap()
    .unwrap();
    let shard = controller.shard(1).unwrap();
    assert!(shard.range_id() > saved.range_id);
    if let Some(id) = redrive {
        assert!(target.versions.lock().unwrap().is_empty());
        let status = tokio::task::spawn_blocking(move || {
            std::process::Command::new(
                std::path::PathBuf::from(std::env::var_os("RUNNER_TEMP").unwrap())
                    .join("visibility-redrive"),
            )
            .arg(id)
            .arg(std::env::var("REDRIVE_RUN").unwrap())
            .status()
            .unwrap()
        })
        .await
        .unwrap();
        assert!(status.success());
        let expected = if std::env::var_os("LOSE_ADD").is_some()
            && std::env::var("PARTIAL_START").as_deref() == Ok("1")
        {
            if std::env::var_os("REMOVE_FIELD").is_some() {
                4
            } else if std::env::var_os("LIVE_UPSERT").is_some() {
                3
            } else {
                2
            }
        } else {
            1
        };
        let version = eventually("redriven visibility submission", async || {
            let versions = target.versions.lock().unwrap();
            (versions.len() >= expected).then(|| *versions.iter().max().unwrap())
        })
        .await;
        checkpoint(&db, version).await;
        assert_eq!(target.versions.lock().unwrap().len(), expected);
    } else if mapping {
        let bad = starts
            .iter()
            .find(|t| t.workflow_key.workflow_id == "wf")
            .unwrap();
        let good = starts
            .iter()
            .find(|t| t.workflow_key.workflow_id == "123")
            .unwrap();
        eventually(
            "mapping rejection and independent peer acknowledgement",
            async || {
                let info = db
                    .shard_manager()
                    .unwrap()
                    .get_or_create_shard(1, None)
                    .await
                    .unwrap();
                let state = info.queue_states.get(&Category::VISIBILITY.id)?;
                let versions = target.versions.lock().unwrap();
                (versions.iter().filter(|&&id| id == bad.task_id).count() >= 2
                    && convert::is_task_acked(good, state).unwrap()
                    && !convert::is_task_acked(bad, state).unwrap())
                .then_some(())
            },
        )
        .await;
        assert_eq!(
            target
                .versions
                .lock()
                .unwrap()
                .iter()
                .filter(|&&id| id == good.task_id)
                .count(),
            1
        );
        println!(
            "mapping peer acked={} rejected pending={}",
            good.task_id, bad.task_id
        );
    } else if dlq && !settled {
        checkpoint(&db, starts.iter().map(|t| t.task_id).max().unwrap()).await;
        let versions = target.versions.lock().unwrap();
        for task in &starts {
            assert_eq!(
                versions.iter().filter(|&&id| id == task.task_id).count(),
                if task.workflow_key.workflow_id == "123" {
                    1
                } else {
                    2
                }
            );
        }
        println!("mapping DLQ checkpoint after two attempts");
    } else if outage {
        eventually("secondary retry", async || {
            let versions = target.versions.lock().unwrap();
            starts
                .iter()
                .all(|t| versions.iter().filter(|&&v| v == t.task_id).count() >= 2)
                .then_some(())
        })
        .await;
        assert_eq!(pending(&db).await.len(), starts.len());
    } else if let Some(old) = old.filter(|_| settled) {
        let high = checkpoint(&db, old).await;
        println!("settled visibility restored={old} advanced={high} deliveries=0");
    } else if single {
        checkpoint(&db, starts[0].task_id).await;
        assert_eq!(*target.versions.lock().unwrap(), vec![starts[0].task_id]);
    } else {
        let engine = shard.engine().await.unwrap();
        Box::pin(lifecycle(
            engine.workflows().unwrap(),
            &db,
            &starts,
            &client,
        ))
        .await;
    }
    stop.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(45), server)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(controller.shard_ids().is_empty());
    assert!(!shard.is_valid());
    if outage {
        assert_eq!(pending(&db).await.len(), starts.len());
        println!("secondary unavailable, all tasks retained after retry and shutdown");
        return;
    }
    let versions = target.versions.lock().unwrap();
    if settled {
        assert!(versions.is_empty());
    } else if !mapping && !dlq && !single {
        assert_eq!(versions.len(), 3);
        assert_eq!(versions[0], starts[0].task_id);
        assert!(versions.windows(2).all(|w| w[0] < w[1]));
    }
    println!("History service stopped cleanly, bulk versions {versions:?}");
}
#[tokio::test(flavor = "multi_thread")]
async fn recover() {
    service(false, false).await;
}
#[tokio::test(flavor = "multi_thread")]
async fn settled() {
    service(true, false).await;
}
#[tokio::test(flavor = "multi_thread")]
async fn unavailable() {
    service(false, true).await;
}
#[tokio::test(flavor = "multi_thread")]
async fn prepare_partial_namespace() {
    assert_eq!(std::env::var("HANDOFF_DB").unwrap(), "partial_seed");
    service(false, false).await;
}
