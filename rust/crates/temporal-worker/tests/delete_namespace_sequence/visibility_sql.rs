use super::*;
#[path = "ensure_sql.rs"]
mod ensure;
use base64::{Engine, engine::general_purpose::STANDARD};
use temporal_common::{go::Duration as GoDuration, metrics::Handler};
use temporal_config::{DataStore, Persistence, Sql};
use temporal_dynamicconfig::Property;
use temporal_persistence_visibility::{
    ManagerConfig, ManagerParams, new_manager,
    query::ChasmMapper,
    store::{ChasmRegistry, Namespaces, SearchAttributeSources},
};
use temporal_persistence_visibility_manager::{
    CountWorkflowExecutionsRequest, ListWorkflowExecutionsRequest, VisibilityManager,
};
use temporal_proto::temporal::api::common::v1::Payload;
use temporal_searchattribute::{NoopMapper, SystemProvider, testing::TestMapperProvider};
use temporal_worker::{delete_namespace::executions::NEXT_PAGE, global::VisibilityPages};

struct NoLookups;
#[async_trait]
impl Namespaces for NoLookups {
    async fn id(&self, _: &str) -> Result<String, ServiceError> {
        panic!("unexpected admin lookup")
    }
    async fn name(&self, _: &str) -> Result<String, ServiceError> {
        panic!("unexpected admin lookup")
    }
}
impl ChasmRegistry for NoLookups {
    fn mapper(&self, _: u32) -> Option<Arc<dyn ChasmMapper>> {
        panic!("unexpected CHASM lookup")
    }
}

async fn manager() -> Arc<dyn VisibilityManager> {
    let mut persistence = Persistence {
        visibility_store: "vis".into(),
        ..Default::default()
    };
    persistence.data_stores.insert(
        "vis".into(),
        DataStore {
            sql: Some(Sql {
                plugin_name: "postgres12".into(),
                connect_addr: "127.0.0.1:5432".into(),
                connect_protocol: "tcp".into(),
                database_name: "reclaim_visibility_eval".into(),
                user: "reclaim_reader".into(),
                password: "reader".into(),
                max_conns: 3,
                max_idle_conns: 1,
                ..Default::default()
            }),
            ..Default::default()
        },
    );
    let params = ManagerParams {
        attributes: SearchAttributeSources {
            types: Arc::new(SystemProvider),
            mappers: Arc::new(TestMapperProvider::new(NoopMapper)),
        },
        namespaces: Arc::new(NoLookups),
        chasm: Arc::new(NoLookups),
        custom_store: None,
        metrics: Handler::noop(),
    };
    let config = ManagerConfig {
        max_read_qps: Property::fixed(1000),
        max_write_qps: Property::fixed(1000),
        operator_rps_ratio: Property::fixed(0.2),
        slow_query_threshold: Property::fixed(GoDuration::from_secs(1)),
        read_from_secondary: Property::fixed(false),
        shadow_read: Property::fixed(false),
        secondary_writing_mode: Property::fixed("off".into()),
    };
    new_manager(&persistence, &params, &config).await.unwrap()
}

struct Reads(Arc<dyn VisibilityManager>, Mutex<Option<Vec<String>>>);
#[async_trait]
impl WorkflowCounter for Reads {
    async fn count_workflows(
        &self,
        id: &str,
        name: &str,
        query: &str,
    ) -> Result<i64, ServiceError> {
        Ok(self
            .0
            .count_workflow_executions(&CountWorkflowExecutionsRequest {
                namespace_id: id.into(),
                namespace: name.into(),
                query: query.into(),
            })
            .await?
            .count)
    }
}
#[async_trait]
impl VisibilityPages for Reads {
    async fn next_token(
        &self,
        id: &str,
        name: &str,
        query: &str,
        size: i64,
        token: Option<&[u8]>,
    ) -> Result<Vec<u8>, ServiceError> {
        let result = self
            .0
            .list_workflow_executions(&ListWorkflowExecutionsRequest {
                namespace_id: id.into(),
                namespace: name.into(),
                query: query.into(),
                page_size: size.try_into().unwrap(),
                next_page_token: token.unwrap_or_default().to_vec(),
            })
            .await?;
        let ids = result
            .executions
            .into_iter()
            .map(|e| e.execution.unwrap().run_id)
            .collect();
        assert!(self.1.lock().unwrap().replace(ids).is_none());
        Ok(result.next_page_token)
    }
}

async fn invoke(
    reader: &Arc<Reads>,
    ns: &str,
    id: &str,
    name: &'static str,
    args: Vec<Payload>,
) -> Payload {
    let mut registry = Registry::new();
    ReclaimVisibility::new(ns, id, reader.clone())
        .unwrap()
        .with_pages(reader.clone())
        .unwrap()
        .register(&mut registry);
    registry.workflow("ValidatedSequence", move |ctx, _| {
        let args = args.clone();
        async move {
            let options = LocalActivityOptions {
                start_to_close: Duration::from_secs(30),
                retry_policy: Some(RetryPolicy {
                    maximum_attempts: 1,
                    ..Default::default()
                }),
                ..Default::default()
            };
            Ok(ctx
                .execute_local_activity(options, name, args)
                .get()
                .await?)
        }
    });
    let (mut task, _, _) = first_task();
    let mut run = Run::new(Arc::new(registry), Default::default());
    let Some(Completion::Task(request)) = run.process(&mut task, &Offline).await.unwrap() else {
        panic!("no completion")
    };
    assert_eq!(request.commands.len(), 2);
    let Some(Command::RecordMarkerCommandAttributes(marker)) = &request.commands[0].attributes
    else {
        panic!("no marker")
    };
    assert_eq!(marker.marker_name, "LocalActivity");
    assert!(marker.failure.is_none(), "{:?}", marker.failure);
    let data: Value = value::from_json(value::first(marker.details.get("data"))).unwrap();
    assert_eq!(data["ActivityType"], name);
    let Some(Command::CompleteWorkflowExecutionCommandAttributes(end)) =
        &request.commands[1].attributes
    else {
        panic!("no success")
    };
    let result = &marker.details["result"];
    assert_eq!(end.result.as_ref(), Some(result));
    assert_eq!(result.payloads.len(), 1);
    result.payloads[0].clone()
}

async fn page(reader: &Arc<Reads>, ns: &str, id: &str, size: i32, input: &str) -> Value {
    let arg = value::json(
        &json!({"Namespace":ns,"NamespaceID":id,"PageSize":size,"NextPageToken":STANDARD.encode(input)}),
    );
    let token = invoke(reader, ns, id, NEXT_PAGE, vec![arg]).await;
    assert_eq!(&token.metadata["encoding"][..], b"binary/plain");
    let ids = reader.1.lock().unwrap().take().unwrap();
    json!({"Input":input,"IDs":ids,"Output":std::str::from_utf8(&token.data).unwrap()})
}

#[tokio::test]
#[ignore = "disposable Actions PostgreSQL and pinned Go tokens"]
async fn postgres() {
    assert_eq!(std::env::var("GITHUB_ACTIONS").unwrap(), "true");
    let dir = std::path::PathBuf::from(std::env::var_os("RESULTS").unwrap());
    let go: Vec<Value> =
        serde_json::from_slice(&std::fs::read(dir.join("go.json")).unwrap()).unwrap();
    assert_eq!(go.len(), 3);
    let reader = Arc::new(Reads(manager().await, Mutex::default()));
    let mut scans = Vec::new();
    let mut resumed = 0;
    for (i, size) in [2, 4, 3].into_iter().enumerate() {
        let (ns, id) = if size == 3 {
            (
                "evals-reclaim-empty",
                "22222222-2222-4222-8222-222222222222",
            )
        } else {
            ("evals-reclaim-full", "11111111-1111-4111-8111-111111111111")
        };
        let result = invoke(
            &reader,
            ns,
            id,
            COUNT,
            vec![value::json(id), value::json(ns)],
        )
        .await;
        let count: i64 = value::from_json(Some(&result)).unwrap();
        assert_eq!(count, if size == 3 { 0 } else { 6 });
        let mut pages = Vec::new();
        let mut input = String::new();
        loop {
            assert!(pages.len() < 5);
            let p = page(&reader, ns, id, size, &input).await;
            input = p["Output"].as_str().unwrap().into();
            pages.push(p);
            if input.is_empty() {
                break;
            }
        }
        scans.push(json!({"Namespace":ns,"ID":id,"Size":size,"Count":count,"Pages":pages}));
        for expected in go[i]["Pages"].as_array().unwrap().iter().skip(1) {
            let token = expected["Input"].as_str().unwrap();
            assert!(!token.is_empty());
            assert_eq!(&page(&reader, ns, id, size, token).await, expected);
            resumed += 1;
        }
    }
    assert_eq!(resumed, 4);
    std::fs::write(dir.join("rust.json"), serde_json::to_vec(&scans).unwrap()).unwrap();
}
