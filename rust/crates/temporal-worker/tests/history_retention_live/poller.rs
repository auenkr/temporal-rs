use super::*;
use chrono::Utc;
use std::sync::Arc;
use temporal_common::{
    error::{ErrorKind, ServiceError},
    go::Duration,
    metrics::Handler,
    timestamp::to_proto_timestamp,
};
use temporal_config::Sql;
use temporal_dynamicconfig::{Collection, MemoryClient, Property, keys};
use temporal_namespace::{Lookup, NamespacePage, NamespacePersistence, NamespaceRecord};
use temporal_namespace_store::Namespaces;
use temporal_persistence::{
    manager::{Calls, ExecutionManager, MetadataManager, RetryPolicy},
    sql::SqlFactory,
    store::DataStoreFactory,
};
use temporal_proto::temporal::server::api::historyservice::v1::{
    DescribeMutableStateRequest, history_service_client::HistoryServiceClient,
    history_service_server::HistoryService,
};
use temporal_worker::scanner::{self, history};
use temporal_workflow::{Registry, worker};
use tokio_util::sync::CancellationToken;

const INVENTORY: &str = "temporal_history_inventory_eval";

struct Metadata {
    store: Namespaces,
    id: String,
    reads: Mutex<Vec<bool>>,
}

#[tonic::async_trait]
impl NamespacePersistence for Metadata {
    async fn get_namespace(&self, lookup: Lookup<'_>) -> Result<NamespaceRecord, ServiceError> {
        assert_eq!(lookup, Lookup::Id(&self.id));
        let result = self.store.get_namespace(lookup).await;
        if let Err(err) = &result {
            assert!(matches!(err.kind(), ErrorKind::NamespaceNotFound(_)));
        }
        self.reads.lock().unwrap().push(result.is_ok());
        result
    }

    async fn list_namespaces(&self, _: i32, _: Vec<u8>) -> Result<NamespacePage, ServiceError> {
        panic!("expected read-through by namespace ID")
    }
}

struct History {
    id: String,
    target: String,
    persisted: Option<i64>,
    reads: Mutex<Vec<(String, bool)>>,
}

#[tonic::async_trait]
impl HistoryService for History {
    async fn describe_mutable_state(
        &self,
        request: Request<DescribeMutableStateRequest>,
    ) -> Result<Response<DescribeMutableStateResponse>, Status> {
        assert_eq!(request.get_ref().namespace_id, self.id);
        let run = request.get_ref().execution.as_ref().unwrap().run_id.clone();
        let address = Target::Host("127.0.0.1:7234".into());
        let connection = Connection::new(address, Options::default()).unwrap();
        let result = HistoryServiceClient::new(connection)
            .describe_mutable_state(request)
            .await;
        let observed = (run.clone(), result.is_ok());
        self.reads.lock().unwrap().push(observed);
        let mut response = result?;
        if run == self.target {
            let state = response.get_mut().database_mutable_state.as_mut().unwrap();
            assert_eq!(state.execution_state.as_ref().unwrap().run_id, run);
            let info = state.execution_info.as_mut().unwrap();
            if let Some(expected) = self.persisted {
                let updated = from_proto_timestamp(info.last_update_time.as_ref());
                assert_eq!(updated.timestamp_nanos_opt(), Some(expected));
                assert!(Utc::now() - updated > TimeDelta::hours(26));
                println!("verified persisted age run={run} updated={updated}");
            } else {
                info.last_update_time = Some(to_proto_timestamp(Utc::now() - TimeDelta::hours(27)));
            }
        }
        Ok(response)
    }
}

async fn database(name: &str) -> SqlFactory {
    assert!(matches!(name, INVENTORY | "temporal_scanner_eval"));
    let sql = Sql {
        plugin_name: "postgres12".into(),
        database_name: name.into(),
        user: env::var("SQL_USER").unwrap(),
        password: env::var("SQL_PASSWORD").unwrap(),
        connect_addr: "127.0.0.1:5432".into(),
        connect_protocol: "tcp".into(),
        max_conns: 4,
        max_idle_conns: 4,
        ..Default::default()
    };
    SqlFactory::new(&sql, "active").await.unwrap()
}

pub(super) async fn run(admin: SeedOnly, namespace: String, target: String) {
    let pass = env::var("PASS").unwrap().parse::<u8>().unwrap();
    assert!((1..=3).contains(&pass));
    let id = env::var("FIXTURE_ID").unwrap();
    uuid::Uuid::parse_str(&id).unwrap();
    let inventory = database(INVENTORY).await;
    let primary = database("temporal_scanner_eval").await;
    let source = if pass == 1 { &inventory } else { &primary };
    let metadata = Arc::new(Metadata {
        store: Namespaces(MetadataManager::new(
            source.new_metadata_store().unwrap(),
            Calls::new(RetryPolicy::NEVER, None),
            "active".into(),
        )),
        id: id.clone(),
        reads: Mutex::default(),
    });
    let namespaces = temporal_namespace::Registry::new(
        metadata.clone(),
        "active",
        Property::fixed(Duration::HOUR),
        Property::fixed(false),
        &Handler::noop(),
    );
    let persisted = env::var("SEEDED_UPDATE_NS")
        .ok()
        .map(|s| s.parse().unwrap());
    let seeded = env::var("RETENTION_PERSISTED").as_deref() == Ok("1");
    assert_eq!(persisted.is_some(), seeded);
    let history = Arc::new(History {
        id,
        target: target.clone(),
        persisted,
        reads: Mutex::default(),
    });
    let branches = history::PersistentBranches {
        executions: ExecutionManager::new(
            inventory.new_execution_store().unwrap(),
            Calls::new(RetryPolicy::NEVER, None),
            Default::default(),
        ),
        history: history.clone(),
    };
    let admin = Arc::new(admin);
    let settings = MemoryClient::new();
    let key = &keys::EXECUTION_DATA_DURATION_BUFFER;
    let _buffer = settings.override_setting(key, Duration::from_hours(2));
    let _verify = settings.override_setting(&keys::HISTORY_SCANNER_VERIFY_RETENTION, true);
    let age = &keys::HISTORY_SCANNER_DATA_MIN_AGE;
    let _age = settings.override_setting(age, Duration::from_hours(48));
    let _qps = settings.override_setting(&keys::SCANNER_PERSISTENCE_MAX_QPS, 20);
    let config = Collection::new(settings);
    let branches = branches
        .configured(
            namespaces,
            Some((namespace.clone(), admin.clone())),
            config.clone(),
        )
        .unwrap();
    let mut registry = Registry::new();
    history::register_configured(&mut registry, branches, 4.try_into().unwrap(), &config);
    registry.run_activities_as(scanner::activity_caller());
    let identity = format!("retention-poller-{pass}");
    let mut options = scanner::worker_config(&namespace, &identity, &config);
    options.task_queue = history::TASK_QUEUE.into();
    let address = Target::Host("127.0.0.1:7233".into());
    let frontend = worker::Frontend::new(Connection::new(address, Options::default()).unwrap());
    let stop = CancellationToken::new();
    let registry = Arc::new(registry);
    let task = tokio::spawn(worker::run(frontend, options, registry, stop.clone()));
    let path = PathBuf::from(env::var("SEEDS").unwrap()).join(format!("done-{pass}"));
    while !path.exists() && !task.is_finished() {
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    stop.cancel();
    task.await.unwrap().unwrap();
    assert_eq!(*metadata.reads.lock().unwrap(), [pass != 1]);
    let reads = history.reads.lock().unwrap();
    assert_eq!(reads.len(), 3);
    assert!(reads.contains(&(target, pass != 3)));
    let missing = reads.iter().filter(|(_, ok)| !ok).count();
    assert_eq!(missing, usize::from(pass == 3));
    let reply = admin.response.lock().unwrap();
    assert_eq!(reply.is_some(), pass == 2);
    if let Some(reply) = reply.as_ref() {
        assert!(reply.warnings.is_empty());
    }
    println!("verified retention poller pass={pass} reads={reads:?} admin={reply:?}");
}
