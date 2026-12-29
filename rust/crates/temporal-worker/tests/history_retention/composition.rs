use super::*;
use std::path::Path;
use std::sync::Arc;
use temporal_common::{error::ErrorKind, go::Duration, metrics::Handler};
use temporal_config::Sql;
use temporal_dynamicconfig::{Collection, MemoryClient, Property, keys};
use temporal_namespace::{Lookup, NamespacePage, NamespacePersistence, NamespaceRecord, Registry};
use temporal_persistence::{
    manager::{Calls, ExecutionManager, RetryPolicy},
    sql::SqlFactory,
    store::DataStoreFactory,
    types::workflow_archetype_id,
};
use temporal_proto::temporal::server::api::{
    historyservice::v1::{DescribeMutableStateRequest, history_service_server::HistoryService},
    persistence::v1 as pb,
};
use temporal_worker::scanner::history::PersistentBranches;

struct History(DescribeMutableStateResponse);

#[tonic::async_trait]
impl HistoryService for History {
    async fn describe_mutable_state(
        &self,
        request: Request<DescribeMutableStateRequest>,
    ) -> Result<Response<DescribeMutableStateResponse>, Status> {
        let request = request.into_inner();
        assert_eq!(request.namespace_id, "ns-id");
        assert_eq!(request.archetype_id, workflow_archetype_id());
        let execution = request.execution.unwrap();
        if execution.workflow_id == "missing" {
            return Err(ServiceError::not_found("absent state").into());
        }
        assert_eq!(execution.run_id, format!("run-{}", execution.workflow_id));
        Ok(Response::new(self.0.clone()))
    }
}

struct Store {
    case: String,
    reads: Mutex<usize>,
}

#[async_trait::async_trait]
impl NamespacePersistence for Store {
    async fn get_namespace(&self, lookup: Lookup<'_>) -> Result<NamespaceRecord, ServiceError> {
        assert!(matches!(lookup, Lookup::Id("ns-id")));
        *self.reads.lock().unwrap() += 1;
        match self.case.as_str() {
            "missing-ns" => return Err(ServiceError::namespace_not_found("fixture")),
            "lookup-error" => return Err(ServiceError::not_found("registry unavailable")),
            _ => {}
        }
        Ok(NamespaceRecord {
            namespace: pb::NamespaceDetail {
                info: Some(pb::NamespaceInfo {
                    id: "ns-id".into(),
                    name: "fixture".into(),
                    ..Default::default()
                }),
                config: Some(pb::NamespaceConfig {
                    retention: Some(prost_types::Duration {
                        seconds: 86_400,
                        nanos: 0,
                    }),
                    ..Default::default()
                }),
                ..Default::default()
            },
            notification_version: 1,
            is_global: false,
        })
    }

    async fn list_namespaces(&self, _: i32, _: Vec<u8>) -> Result<NamespacePage, ServiceError> {
        panic!("expected read through by ID")
    }
}

pub(super) async fn compare(name: &str, response: &DescribeMutableStateResponse, dir: &Path) {
    let store = Arc::new(Store {
        case: name.into(),
        reads: Mutex::default(),
    });
    let namespaces = Registry::new(
        store.clone(),
        "active",
        Property::fixed(Duration::HOUR),
        Property::fixed(false),
        &Handler::noop(),
    );
    let sql = Sql {
        plugin_name: "sqlite".into(),
        database_name: uuid::Uuid::new_v4().to_string(),
        connect_attributes: [("mode".to_owned(), "memory".to_owned())].into(),
        ..Sql::default()
    };
    let factory = SqlFactory::new(&sql, "active").await.unwrap();
    let inventory = PersistentBranches {
        executions: ExecutionManager::new(
            factory.new_execution_store().unwrap(),
            Calls::new(RetryPolicy::NEVER, None),
            Default::default(),
        ),
        history: Arc::new(History(response.clone())),
    };
    let settings = MemoryClient::new();
    let config = Collection::new(settings.clone());
    let admin = Arc::new(Recorder::default());
    let run = format!("run-{name}");
    let verified = inventory.with_retention(namespaces, admin.clone(), config);
    assert!(verified.full_pages());
    let flag = &keys::HISTORY_SCANNER_VERIFY_RETENTION;
    let disabled = settings.override_setting(flag, false);
    verified.describe("ns-id", name, &run).await.unwrap();
    assert_eq!(*store.reads.lock().unwrap(), 0);
    assert!(admin.0.lock().unwrap().is_empty());
    drop(disabled);
    let buffer = &keys::EXECUTION_DATA_DURATION_BUFFER;
    let _override = settings.override_setting(buffer, Duration::from_hours(2));
    if name == "expired" {
        let absent = verified.describe("ns-id", "missing", "run-missing").await;
        assert!(matches!(absent.unwrap_err().kind(), ErrorKind::NotFound(_)));
        let wrong = verified.describe("ns-id", "other", "run-other").await;
        assert!(wrong.is_err());
        assert_eq!(*store.reads.lock().unwrap(), 0);
        let larger = settings.override_setting(buffer, Duration::from_hours(8));
        verified.describe("ns-id", name, &run).await.unwrap();
        assert!(admin.0.lock().unwrap().is_empty());
        drop(larger);
    }
    let result = verified.describe("ns-id", name, &run).await;
    if name == "lookup-error" {
        assert!(matches!(result.unwrap_err().kind(), ErrorKind::Internal));
    } else {
        result.unwrap();
    }
    let skipped = matches!(name, "running" | "cache-only");
    assert_eq!(*store.reads.lock().unwrap(), usize::from(!skipped));
    let expected = dir.join(format!("{name}.request"));
    let want = expected.exists().then(|| {
        DeleteWorkflowExecutionRequest::decode(fs::read(expected).unwrap().as_slice()).unwrap()
    });
    assert_eq!(
        admin.0.lock().unwrap().as_slice(),
        want.as_slice(),
        "{name}"
    );
}
