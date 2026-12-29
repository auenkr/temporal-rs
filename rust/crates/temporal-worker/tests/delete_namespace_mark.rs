use std::sync::Mutex;

use async_trait::async_trait;
use serde_json::{Value, json};
use temporal_common::error::ServiceError;
use temporal_common::headers::scope;
use temporal_persistence::Stored;
use temporal_persistence::manager::metadata::Namespace;
use temporal_proto::temporal::server::api::persistence::v1::{NamespaceDetail, NamespaceInfo};
use temporal_worker::delete_namespace::{DeletionMetadata, mark_namespace_deleted};

struct Fixture {
    global: bool,
    state: i32,
    version: i64,
    outcome: String,
    steps: Mutex<Vec<Value>>,
}

impl Fixture {
    fn record(&self, step: Value) {
        self.steps.lock().unwrap().push(step);
    }
}

#[async_trait]
impl DeletionMetadata for Fixture {
    async fn table_version(&self) -> Result<i64, ServiceError> {
        self.record(json!(["metadata", scope::current_caller().name]));
        if self.outcome == "metadata" {
            return Err(ServiceError::unavailable("metadata"));
        }
        Ok(self.version)
    }

    async fn read_namespace(&self, name: &str) -> Result<Namespace, ServiceError> {
        self.record(json!(["read", scope::current_caller().name, name, ""]));
        if self.outcome == "read" {
            return Err(ServiceError::namespace_not_found(name));
        }
        Ok(Namespace {
            detail: Stored::new(NamespaceDetail {
                info: Some(NamespaceInfo {
                    id: "abcde123".into(),
                    name: "test".into(),
                    state: self.state,
                    owner: "owner".into(),
                    ..Default::default()
                }),
                config_version: 17,
                failover_version: 23,
                ..Default::default()
            }),
            is_global: self.global,
            notification_version: 7,
        })
    }

    async fn write_namespace(&self, row: &Namespace) -> Result<(), ServiceError> {
        let info = row.detail.info.as_ref().unwrap();
        assert_eq!(row.notification_version, self.version);
        assert_eq!(info.state, 3);
        self.record(json!([
            "write",
            scope::current_caller().name,
            row.notification_version,
            row.is_global,
            info.id,
            info.name,
            info.state,
            info.owner,
            row.detail.config_version,
            row.detail.failover_version
        ]));
        if self.outcome == "write" {
            return Err(ServiceError::unavailable("write"));
        }
        Ok(())
    }
}

#[tokio::test]
async fn mark_parity() {
    let cases: Vec<(bool, i32, i64, String)> = serde_json::from_str(include_str!(
        "../../../../evals/scripts/delete-namespace-mark.json"
    ))
    .unwrap();
    let mut trace = String::new();
    for (global, state, version, outcome) in cases {
        let fixture = Fixture {
            global,
            state,
            version,
            outcome,
            steps: Mutex::default(),
        };
        let result = mark_namespace_deleted(&fixture, "test").await;
        assert_eq!(result.is_ok(), fixture.outcome == "ok");
        if let Err(err) = result {
            fixture.record(json!(["error", err.type_name(), err.to_string()]));
        }
        let steps = fixture.steps.into_inner().unwrap();
        trace.push_str(&serde_json::to_string(&steps).unwrap());
        trace.push('\n');
    }
    if let Ok(path) = std::env::var("DELETED_MARK_GO_TRACE") {
        assert_eq!(trace, std::fs::read_to_string(path).unwrap());
    }
}
