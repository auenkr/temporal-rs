//! Calls the visibility manager. `go/rust_visibility_test.go` has the other side.

use std::sync::Arc;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use prost::Message;
use serde_json::{Value, json};
use temporal_common::error::ServiceError;
use temporal_common::go::Duration;
use temporal_common::metrics::Handler;
use temporal_config::{DataStore, Persistence, Sql};
use temporal_dynamicconfig::Property;
use temporal_persistence::Result;
use temporal_persistence_visibility::query::ChasmMapper;
use temporal_persistence_visibility::store::{ChasmRegistry, Namespaces, SearchAttributeSources};
use temporal_persistence_visibility::{ManagerConfig, ManagerParams, new_manager};
use temporal_persistence_visibility_manager::*;
use temporal_proto::temporal::api::enums::v1::IndexedValueType;
use temporal_searchattribute::testing::{TestMapperProvider, TestProvider};
use temporal_searchattribute::{NoopMapper, TypeMap};
use tokio::sync::OnceCell;

use crate::dispatch::done;
use crate::go_json::{Go, base64, bytes};

/// The namespaces that the suite registers: the name is this prefix and the ID.
struct TestNamespaces;

const NAME_PREFIX: &str = "namespace-";

#[async_trait]
impl Namespaces for TestNamespaces {
    async fn id(&self, name: &str) -> std::result::Result<String, ServiceError> {
        let id = name.strip_prefix(NAME_PREFIX);
        Ok(id
            .ok_or_else(|| ServiceError::namespace_not_found(name))?
            .to_owned())
    }

    async fn name(&self, id: &str) -> std::result::Result<String, ServiceError> {
        Ok(format!("{NAME_PREFIX}{id}"))
    }
}

// Registered by the Go SQL visibility overlay as visibilitytest.record.
struct TestRegistry;

impl ChasmRegistry for TestRegistry {
    fn mapper(&self, id: u32) -> Option<Arc<dyn ChasmMapper>> {
        if id != temporal_common::farm::fingerprint32(b"visibilitytest.record") {
            return None;
        }
        Some(Arc::new(RecordMapper {
            types: [("TemporalKeyword01".into(), IndexedValueType::Keyword)].into(),
            system: TypeMap::new(),
        }))
    }
}

struct RecordMapper {
    types: TypeMap,
    system: TypeMap,
}

impl ChasmMapper for RecordMapper {
    fn field(&self, alias: &str) -> Option<String> {
        (alias == "RecordLabel").then(|| "TemporalKeyword01".into())
    }

    fn alias(&self, field: &str) -> Option<String> {
        (field == "TemporalKeyword01").then(|| "RecordLabel".into())
    }

    fn type_map(&self) -> &TypeMap {
        &self.types
    }

    fn overridden_system_fields(&self) -> &TypeMap {
        &self.system
    }
}

fn message<T: Message + Default>(value: Go<'_>) -> T {
    let field = json!({ "": value.0 });
    T::decode(Go(&field).bytes("").as_slice()).expect("message")
}

fn opt_message<T: Message + Default>(a: Go<'_>, key: &str) -> Option<T> {
    a.get(key).set().map(message)
}

fn encoded(message: &impl Message) -> Value {
    base64(message.encode_to_vec())
}

/// `None` for Go's zero time.
fn opt_time(a: Go<'_>, key: &str) -> Option<DateTime<Utc>> {
    a.get(key).set()?;
    let time = a.time(key);
    (time
        != "0001-01-01T00:00:00Z"
            .parse::<DateTime<Utc>>()
            .expect("time"))
    .then_some(time)
}

fn base(a: Go<'_>) -> VisibilityRequestBase {
    VisibilityRequestBase {
        namespace_id: a.string("NamespaceID"),
        namespace: a.string("Namespace"),
        execution: message(a.get("Execution")),
        workflow_type_name: a.string("WorkflowTypeName"),
        start_time: a.time("StartTime"),
        create_time: opt_time(a, "CreateTime"),
        status: a.i32("Status"),
        execution_time: a.time("ExecutionTime"),
        task_id: a.i64("TaskID"),
        shard_id: a.i32("ShardID"),
        memo: opt_message(a, "Memo"),
        task_queue: a.string("TaskQueue"),
        search_attributes: opt_message(a, "SearchAttributes"),
        parent_execution: opt_message(a, "ParentExecution"),
        root_execution: opt_message(a, "RootExecution"),
    }
}

pub struct Visibility {
    config: Sql,
    /// Only the visibility tests have the tables.
    manager: OnceCell<Arc<dyn VisibilityManager>>,
}

impl Visibility {
    pub fn new(config: Sql) -> Self {
        Self {
            config,
            manager: OnceCell::new(),
        }
    }

    async fn open(&self) -> Result<Arc<dyn VisibilityManager>> {
        let store = DataStore {
            sql: Some(self.config.clone()),
            ..DataStore::default()
        };
        let persistence = Persistence {
            visibility_store: "test".into(),
            data_stores: [("test".to_owned(), store)].into(),
            ..Persistence::default()
        };
        let params = ManagerParams {
            attributes: SearchAttributeSources {
                types: Arc::new(TestProvider::Sql),
                mappers: Arc::new(TestMapperProvider::new(NoopMapper)),
            },
            namespaces: Arc::new(TestNamespaces),
            chasm: Arc::new(TestRegistry),
            custom_store: None,
            executions: None,
            metrics: Handler::noop(),
        };
        let config = ManagerConfig {
            max_read_qps: Property::fixed(1000),
            max_write_qps: Property::fixed(1000),
            operator_rps_ratio: Property::fixed(0.2),
            slow_query_threshold: Property::fixed(Duration::from(std::time::Duration::from_secs(
                1,
            ))),
            read_from_secondary: Property::fixed(false),
            shadow_read: Property::fixed(false),
            secondary_writing_mode: Property::fixed("off".to_owned()),
        };
        new_manager(&persistence, &params, &config).await
    }

    /// `None` if `method` is not one of the visibility manager.
    pub async fn call(&self, method: &str, args: &Value) -> Option<Result<Value>> {
        let method = method.strip_prefix("VisibilityManager.")?;
        Some(Box::pin(self.visibility(method, Go(args))).await)
    }

    async fn visibility(&self, method: &str, a: Go<'_>) -> Result<Value> {
        let manager = self.manager.get_or_try_init(|| self.open()).await?;
        match method {
            "RecordWorkflowExecutionStarted" => {
                let request = RecordWorkflowExecutionStartedRequest { base: base(a) };
                done(manager.record_workflow_execution_started(&request).await)
            }
            "RecordWorkflowExecutionClosed" => {
                let request = RecordWorkflowExecutionClosedRequest {
                    base: base(a),
                    close_time: a.time("CloseTime"),
                    execution_duration: Duration(a.i64("ExecutionDuration")),
                    history_length: a.i64("HistoryLength"),
                    history_size_bytes: a.i64("HistorySizeBytes"),
                    state_transition_count: a.i64("StateTransitionCount"),
                };
                done(manager.record_workflow_execution_closed(&request).await)
            }
            "UpsertWorkflowExecution" => {
                let request = UpsertWorkflowExecutionRequest { base: base(a) };
                done(manager.upsert_workflow_execution(&request).await)
            }
            "DeleteWorkflowExecution" => {
                let request = DeleteWorkflowExecutionRequest {
                    namespace_id: a.string("NamespaceID"),
                    run_id: a.string("RunID"),
                    workflow_id: a.string("WorkflowID"),
                    task_id: a.i64("TaskID"),
                    close_time: opt_time(a, "CloseTime"),
                    start_time: a.time("StartTime"),
                    create_time: opt_time(a, "CreateTime"),
                    is_retention_delete: a.bool("IsRetentionDelete"),
                };
                done(manager.delete_workflow_execution(&request).await)
            }
            "ListWorkflowExecutions" => {
                let request = ListWorkflowExecutionsRequest {
                    namespace_id: a.string("NamespaceID"),
                    namespace: a.string("Namespace"),
                    page_size: a.i32("PageSize"),
                    next_page_token: a.bytes("NextPageToken"),
                    query: a.string("Query"),
                };
                let response = manager.list_workflow_executions(&request).await?;
                Ok(json!({
                    "Executions": response.executions.iter().map(encoded).collect::<Value>(),
                    "NextPageToken": bytes(&response.next_page_token),
                }))
            }
            "CountWorkflowExecutions" => {
                let request = CountWorkflowExecutionsRequest {
                    namespace_id: a.string("NamespaceID"),
                    namespace: a.string("Namespace"),
                    query: a.string("Query"),
                };
                let response = manager.count_workflow_executions(&request).await?;
                let groups = &response.groups;
                let groups = (!groups.is_empty()).then(|| groups.iter().map(encoded));
                Ok(json!({
                    "Count": response.count,
                    "Groups": groups.map_or(Value::Null, Iterator::collect),
                }))
            }
            "GetWorkflowExecution" => {
                let request = GetWorkflowExecutionRequest {
                    namespace_id: a.string("NamespaceID"),
                    namespace: a.string("Namespace"),
                    run_id: a.string("RunID"),
                    workflow_id: a.string("WorkflowID"),
                };
                let execution = manager.get_workflow_execution(&request).await?;
                Ok(json!({ "Execution": encoded(&execution) }))
            }
            "ListChasmExecutions" => {
                let response = manager.list_chasm_executions(&message(a)).await?;
                Ok(encoded(&response))
            }
            "CountChasmExecutions" => {
                let response = manager.count_chasm_executions(&message(a)).await?;
                Ok(encoded(&response))
            }
            "AdminListExecutions" => {
                let response = manager.admin_list_executions(&message(a)).await?;
                Ok(encoded(&response))
            }
            "AdminCountExecutions" => {
                let response = manager.admin_count_executions(&message(a)).await?;
                Ok(encoded(&response))
            }
            _ => panic!("unknown method {method}"),
        }
    }
}
