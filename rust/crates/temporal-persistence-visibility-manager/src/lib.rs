//! The visibility manager's interface (`go/common/persistence/visibility/manager`).
//!
//! It has a crate of its own because the search attribute validator calls it, while its
//! implementations need the search attribute package.

use std::collections::BTreeMap;
use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use temporal_persistence::{PersistenceError, Result};
use temporal_proto::temporal::api::common::v1::{Memo, SearchAttributes, WorkflowExecution};
use temporal_proto::temporal::api::enums::v1::IndexedValueType;
use temporal_proto::temporal::api::workflow::v1::WorkflowExecutionInfo;
use temporal_proto::temporal::api::workflowservice::v1::count_workflow_executions_response::AggregationGroup;
use temporal_proto::temporal::server::api::adminservice::v1::{
    CountExecutionsRequest, CountExecutionsResponse, ListExecutionsRequest, ListExecutionsResponse,
};
use temporal_proto::temporal::server::api::visibilityservice::v1::{
    CountChasmExecutionsRequest, CountChasmExecutionsResponse, ListChasmExecutionsRequest,
    ListChasmExecutionsResponse,
};

/// A decoded search attribute.
#[derive(Clone, Debug, PartialEq)]
pub enum SearchAttributeValue {
    /// A payload that holds no value, which clears the search attribute.
    Null,
    Bool(bool),
    Datetime(DateTime<Utc>),
    Double(f64),
    Int(i64),
    /// Of type `Text` or `Keyword`.
    String(String),
    /// A `KeywordList`, or several values for another type where that is allowed.
    List(Vec<SearchAttributeValue>),
}

/// What every record has in common.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct VisibilityRequestBase {
    pub namespace_id: String,
    /// Not stored.
    pub namespace: String,
    pub execution: WorkflowExecution,
    pub workflow_type_name: String,
    pub start_time: DateTime<Utc>,
    /// The start time minus any inherited skipped time.
    pub create_time: Option<DateTime<Utc>>,
    /// `WorkflowExecutionStatus`.
    pub status: i32,
    pub execution_time: DateTime<Utc>,
    /// Decides which of two writes is newer.
    pub task_id: i64,
    /// Not stored.
    pub shard_id: i32,
    pub memo: Option<Memo>,
    pub task_queue: String,
    /// With field names, not aliases.
    pub search_attributes: Option<SearchAttributes>,
    pub parent_execution: Option<WorkflowExecution>,
    pub root_execution: Option<WorkflowExecution>,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct RecordWorkflowExecutionStartedRequest {
    pub base: VisibilityRequestBase,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct RecordWorkflowExecutionClosedRequest {
    pub base: VisibilityRequestBase,
    pub close_time: DateTime<Utc>,
    pub execution_duration: Duration,
    pub history_length: i64,
    pub history_size_bytes: i64,
    pub state_transition_count: i64,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct UpsertWorkflowExecutionRequest {
    pub base: VisibilityRequestBase,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct DeleteWorkflowExecutionRequest {
    pub namespace_id: String,
    pub run_id: String,
    pub workflow_id: String,
    pub task_id: i64,
    pub close_time: Option<DateTime<Utc>>,
    pub start_time: DateTime<Utc>,
    /// `None` if unknown.
    pub create_time: Option<DateTime<Utc>>,
    pub is_retention_delete: bool,
}

/// Go's `ListWorkflowExecutionsRequestV2`.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct ListWorkflowExecutionsRequest {
    pub namespace_id: String,
    pub namespace: String,
    pub page_size: i32,
    pub next_page_token: Vec<u8>,
    pub query: String,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct ListWorkflowExecutionsResponse {
    pub executions: Vec<WorkflowExecutionInfo>,
    pub next_page_token: Vec<u8>,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct CountWorkflowExecutionsRequest {
    pub namespace_id: String,
    pub namespace: String,
    pub query: String,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct CountWorkflowExecutionsResponse {
    /// The sum of the groups, if there are any.
    pub count: i64,
    pub groups: Vec<AggregationGroup>,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct GetWorkflowExecutionRequest {
    pub namespace_id: String,
    pub namespace: String,
    pub run_id: String,
    pub workflow_id: String,
}

fn not_admin<T>() -> Result<T> {
    Err(PersistenceError::Other(
        "VisibilityManager is not AdminVisibilityManager".into(),
    ))
}

/// Go's `VisibilityManager`, and its `AdminVisibilityManager` as methods that fail by default.
#[async_trait]
pub trait VisibilityManager: Send + Sync {
    /// The store that reads of this namespace go to.
    fn read_store_name(&self, namespace: &str) -> String;
    fn store_names(&self) -> Vec<String>;
    fn has_store_name(&self, name: &str) -> bool {
        self.store_names().iter().any(|n| n == name)
    }
    fn index_name(&self) -> String;

    /// Fails with `InvalidArgument` if the store cannot hold a value. Keys are field names.
    fn validate_custom_search_attributes(
        &self,
        search_attributes: BTreeMap<String, SearchAttributeValue>,
    ) -> Result<BTreeMap<String, SearchAttributeValue>>;

    async fn record_workflow_execution_started(
        &self,
        request: &RecordWorkflowExecutionStartedRequest,
    ) -> Result<()>;
    async fn record_workflow_execution_closed(
        &self,
        request: &RecordWorkflowExecutionClosedRequest,
    ) -> Result<()>;
    async fn upsert_workflow_execution(
        &self,
        request: &UpsertWorkflowExecutionRequest,
    ) -> Result<()>;
    async fn delete_workflow_execution(
        &self,
        request: &DeleteWorkflowExecutionRequest,
    ) -> Result<()>;

    async fn list_workflow_executions(
        &self,
        request: &ListWorkflowExecutionsRequest,
    ) -> Result<ListWorkflowExecutionsResponse>;
    async fn count_workflow_executions(
        &self,
        request: &CountWorkflowExecutionsRequest,
    ) -> Result<CountWorkflowExecutionsResponse>;
    async fn get_workflow_execution(
        &self,
        request: &GetWorkflowExecutionRequest,
    ) -> Result<WorkflowExecutionInfo>;
    async fn list_chasm_executions(
        &self,
        request: &ListChasmExecutionsRequest,
    ) -> Result<ListChasmExecutionsResponse>;
    async fn count_chasm_executions(
        &self,
        request: &CountChasmExecutionsRequest,
    ) -> Result<CountChasmExecutionsResponse>;

    /// Adds columns or index fields. Existing ones are left alone.
    async fn add_search_attributes(
        &self,
        _search_attributes: &BTreeMap<String, IndexedValueType>,
    ) -> Result<()> {
        not_admin()
    }
    async fn admin_list_executions(
        &self,
        _request: &ListExecutionsRequest,
    ) -> Result<ListExecutionsResponse> {
        not_admin()
    }
    async fn admin_count_executions(
        &self,
        _request: &CountExecutionsRequest,
    ) -> Result<CountExecutionsResponse> {
        not_admin()
    }

    async fn close(&self);
}
