//! The visibility manager's interface (`go/common/persistence/visibility/manager`).
//!
//! The services depend on this crate only. The implementation is in `temporal-persistence-visibility`.

mod search_attributes;

use std::sync::Arc;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use temporal_common::go::Duration;
use temporal_persistence::{PersistenceError, Result};
use temporal_proto::temporal::api::common::v1::{Memo, SearchAttributes, WorkflowExecution};
use temporal_proto::temporal::api::workflow::v1::WorkflowExecutionInfo;
use temporal_proto::temporal::api::workflowservice::v1::count_workflow_executions_response::AggregationGroup;
use temporal_proto::temporal::server::api::adminservice::v1::{
    CountExecutionsRequest, CountExecutionsResponse, ListExecutionsRequest, ListExecutionsResponse,
};
use temporal_proto::temporal::server::api::visibilityservice::v1::{
    CountChasmExecutionsRequest, CountChasmExecutionsResponse, ListChasmExecutionsRequest,
    ListChasmExecutionsResponse,
};
use temporal_searchattribute::{TypeMap, VisibilityStore};

pub use search_attributes::ClusterMetadataAdapter;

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

/// Go's `VisibilityManager`, and its `AdminVisibilityManager` as methods that fail by default. The
/// supertrait has the index name and checks the values of search attributes.
#[async_trait]
pub trait VisibilityManager: VisibilityStore {
    /// The store that reads of this namespace go to.
    fn read_store_name(&self, namespace: &str) -> String;
    fn store_names(&self) -> Vec<String>;
    /// The primary and the secondary manager, if this one works on two stores.
    fn stores(&self) -> Option<[Arc<dyn VisibilityManager>; 2]> {
        None
    }
    fn has_store_name(&self, name: &str) -> bool {
        self.store_names().iter().any(|n| n == name)
    }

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
    async fn add_search_attributes(&self, _search_attributes: &TypeMap) -> Result<()> {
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
