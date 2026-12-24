use std::collections::BTreeMap;

use prost_types::Timestamp;
use temporal_common::{
    headers::{CallerInfo, SERVER_VERSION},
    metrics::Capture,
};
use temporal_persistence::{PersistenceError, Result as StoreResult};
use temporal_persistence_visibility_manager::{
    CountWorkflowExecutionsRequest as CountRequest,
    CountWorkflowExecutionsResponse as CountResponse, DeleteWorkflowExecutionRequest,
    GetWorkflowExecutionRequest, ListWorkflowExecutionsRequest as ListRequest,
    ListWorkflowExecutionsResponse as ListResponse, RecordWorkflowExecutionClosedRequest,
    RecordWorkflowExecutionStartedRequest, UpsertWorkflowExecutionRequest, VisibilityManager,
};
use temporal_proto::temporal::{
    api::{
        filter::v1::{StartTimeFilter, StatusFilter, WorkflowExecutionFilter, WorkflowTypeFilter},
        version::v1::VersionInfo,
        workflow::v1::WorkflowExecutionInfo,
    },
    server::api::{
        chasm::v1::VisibilityExecutionInfo,
        persistence::v1::ClusterMetadata,
        visibilityservice::v1::{
            CountChasmExecutionsRequest, CountChasmExecutionsResponse, ListChasmExecutionsRequest,
            ListChasmExecutionsResponse,
        },
    },
};
use temporal_searchattribute::{ClusterMetadataStore, VersionedClusterMetadata};

use super::*;

/// Keeps the requests it gets. There is one workflow, unless there is an error.
#[derive(Default)]
pub(super) struct Visibility {
    pub(super) error: Option<PersistenceError>,
    pub(super) lists: Mutex<Vec<ListRequest>>,
    pub(super) counts: Mutex<Vec<CountRequest>>,
    /// Instead of the usual workflow.
    pub(super) workflows: Option<Vec<WorkflowExecutionInfo>>,
    pub(super) chasm_executions: Vec<VisibilityExecutionInfo>,
    pub(super) chasm_lists: Mutex<Vec<ListChasmExecutionsRequest>>,
    pub(super) chasm_counts: Mutex<Vec<CountChasmExecutionsRequest>>,
}

impl Visibility {
    fn answer<T>(&self, response: T) -> StoreResult<T> {
        self.error.clone().map_or(Ok(response), Err)
    }
}

fn workflows() -> Vec<WorkflowExecutionInfo> {
    vec![WorkflowExecutionInfo {
        execution: execution(RUN_ID),
        ..Default::default()
    }]
}

impl temporal_searchattribute::VisibilityStore for Visibility {
    fn index_name(&self) -> &str {
        ""
    }

    fn validate_custom_search_attributes(
        &self,
        _: &BTreeMap<String, Option<temporal_searchattribute::Value>>,
    ) -> Result<(), ServiceError> {
        unreachable!()
    }
}

#[tonic::async_trait]
impl VisibilityManager for Visibility {
    fn read_store_name(&self, _: &str) -> String {
        "first".into()
    }

    fn store_names(&self) -> Vec<String> {
        vec!["first".into(), "second".into()]
    }

    async fn list_workflow_executions(&self, request: &ListRequest) -> StoreResult<ListResponse> {
        lock(&self.lists).push(request.clone());
        self.answer(ListResponse {
            executions: self.workflows.clone().unwrap_or_else(workflows),
            next_page_token: "next".into(),
        })
    }

    async fn count_workflow_executions(
        &self,
        request: &CountRequest,
    ) -> StoreResult<CountResponse> {
        lock(&self.counts).push(request.clone());
        self.answer(CountResponse {
            count: 5,
            groups: vec![Default::default()],
        })
    }

    async fn record_workflow_execution_started(
        &self,
        _: &RecordWorkflowExecutionStartedRequest,
    ) -> StoreResult<()> {
        unreachable!()
    }

    async fn record_workflow_execution_closed(
        &self,
        _: &RecordWorkflowExecutionClosedRequest,
    ) -> StoreResult<()> {
        unreachable!()
    }

    async fn upsert_workflow_execution(
        &self,
        _: &UpsertWorkflowExecutionRequest,
    ) -> StoreResult<()> {
        unreachable!()
    }

    async fn delete_workflow_execution(
        &self,
        _: &DeleteWorkflowExecutionRequest,
    ) -> StoreResult<()> {
        unreachable!()
    }

    async fn get_workflow_execution(
        &self,
        _: &GetWorkflowExecutionRequest,
    ) -> StoreResult<WorkflowExecutionInfo> {
        unreachable!()
    }

    async fn list_chasm_executions(
        &self,
        request: &ListChasmExecutionsRequest,
    ) -> StoreResult<ListChasmExecutionsResponse> {
        lock(&self.chasm_lists).push(request.clone());
        self.answer(ListChasmExecutionsResponse {
            executions: self.chasm_executions.clone(),
            next_page_token: "next".into(),
        })
    }

    async fn count_chasm_executions(
        &self,
        request: &CountChasmExecutionsRequest,
    ) -> StoreResult<CountChasmExecutionsResponse> {
        lock(&self.chasm_counts).push(request.clone());
        self.answer(CountChasmExecutionsResponse {
            count: 7,
            groups: vec![Default::default()],
        })
    }

    async fn close(&self) {}
}

fn cluster() -> ClusterMetadata {
    ClusterMetadata {
        cluster_name: CURRENT.into(),
        history_shard_count: 4,
        cluster_id: "cluster-id".into(),
        version_info: Some(VersionInfo::default()),
        failover_version_increment: 10,
        initial_failover_version: 1,
        ..Default::default()
    }
}

/// Reads only for the caller of the request.
struct Cluster;

#[tonic::async_trait]
impl ClusterMetadataStore for Cluster {
    async fn current_cluster_metadata(
        &self,
        caller: &CallerInfo,
    ) -> Result<VersionedClusterMetadata, ServiceError> {
        assert_eq!(caller.name, "caller");
        Ok(VersionedClusterMetadata {
            metadata: cluster(),
            version: 1,
        })
    }

    async fn save_cluster_metadata(
        &self,
        _: &CallerInfo,
        _: VersionedClusterMetadata,
    ) -> Result<bool, ServiceError> {
        unreachable!()
    }
}

pub(super) fn stores_with(visibility: Arc<Visibility>) -> Stores {
    Stores {
        visibility,
        cluster_metadata: Arc::new(Cluster),
        execution_store_name: "executions".into(),
    }
}

pub(crate) fn stores() -> Stores {
    stores_with(Arc::default())
}

pub(super) fn handler_of(
    visibility: Visibility,
    matching: Arc<Matching>,
    settings: &[(&str, Value)],
) -> (Arc<dyn WorkflowService>, Arc<Visibility>) {
    let visibility = Arc::new(visibility);
    let services = Services {
        history: Arc::new(History::default()),
        matching,
        matching_routes: None,
        worker_states: Arc::new(WorkerStates::default()),
        stores: stores_with(visibility.clone()),
    };
    let store = testing::Store::new(vec![testing::namespace(NAMESPACE, CURRENT)]);
    let handler = handler_with(&testing::config(settings), store.registry(), services);
    (handler, visibility)
}

fn reader(settings: &[(&str, Value)]) -> (Arc<dyn WorkflowService>, Arc<Visibility>) {
    handler_of(Visibility::default(), Arc::default(), settings)
}

fn expected(page_size: i32, query: &str) -> ListRequest {
    ListRequest {
        namespace_id: "test-namespace-id".into(),
        namespace: NAMESPACE.into(),
        page_size,
        next_page_token: "token".into(),
        query: query.into(),
    }
}

#[tokio::test]
async fn lists_workflows() {
    let (handler, visibility) = reader(&[]);
    let query = "WorkflowId = 'wid'";
    for (page_size, used) in [(-1, 1000), (0, 1000), (1000, 1000), (1001, 1000), (10, 10)] {
        let request = ListWorkflowExecutionsRequest {
            namespace: NAMESPACE.into(),
            page_size,
            next_page_token: "token".into(),
            query: query.into(),
        };
        let scan = ScanWorkflowExecutionsRequest {
            namespace: NAMESPACE.into(),
            page_size,
            next_page_token: "token".into(),
            query: query.into(),
        };
        let response = handler.list_workflow_executions(Request::new(request));
        let response = response.await.unwrap().into_inner();
        assert_eq!(response.executions, workflows());
        assert_eq!(response.next_page_token, "next");
        #[allow(deprecated)]
        let response = handler.scan_workflow_executions(Request::new(scan));
        let response = response.await.unwrap().into_inner();
        assert_eq!(response.executions, workflows());
        assert_eq!(response.next_page_token, "next");
        let sent = std::mem::take(&mut *lock(&visibility.lists));
        assert_eq!(sent, [expected(used, query), expected(used, query)]);
    }
}

#[tokio::test]
async fn records_the_length_of_queries() {
    let (handler, _) = reader(&[]);
    let capture = Arc::new(Capture::default());
    let mut request = Request::new(ListWorkflowExecutionsRequest {
        namespace: NAMESPACE.into(),
        query: "12345".into(),
        ..Default::default()
    });
    let info = queries::info(None, capture.handler());
    request.extensions_mut().insert(info);
    handler.list_workflow_executions(request).await.unwrap();
    let recordings = capture.named("visibility_list_workflows_query_length");
    assert_eq!(recordings.len(), 1);
}

#[tokio::test]
async fn counts_workflows() {
    let (handler, visibility) = reader(&[]);
    let request = CountWorkflowExecutionsRequest {
        namespace: NAMESPACE.into(),
        query: "WorkflowId = 'wid'".into(),
    };
    let response = handler.count_workflow_executions(Request::new(request.clone()));
    let response = response.await.unwrap().into_inner();
    assert_eq!((response.count, response.groups.len()), (5, 1));
    let sent = CountRequest {
        namespace_id: "test-namespace-id".into(),
        namespace: NAMESPACE.into(),
        query: "WorkflowId = 'wid'".into(),
    };
    assert_eq!(*lock(&visibility.counts), [sent]);

    let error = Visibility {
        error: Some(PersistenceError::InvalidArgument("bad query".into())),
        ..Default::default()
    };
    let (handler, _) = handler_of(error, Arc::default(), &[]);
    let result = handler.count_workflow_executions(Request::new(request));
    assert_invalid(result.await, "bad query");
}

fn at(seconds: i64, nanos: i32) -> Option<Timestamp> {
    Some(Timestamp { seconds, nanos })
}

const YEAR_ONE: i64 = -62_135_596_800;

#[tokio::test]
async fn lists_open_and_closed_workflows() {
    use list_closed_workflow_executions_request::Filters as Closed;
    use list_open_workflow_executions_request::Filters as Open;

    let (handler, visibility) = reader(&[]);
    let id = WorkflowExecutionFilter {
        workflow_id: "wid".into(),
        run_id: "ignored".into(),
    };
    let kind = WorkflowTypeFilter {
        name: "type".into(),
    };
    let status = StatusFilter {
        status: WorkflowExecutionStatus::TimedOut.into(),
    };
    let from = "1970-01-01T00:00:01.5Z";
    let to = "1970-01-01T00:00:02Z";
    let range = format!("BETWEEN '{from}' AND '{to}'");
    let cases = [
        (None, None, String::new()),
        (at(1, 500_000_000), at(2, 0), range),
        (at(1, 500_000_000), None, format!(">= '{from}'")),
        (at(1, 500_000_000), at(YEAR_ONE, 0), format!(">= '{from}'")),
        (at(YEAR_ONE, 0), at(2, 0), format!("<= '{to}'")),
        (at(2, 0), at(2, 0), format!("BETWEEN '{to}' AND '{to}'")),
    ];
    let filters = [
        (None, None, ""),
        (
            Some(Open::ExecutionFilter(id.clone())),
            Some(Closed::ExecutionFilter(id)),
            " AND WorkflowId = 'wid'",
        ),
        (
            Some(Open::TypeFilter(kind.clone())),
            Some(Closed::TypeFilter(kind)),
            " AND WorkflowType = 'type'",
        ),
        (
            None,
            Some(Closed::StatusFilter(status)),
            " AND ExecutionStatus = 'TimedOut'",
        ),
    ];
    for (earliest_time, latest_time, times) in cases {
        for (open, closed, filter) in &filters {
            let start_time_filter = Some(StartTimeFilter {
                earliest_time,
                latest_time,
            });
            let time = |field: &str| match times.as_str() {
                "" => String::new(),
                times => format!(" AND {field} {times}"),
            };
            if open.is_some() || closed.is_none() {
                let request = ListOpenWorkflowExecutionsRequest {
                    namespace: NAMESPACE.into(),
                    maximum_page_size: 7,
                    next_page_token: "token".into(),
                    start_time_filter,
                    filters: open.clone(),
                };
                let response = handler.list_open_workflow_executions(Request::new(request));
                let response = response.await.unwrap().into_inner();
                assert_eq!(response.executions, workflows());
                assert_eq!(response.next_page_token, "next");
                let time = time("StartTime");
                let query = format!("ExecutionStatus = 'Running'{time}{filter}");
                let sent = lock(&visibility.lists).pop().unwrap();
                assert_eq!(sent, expected(7, &query));
            }
            let request = ListClosedWorkflowExecutionsRequest {
                namespace: NAMESPACE.into(),
                maximum_page_size: 0,
                next_page_token: "token".into(),
                start_time_filter,
                filters: closed.clone(),
            };
            let response = handler.list_closed_workflow_executions(Request::new(request));
            let response = response.await.unwrap().into_inner();
            assert_eq!(response.executions, workflows());
            assert_eq!(response.next_page_token, "next");
            let time = time("CloseTime");
            let query = format!("ExecutionStatus != 'Running'{time}{filter}");
            let sent = lock(&visibility.lists).pop().unwrap();
            assert_eq!(sent, expected(1000, &query));
        }
    }
}

#[tokio::test]
async fn rejects_invalid_lists() {
    use list_closed_workflow_executions_request::Filters;

    let (handler, visibility) = reader(&[]);
    let start_time_filter = Some(StartTimeFilter {
        earliest_time: at(2, 0),
        latest_time: at(1, 0),
    });
    let message = "EarliestTime in StartTimeFilter should not be larger than LatestTime.";
    let open = ListOpenWorkflowExecutionsRequest {
        namespace: NAMESPACE.into(),
        start_time_filter,
        ..Default::default()
    };
    let result = handler.list_open_workflow_executions(Request::new(open));
    assert_invalid(result.await, message);
    let closed = ListClosedWorkflowExecutionsRequest {
        namespace: NAMESPACE.into(),
        start_time_filter,
        ..Default::default()
    };
    let result = handler.list_closed_workflow_executions(Request::new(closed));
    assert_invalid(result.await, message);
    for status in [
        WorkflowExecutionStatus::Unspecified,
        WorkflowExecutionStatus::Running,
    ] {
        let status = status.into();
        let request = ListClosedWorkflowExecutionsRequest {
            namespace: NAMESPACE.into(),
            filters: Some(Filters::StatusFilter(StatusFilter { status })),
            ..Default::default()
        };
        let result = handler.list_closed_workflow_executions(Request::new(request));
        let message = "StatusFilter must be specified and must be not Running.";
        assert_invalid(result.await, message);
    }
    assert!(lock(&visibility.lists).is_empty());
}

#[track_caller]
fn assert_list_not_allowed<T: std::fmt::Debug>(result: Result<Response<T>, Status>) {
    let error = ServiceError::from(result.unwrap_err());
    assert!(matches!(error.kind(), ErrorKind::PermissionDenied(_)));
    assert_eq!(error.message(), "List is disabled on this namespace.");
}

#[tokio::test]
async fn filters_can_be_disabled() {
    use list_closed_workflow_executions_request::Filters as Closed;
    use list_open_workflow_executions_request::Filters as Open;

    let key = keys::DISABLE_LIST_VISIBILITY_BY_FILTER.key();
    let (handler, visibility) = reader(&[(key, Value::from(true))]);
    let open = |filters| {
        handler.list_open_workflow_executions(Request::new(ListOpenWorkflowExecutionsRequest {
            namespace: NAMESPACE.into(),
            filters,
            ..Default::default()
        }))
    };
    let closed = |filters| {
        handler.list_closed_workflow_executions(Request::new(ListClosedWorkflowExecutionsRequest {
            namespace: NAMESPACE.into(),
            filters,
            ..Default::default()
        }))
    };
    let id = WorkflowExecutionFilter::default();
    let kind = WorkflowTypeFilter::default();
    let status = StatusFilter::default();
    assert_list_not_allowed(open(Some(Open::ExecutionFilter(id.clone()))).await);
    assert_list_not_allowed(open(Some(Open::TypeFilter(kind.clone()))).await);
    assert_list_not_allowed(closed(Some(Closed::ExecutionFilter(id))).await);
    assert_list_not_allowed(closed(Some(Closed::TypeFilter(kind))).await);
    assert_list_not_allowed(closed(Some(Closed::StatusFilter(status))).await);
    assert!(lock(&visibility.lists).is_empty());
    open(None).await.unwrap();
    closed(None).await.unwrap();
}

#[tokio::test]
async fn describes_the_cluster() {
    let (handler, _) = reader(&[]);
    let mut request = Request::new(GetClusterInfoRequest {});
    headers::set(request.metadata_mut(), headers::CALLER_NAME, "caller");
    let info = handler
        .get_cluster_info(request)
        .await
        .unwrap()
        .into_inner();
    assert_eq!(info.supported_clients.len(), 8);
    assert_eq!(info.supported_clients["temporal-ui"], "<3.0.0");
    let expected = GetClusterInfoResponse {
        supported_clients: info.supported_clients.clone(),
        server_version: SERVER_VERSION.into(),
        cluster_id: "cluster-id".into(),
        version_info: Some(VersionInfo::default()),
        cluster_name: CURRENT.into(),
        history_shard_count: 4,
        persistence_store: "executions".into(),
        visibility_store: "first,second".into(),
        failover_version_increment: 10,
        initial_failover_version: 1,
    };
    assert_eq!(info, expected);
}
