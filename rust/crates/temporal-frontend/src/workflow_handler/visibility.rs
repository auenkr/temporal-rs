//! Lists and counts of workflows, and what the cluster is.

use std::sync::Arc;

use prost_types::Timestamp;
use temporal_common::{
    enums::GoEnum,
    error::ServiceError,
    headers::{self, CallerInfo},
    metrics::defs::VISIBILITY_LIST_WORKFLOWS_QUERY_LENGTH,
    timestamp::from_proto_timestamp,
};
use temporal_dynamicconfig::{Collection, Namespace, Property, keys};
use temporal_persistence::time::{to_rfc3339_nano, zero};
use temporal_persistence_visibility_manager::{
    CountWorkflowExecutionsRequest as CountRequest, ListWorkflowExecutionsRequest as ListRequest,
    ListWorkflowExecutionsResponse as ListResponse, VisibilityManager,
};
use temporal_proto::temporal::api::{
    enums::v1::WorkflowExecutionStatus,
    filter::v1::{StartTimeFilter, WorkflowExecutionFilter, WorkflowTypeFilter},
    workflowservice::v1::*,
};
use temporal_searchattribute::{ClusterMetadataStore, sadefs};
use tonic::Status;

use super::{Context, WorkflowHandler};
use crate::errors;

/// The databases that the frontend reads itself.
#[derive(Clone)]
pub struct Stores {
    pub visibility: Arc<dyn VisibilityManager>,
    pub cluster_metadata: Arc<dyn ClusterMetadataStore>,
    /// The name of the store of executions, such as `postgres12`.
    pub execution_store_name: String,
}

pub(super) struct Settings {
    max_page_size: Property<i64, Namespace>,
    disallow_filters: Property<bool, Namespace>,
}

impl Settings {
    pub(super) fn new(config: &Arc<Collection>) -> Self {
        Self {
            max_page_size: keys::FRONTEND_VISIBILITY_MAX_PAGE_SIZE.get(config),
            disallow_filters: keys::DISABLE_LIST_VISIBILITY_BY_FILTER.get(config),
        }
    }

    pub(super) fn page_size(&self, namespace: &str, requested: i32) -> i32 {
        // Go truncates the setting in the same way.
        let max = self.max_page_size.value(namespace) as i32;
        if requested <= 0 || requested > max {
            max
        } else {
            requested
        }
    }

    pub(super) fn check_filters(&self, namespace: &str) -> Result<(), ServiceError> {
        if self.disallow_filters.value(namespace) {
            return Err(errors::list_not_allowed());
        }
        Ok(())
    }
}

/// Adds the condition for the time `field`. A missing time and the zero time of Go are no limit.
fn filter_time(
    query: &mut Vec<String>,
    field: &str,
    filter: Option<&StartTimeFilter>,
) -> Result<(), ServiceError> {
    let limit = |t: Option<&Timestamp>| t.map(|t| from_proto_timestamp(Some(t)));
    let limit = |t| limit(t).filter(|t| *t != zero());
    let earliest = limit(filter.and_then(|f| f.earliest_time.as_ref()));
    let latest = limit(filter.and_then(|f| f.latest_time.as_ref()));
    query.extend(match (earliest, latest) {
        (Some(earliest), Some(latest)) => {
            if earliest > latest {
                return Err(errors::earliest_time_after_latest_time());
            }
            let (earliest, latest) = (to_rfc3339_nano(earliest), to_rfc3339_nano(latest));
            Some(format!("{field} BETWEEN '{earliest}' AND '{latest}'"))
        }
        (Some(earliest), None) => Some(format!("{field} >= '{}'", to_rfc3339_nano(earliest))),
        (None, Some(latest)) => Some(format!("{field} <= '{}'", to_rfc3339_nano(latest))),
        (None, None) => None,
    });
    Ok(())
}

// Go does not escape the values of filters.

fn with_id(filter: &WorkflowExecutionFilter) -> String {
    format!("{} = '{}'", sadefs::WORKFLOW_ID, filter.workflow_id)
}

fn with_type(filter: &WorkflowTypeFilter) -> String {
    format!("{} = '{}'", sadefs::WORKFLOW_TYPE, filter.name)
}

fn with_status(operator: &str, status: i32) -> String {
    let status = WorkflowExecutionStatus::go_name_of(status);
    format!("{} {operator} '{status}'", sadefs::EXECUTION_STATUS)
}

impl WorkflowHandler {
    pub(super) async fn list(
        &self,
        namespace: String,
        namespace_id: String,
        page_size: i32,
        next_page_token: Vec<u8>,
        query: String,
    ) -> Result<ListResponse, ServiceError> {
        let request = ListRequest {
            namespace_id,
            namespace,
            page_size,
            next_page_token,
            query,
        };
        Ok(self
            .stores
            .visibility
            .list_workflow_executions(&request)
            .await?)
    }

    pub(super) async fn list_open_workflow_executions(
        &self,
        _: Context,
        request: ListOpenWorkflowExecutionsRequest,
    ) -> Result<ListOpenWorkflowExecutionsResponse, Status> {
        use list_open_workflow_executions_request::Filters;

        let namespace = request.namespace;
        let settings = &self.visibility;
        let page_size = settings.page_size(&namespace, request.maximum_page_size);
        let namespace_id = self.namespace_id(&namespace).await?;
        let mut query = vec![with_status("=", WorkflowExecutionStatus::Running.into())];
        let times = request.start_time_filter.as_ref();
        filter_time(&mut query, sadefs::START_TIME, times)?;
        if let Some(filter) = &request.filters {
            settings.check_filters(&namespace)?;
            query.push(match filter {
                Filters::ExecutionFilter(filter) => with_id(filter),
                Filters::TypeFilter(filter) => with_type(filter),
            });
        }
        let token = request.next_page_token.into();
        let query = query.join(" AND ");
        let page = self.list(namespace, namespace_id, page_size, token, query);
        let page = page.await?;
        Ok(ListOpenWorkflowExecutionsResponse {
            executions: page.executions,
            next_page_token: page.next_page_token.into(),
        })
    }

    pub(super) async fn list_closed_workflow_executions(
        &self,
        _: Context,
        request: ListClosedWorkflowExecutionsRequest,
    ) -> Result<ListClosedWorkflowExecutionsResponse, Status> {
        use list_closed_workflow_executions_request::Filters;

        const RUNNING: i32 = WorkflowExecutionStatus::Running as i32;
        const UNSPECIFIED: i32 = WorkflowExecutionStatus::Unspecified as i32;

        let namespace = request.namespace;
        let settings = &self.visibility;
        let page_size = settings.page_size(&namespace, request.maximum_page_size);
        let namespace_id = self.namespace_id(&namespace).await?;
        let mut query = vec![with_status("!=", RUNNING)];
        // The filter is for the start time by name only.
        let times = request.start_time_filter.as_ref();
        filter_time(&mut query, sadefs::CLOSE_TIME, times)?;
        if let Some(filter) = &request.filters {
            settings.check_filters(&namespace)?;
            query.push(match filter {
                Filters::ExecutionFilter(filter) => with_id(filter),
                Filters::TypeFilter(filter) => with_type(filter),
                Filters::StatusFilter(filter) => {
                    if matches!(filter.status, UNSPECIFIED | RUNNING) {
                        return Err(errors::status_filter_must_be_not_running().into());
                    }
                    with_status("=", filter.status)
                }
            });
        }
        let token = request.next_page_token.into();
        let query = query.join(" AND ");
        let page = self.list(namespace, namespace_id, page_size, token, query);
        let page = page.await?;
        Ok(ListClosedWorkflowExecutionsResponse {
            executions: page.executions,
            next_page_token: page.next_page_token.into(),
        })
    }

    pub(super) async fn list_workflow_executions(
        &self,
        context: Context,
        request: ListWorkflowExecutionsRequest,
    ) -> Result<ListWorkflowExecutionsResponse, Status> {
        let namespace = request.namespace;
        let page_size = self.visibility.page_size(&namespace, request.page_size);
        let namespace_id = self.namespace_id(&namespace).await?;
        if let Some(info) = context.info() {
            let length = i64::try_from(request.query.len()).unwrap_or(i64::MAX);
            VISIBILITY_LIST_WORKFLOWS_QUERY_LENGTH
                .with(&info.metrics)
                .record(length);
        }
        let token = request.next_page_token.into();
        let page = self.list(namespace, namespace_id, page_size, token, request.query);
        let page = page.await?;
        Ok(ListWorkflowExecutionsResponse {
            executions: page.executions,
            next_page_token: page.next_page_token.into(),
        })
    }

    pub(super) async fn scan_workflow_executions(
        &self,
        context: Context,
        request: ScanWorkflowExecutionsRequest,
    ) -> Result<ScanWorkflowExecutionsResponse, Status> {
        let request = ListWorkflowExecutionsRequest {
            namespace: request.namespace,
            page_size: request.page_size,
            next_page_token: request.next_page_token,
            query: request.query,
        };
        let response = self.list_workflow_executions(context, request).await?;
        Ok(ScanWorkflowExecutionsResponse {
            executions: response.executions,
            next_page_token: response.next_page_token,
        })
    }

    pub(super) async fn count_workflow_executions(
        &self,
        _: Context,
        request: CountWorkflowExecutionsRequest,
    ) -> Result<CountWorkflowExecutionsResponse, Status> {
        let request = CountRequest {
            namespace_id: self.namespace_id(&request.namespace).await?,
            namespace: request.namespace,
            query: request.query,
        };
        let count = self.stores.visibility.count_workflow_executions(&request);
        let count = count.await.map_err(ServiceError::from)?;
        Ok(CountWorkflowExecutionsResponse {
            count: count.count,
            groups: count.groups,
        })
    }

    pub(super) async fn get_cluster_info(
        &self,
        context: Context,
        _: GetClusterInfoRequest,
    ) -> Result<GetClusterInfoResponse, Status> {
        let caller = CallerInfo::from_metadata(&context.metadata);
        let store = &self.stores.cluster_metadata;
        let cluster = store.current_cluster_metadata(&caller).await?.metadata;
        let clients = headers::SUPPORTED_CLIENTS.iter();
        Ok(GetClusterInfoResponse {
            supported_clients: clients
                .map(|(name, versions)| ((*name).into(), (*versions).into()))
                .collect(),
            server_version: headers::SERVER_VERSION.into(),
            cluster_id: cluster.cluster_id,
            version_info: cluster.version_info,
            cluster_name: cluster.cluster_name,
            history_shard_count: cluster.history_shard_count,
            persistence_store: self.stores.execution_store_name.clone(),
            visibility_store: self.stores.visibility.store_names().join(","),
            failover_version_increment: cluster.failover_version_increment,
            initial_failover_version: cluster.initial_failover_version,
        })
    }
}
