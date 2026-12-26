//! What happened to executions, and their state.

use temporal_common::{
    error::ServiceError,
    headers::{self, FEATURE_FOLLOWS_NEXT_RUN_ID},
    log::tags as log_tags,
};
use temporal_proto::temporal::{
    api::{
        common::v1::WorkflowExecution, enums::v1::HistoryEventFilterType, workflowservice::v1::*,
    },
    server::api::historyservice::v1 as history,
};
use temporal_validation::{
    defaults,
    histories::{View, process_internal},
};
use temporal_worker_versioning::overrides::add_v31_info;
use tonic::Status;

use super::{Context, WorkflowHandler, validate_execution};

mod archived;
pub(super) use archived::ArchiveReads;

/// The most events of a page, whatever the settings and the request say.
const MAX_PAGE_SIZE: i32 = 256;

impl WorkflowHandler {
    /// Checks the execution, fills in and limits the page size, and returns the namespace ID.
    async fn prepare_history(
        &self,
        namespace: &str,
        execution: Option<&WorkflowExecution>,
        page_size: &mut i32,
    ) -> Result<String, ServiceError> {
        let execution = validate_execution(execution)?;
        if *page_size <= 0 {
            let default = self.limits.history_page_size.value(namespace);
            *page_size = i32::try_from(default).unwrap_or(i32::MAX);
        }
        let namespace_id = self.namespace_id(namespace).await?;
        if *page_size > MAX_PAGE_SIZE {
            tracing::warn!(
                { log_tags::WORKFLOW_ID } = execution.workflow_id,
                { log_tags::WORKFLOW_RUN_ID } = execution.run_id,
                { log_tags::WORKFLOW_NAMESPACE_ID } = namespace_id,
                { log_tags::WORKFLOW_SIZE } = *page_size,
                "GetHistory page size is larger than threshold"
            );
            *page_size = MAX_PAGE_SIZE;
        }
        Ok(namespace_id)
    }

    pub(super) async fn get_workflow_execution_history(
        &self,
        context: Context,
        mut request: GetWorkflowExecutionHistoryRequest,
    ) -> Result<GetWorkflowExecutionHistoryResponse, Status> {
        defaults::history_event_filter_type(&mut request.history_event_filter_type);
        let namespace = request.namespace.clone();
        let namespace_id = self
            .prepare_history(
                &namespace,
                request.execution.as_ref(),
                &mut request.maximum_page_size,
            )
            .await?;
        if let Some(reads) = &self.archive_reads
            && !request.skip_archival
            && reads.config.is_read_enabled()
            && self
                .history_missing(&context, &namespace_id, &request)
                .await
        {
            let namespace = self.registry.by_id(&namespace_id).await?;
            let uri = namespace.history_archival().uri;
            return Ok(reads.get(uri, namespace_id, request).await?);
        }
        let view = View {
            close_event_only: request.history_event_filter_type()
                == HistoryEventFilterType::CloseEvent,
            follows_next_run_id: headers::client_supports_feature(
                &context.metadata,
                FEATURE_FOLLOWS_NEXT_RUN_ID,
            ),
        };
        let request = history::GetWorkflowExecutionHistoryRequest {
            namespace_id,
            request: Some(request),
        };
        let mut response = self
            .history
            .get_workflow_execution_history(context.call(request))
            .await?
            .into_inner();
        process_internal(&self.search_attributes, &mut response, &namespace, view).await?;
        Ok(response.response.unwrap_or_default())
    }

    pub(super) async fn get_workflow_execution_history_reverse(
        &self,
        context: Context,
        mut request: GetWorkflowExecutionHistoryReverseRequest,
    ) -> Result<GetWorkflowExecutionHistoryReverseResponse, Status> {
        let namespace_id = self
            .prepare_history(
                &request.namespace,
                request.execution.as_ref(),
                &mut request.maximum_page_size,
            )
            .await?;
        let request = history::GetWorkflowExecutionHistoryReverseRequest {
            namespace_id,
            request: Some(request),
        };
        let response = self
            .history
            .get_workflow_execution_history_reverse(context.call(request))
            .await?;
        Ok(response.into_inner().response.unwrap_or_default())
    }

    pub(super) async fn describe_workflow_execution(
        &self,
        context: Context,
        request: DescribeWorkflowExecutionRequest,
    ) -> Result<DescribeWorkflowExecutionResponse, Status> {
        let namespace = request.namespace.clone();
        let namespace_id = self.namespace_id(&namespace).await?;
        validate_execution(request.execution.as_ref())?;
        let request = history::DescribeWorkflowExecutionRequest {
            namespace_id,
            request: Some(request),
        };
        let mut response = self
            .history
            .describe_workflow_execution(context.call(request))
            .await?
            .into_inner();
        if let Some(info) = &mut response.workflow_execution_info {
            self.search_attributes
                .outgoing(&mut info.search_attributes, &namespace)
                .await?;
            if let Some(versioning) = &mut info.versioning_info {
                add_v31_info(versioning);
            }
        }
        Ok(DescribeWorkflowExecutionResponse {
            execution_config: response.execution_config,
            workflow_execution_info: response.workflow_execution_info,
            pending_activities: response.pending_activities,
            pending_children: response.pending_children,
            pending_workflow_task: response.pending_workflow_task,
            callbacks: response.callbacks,
            pending_nexus_operations: response.pending_nexus_operations,
            workflow_extended_info: response.workflow_extended_info,
        })
    }

    /// All search attributes that queries can use.
    pub(super) async fn get_search_attributes(
        &self,
        _: Context,
        _: GetSearchAttributesRequest,
    ) -> Result<GetSearchAttributesResponse, Status> {
        let types = self.search_attributes.types().await?.all().into_iter();
        Ok(GetSearchAttributesResponse {
            keys: types.map(|(name, t)| (name, t.into())).collect(),
        })
    }
}
