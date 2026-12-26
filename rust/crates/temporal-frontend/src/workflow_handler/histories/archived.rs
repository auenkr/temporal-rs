use temporal_common::archival::{HistoryRequest, read_history_page};
use temporal_common::error::ServiceError;
use temporal_namespace::archival::ClusterArchival;
use temporal_persistence::archival::HistoryProvider;
use temporal_proto::temporal::api::history::v1::{History, history_event::Attributes};
use temporal_proto::temporal::api::workflowservice::v1::{
    GetWorkflowExecutionHistoryRequest, GetWorkflowExecutionHistoryResponse,
};
use temporal_proto::temporal::server::api::historyservice::v1::GetMutableStateRequest;

use super::{Context, WorkflowHandler};

pub(in crate::workflow_handler) struct ArchiveReads {
    pub(super) config: ClusterArchival,
    provider: HistoryProvider,
}

impl WorkflowHandler {
    pub fn with_archive_reads(
        mut self,
        config: ClusterArchival,
        provider: HistoryProvider,
    ) -> Self {
        self.archive_reads = Some(ArchiveReads { config, provider });
        self
    }

    pub(super) async fn history_missing(
        &self,
        context: &Context,
        namespace_id: &str,
        request: &GetWorkflowExecutionHistoryRequest,
    ) -> bool {
        let Some(execution) = request.execution.as_ref() else {
            return false;
        };
        if execution.run_id.is_empty() {
            return false;
        }
        let probe = GetMutableStateRequest {
            namespace_id: namespace_id.into(),
            execution: Some(execution.clone()),
            ..Default::default()
        };
        self.history
            .get_mutable_state(context.call(probe))
            .await
            .is_err_and(|status| status.code() == tonic::Code::NotFound)
    }
}

impl ArchiveReads {
    pub(super) async fn get(
        &self,
        uri: String,
        namespace_id: String,
        request: GetWorkflowExecutionHistoryRequest,
    ) -> Result<GetWorkflowExecutionHistoryResponse, ServiceError> {
        if uri.is_empty() {
            return Err(ServiceError::invalid_argument(
                "Requested workflow history not found, may have passed retention period.",
            ));
        }
        let provider = self.provider;
        let first = request.next_page_token.is_empty();
        let page = tokio::task::spawn_blocking(move || {
            let directory = provider
                .resolve(&uri)
                .map_err(|_| ServiceError::invalid_argument("URI is invalid"))?;
            let execution = request.execution.expect("validated execution");
            let read = HistoryRequest {
                namespace_id: &namespace_id,
                workflow_id: &execution.workflow_id,
                run_id: &execution.run_id,
                close_failover_version: None,
                next_page_token: (!first).then_some(request.next_page_token.as_ref()),
                page_size: request.maximum_page_size.into(),
            };
            read_history_page(&directory, &read)
        })
        .await
        .map_err(|error| ServiceError::internal(error.to_string()))??;
        let history = History {
            events: page
                .batches
                .into_iter()
                .flat_map(|batch| batch.events)
                .collect(),
        };
        let attributes = history
            .events
            .first()
            .and_then(|event| event.attributes.as_ref());
        let context = match attributes {
            Some(Attributes::WorkflowExecutionStartedEventAttributes(start)) if first => {
                start.propagated_nexus_serialization_context.clone()
            }
            _ => None,
        };
        Ok(GetWorkflowExecutionHistoryResponse {
            archived: true,
            history: Some(history),
            next_page_token: page.next_page_token.unwrap_or_default().into(),
            propagated_nexus_serialization_context: context,
            ..Default::default()
        })
    }
}
