//! Administrative requests routed to the owning history hosts.
use super::*;

impl AdminHandler {
    pub(super) async fn get_replication_messages(
        &self, context: Context, request: GetReplicationMessagesRequest,
    ) -> Result<GetReplicationMessagesResponse, Status> {
        if request.cluster_name.is_empty() {
            return Err(ServiceError::invalid_argument("Cluster name is not set.").into());
        }
        let request = history::GetReplicationMessagesRequest {
            cluster_name: request.cluster_name, tokens: request.tokens,
        };
        let response = self.parts.history.get_replication_messages(context.call(request)).await?.into_inner();
        Ok(GetReplicationMessagesResponse { shard_messages: response.shard_messages })
    }


    pub(super) async fn sync_workflow_state(
        &self, context: Context, request: SyncWorkflowStateRequest,
    ) -> Result<SyncWorkflowStateResponse, Status> {
        validate_execution(request.execution.as_ref())?;
        let request = history::SyncWorkflowStateRequest {
            namespace_id: request.namespace_id, execution: request.execution,
            version_histories: request.version_histories, versioned_transition: request.versioned_transition,
            target_cluster_id: request.target_cluster_id, archetype_id: request.archetype_id,
        };
        let response = self.parts.history.sync_workflow_state(context.call(request)).await?.into_inner();
        Ok(SyncWorkflowStateResponse { versioned_transition_artifact: response.versioned_transition_artifact })
    }
}
