//! Administrative requests routed to the owning history hosts.
use super::*;

impl AdminHandler {
    pub(super) async fn get_replication_messages(
        &self,
        context: Context,
        request: GetReplicationMessagesRequest,
    ) -> Result<GetReplicationMessagesResponse, Status> {
        if request.cluster_name.is_empty() {
            return Err(ServiceError::invalid_argument("Cluster name is not set.").into());
        }
        let request = history::GetReplicationMessagesRequest {
            cluster_name: request.cluster_name,
            tokens: request.tokens,
        };
        let response = self
            .parts
            .history
            .get_replication_messages(context.call(request))
            .await?
            .into_inner();
        Ok(GetReplicationMessagesResponse {
            shard_messages: response.shard_messages,
        })
    }

    pub(super) async fn sync_workflow_state(
        &self,
        context: Context,
        request: SyncWorkflowStateRequest,
    ) -> Result<SyncWorkflowStateResponse, Status> {
        validate_execution(request.execution.as_ref())?;
        let request = history::SyncWorkflowStateRequest {
            namespace_id: request.namespace_id,
            execution: request.execution,
            version_histories: request.version_histories,
            versioned_transition: request.versioned_transition,
            target_cluster_id: request.target_cluster_id,
            archetype_id: request.archetype_id,
        };
        let response = self
            .parts
            .history
            .sync_workflow_state(context.call(request))
            .await?
            .into_inner();
        Ok(SyncWorkflowStateResponse {
            versioned_transition_artifact: response.versioned_transition_artifact,
        })
    }
}

use temporal_namespace_store::replication::TaskExecutor;
use temporal_persistence::manager::NamespaceReplicationQueue;
use temporal_proto::temporal::server::api::{
    enums::v1::DeadLetterQueueType, replication::v1::ReplicationMessages,
};

fn end(id: i64) -> i64 {
    if id <= 0 { i64::MAX } else { id }
}

fn unsupported() -> Status {
    ServiceError::invalid_argument("The DLQ type is not supported.").into()
}

impl AdminHandler {
    pub fn with_namespace_queue(mut self, queue: NamespaceReplicationQueue) -> Self {
        self.namespace_queue = Some(queue);
        self
    }

    /// Without it, merging the dead letter queue of namespaces is not supported.
    pub fn with_namespace_executor(mut self, executor: TaskExecutor) -> Self {
        self.namespace_executor = Some(executor);
        self
    }

    fn queue(&self) -> Result<&NamespaceReplicationQueue, Status> {
        self.namespace_queue
            .as_ref()
            .ok_or_else(|| Status::unknown("namespace replication queue not enabled for cluster"))
    }

    pub(super) async fn get_namespace_replication_messages(
        &self,
        _: Context,
        request: GetNamespaceReplicationMessagesRequest,
    ) -> Result<GetNamespaceReplicationMessagesResponse, Status> {
        let queue = self.queue()?;
        let mut after = request.last_retrieved_message_id;
        if after == -1
            && let Ok(levels) = queue.get_ack_levels().await
            && let Some(level) = levels.get(&request.cluster_name)
        {
            after = *level;
        }
        let (tasks, last_retrieved_message_id) = queue
            .get_replication_messages(after, 100)
            .await
            .map_err(ServiceError::from)?;
        if request.last_processed_message_id != -1
            && let Err(error) = queue
                .update_ack_level(request.last_processed_message_id, &request.cluster_name)
                .await
        {
            tracing::warn!(%error, "Failed to update namespace replication queue ack level");
        }
        Ok(GetNamespaceReplicationMessagesResponse {
            messages: Some(ReplicationMessages {
                replication_tasks: tasks.into_iter().map(|t| t.into_message()).collect(),
                last_retrieved_message_id,
                ..Default::default()
            }),
        })
    }

    pub(super) async fn get_dlq_messages(
        &self,
        context: Context,
        request: GetDlqMessagesRequest,
    ) -> Result<GetDlqMessagesResponse, Status> {
        let limit = if request.maximum_page_size <= 0 {
            1000
        } else {
            request.maximum_page_size
        };
        let end = end(request.inclusive_end_message_id);
        match request.r#type() {
            DeadLetterQueueType::Replication => {
                let request = history::GetDlqMessagesRequest {
                    r#type: request.r#type,
                    shard_id: request.shard_id,
                    source_cluster: request.source_cluster,
                    inclusive_end_message_id: end,
                    maximum_page_size: limit,
                    next_page_token: request.next_page_token,
                };
                let page = self
                    .parts
                    .history
                    .get_dlq_messages(context.call(request))
                    .await?
                    .into_inner();
                Ok(GetDlqMessagesResponse {
                    r#type: page.r#type,
                    replication_tasks: page.replication_tasks,
                    replication_tasks_info: page.replication_tasks_info,
                    next_page_token: page.next_page_token,
                })
            }
            DeadLetterQueueType::Namespace => {
                let queue = self.queue()?;
                let after = queue
                    .get_dlq_ack_level()
                    .await
                    .map_err(ServiceError::from)?;
                let (tasks, token) = queue
                    .get_messages_from_dlq(after, end, limit, &request.next_page_token)
                    .await
                    .map_err(ServiceError::from)?;
                Ok(GetDlqMessagesResponse {
                    replication_tasks: tasks.into_iter().map(|t| t.into_message()).collect(),
                    next_page_token: token.into(),
                    ..Default::default()
                })
            }
            _ => Err(unsupported()),
        }
    }

    pub(super) async fn purge_dlq_messages(
        &self,
        context: Context,
        request: PurgeDlqMessagesRequest,
    ) -> Result<PurgeDlqMessagesResponse, Status> {
        let end = end(request.inclusive_end_message_id);
        match request.r#type() {
            DeadLetterQueueType::Replication => {
                let request = history::PurgeDlqMessagesRequest {
                    r#type: request.r#type,
                    shard_id: request.shard_id,
                    source_cluster: request.source_cluster,
                    inclusive_end_message_id: end,
                };
                self.parts
                    .history
                    .purge_dlq_messages(context.call(request))
                    .await?;
            }
            DeadLetterQueueType::Namespace => {
                let queue = self.queue()?;
                let after = queue
                    .get_dlq_ack_level()
                    .await
                    .map_err(ServiceError::from)?;
                queue
                    .range_delete_messages_from_dlq(after, end)
                    .await
                    .map_err(ServiceError::from)?;
                if let Err(error) = queue.update_dlq_ack_level(end).await {
                    tracing::error!(%error, "Failed to update DLQ ack level after purging messages");
                }
            }
            _ => return Err(unsupported()),
        }
        Ok(PurgeDlqMessagesResponse {})
    }

    pub(super) async fn merge_dlq_messages(
        &self,
        context: Context,
        request: MergeDlqMessagesRequest,
    ) -> Result<MergeDlqMessagesResponse, Status> {
        match request.r#type() {
            DeadLetterQueueType::Replication => {}
            DeadLetterQueueType::Namespace => {
                let queue = self.queue()?;
                let executor = self.namespace_executor.as_ref().ok_or_else(|| {
                    ServiceError::unimplemented("namespace replication task execution")
                })?;
                let next_page_token = temporal_namespace_store::replication::merge_dlq(
                    executor,
                    queue,
                    end(request.inclusive_end_message_id),
                    request.maximum_page_size,
                    &request.next_page_token,
                )
                .await?;
                return Ok(MergeDlqMessagesResponse {
                    next_page_token: next_page_token.into(),
                });
            }
            _ => return Err(unsupported()),
        }
        let history = history::MergeDlqMessagesRequest {
            r#type: request.r#type,
            shard_id: request.shard_id,
            source_cluster: request.source_cluster,
            inclusive_end_message_id: end(request.inclusive_end_message_id),
            maximum_page_size: request.maximum_page_size,
            next_page_token: request.next_page_token.clone(),
        };
        self.parts
            .history
            .merge_dlq_messages(context.call(history))
            .await?;
        // The pinned admin service returns the input token even when History supplies a new one.
        Ok(MergeDlqMessagesResponse {
            next_page_token: request.next_page_token,
        })
    }
}
