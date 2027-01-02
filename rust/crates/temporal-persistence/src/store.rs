//! The store traits every database implements (`go/common/persistence/persistence_interface.go`).
//!
//! Go passes a deadline in the context. Here the caller drops the future or wraps it in
//! `tokio::time::timeout`; dropping one rolls back its open transaction.

use std::sync::Arc;

use async_trait::async_trait;

use crate::blob::DataBlob;
use crate::error::Result;
use crate::types::*;

#[async_trait]
pub trait ShardStore: Send + Sync {
    fn name(&self) -> &str;
    fn cluster_name(&self) -> &str;
    async fn get_or_create_shard(&self, request: GetOrCreateShardRequest) -> Result<DataBlob>;
    async fn update_shard(&self, request: &UpdateShardRequest) -> Result<()>;
    async fn assert_shard_ownership(&self, request: &AssertShardOwnershipRequest) -> Result<()>;
}

#[async_trait]
pub trait TaskStore: Send + Sync {
    fn name(&self) -> &str;
    async fn create_task_queue(&self, request: &CreateTaskQueueRequest) -> Result<()>;
    async fn get_task_queue(&self, request: &GetTaskQueueRequest) -> Result<GetTaskQueueResponse>;
    async fn update_task_queue(&self, request: &UpdateTaskQueueRequest) -> Result<()>;
    async fn list_task_queue(
        &self,
        request: &ListTaskQueueRequest,
    ) -> Result<ListTaskQueueResponse>;
    async fn delete_task_queue(&self, request: &DeleteTaskQueueRequest) -> Result<()>;
    async fn create_tasks(&self, request: &CreateTasksRequest) -> Result<CreateTasksResponse>;
    async fn get_tasks(&self, request: &GetTasksRequest) -> Result<GetTasksResponse>;
    /// The number of rows deleted, or `UNKNOWN_NUM_ROWS_AFFECTED`.
    async fn complete_tasks_less_than(&self, request: &CompleteTasksLessThanRequest)
    -> Result<i64>;
    async fn get_task_queue_user_data(
        &self,
        namespace_id: &str,
        task_queue: &str,
    ) -> Result<TaskQueueUserData>;
    /// Also fills in the output fields of each update.
    async fn update_task_queue_user_data(
        &self,
        request: &mut UpdateTaskQueueUserDataRequest,
    ) -> Result<()>;
    async fn list_task_queue_user_data_entries(
        &self,
        request: &ListTaskQueueUserDataEntriesRequest,
    ) -> Result<ListTaskQueueUserDataEntriesResponse>;
    async fn get_task_queues_by_build_id(
        &self,
        namespace_id: &str,
        build_id: &str,
    ) -> Result<Vec<String>>;
    async fn count_task_queues_by_build_id(
        &self,
        namespace_id: &str,
        build_id: &str,
    ) -> Result<i64>;
}

#[async_trait]
pub trait MetadataStore: Send + Sync {
    fn name(&self) -> &str;
    async fn create_namespace(&self, request: &CreateNamespaceRequest) -> Result<()>;
    async fn get_namespace(&self, request: &GetNamespaceRequest) -> Result<GetNamespaceResponse>;
    async fn update_namespace(&self, request: &UpdateNamespaceRequest) -> Result<()>;
    async fn rename_namespace(&self, request: &RenameNamespaceRequest) -> Result<()>;
    async fn delete_namespace(&self, id: &str) -> Result<()>;
    async fn delete_namespace_by_name(&self, name: &str) -> Result<()>;
    async fn list_namespaces(&self, request: &PageRequest) -> Result<ListNamespacesResponse>;
    /// The notification version of the namespace table.
    async fn get_metadata(&self) -> Result<i64>;
}

#[async_trait]
pub trait ClusterMetadataStore: Send + Sync {
    /// Validate a cursor even when a filter rules out every known member.
    /// Backends with opaque paging state leave validation to the driver.
    fn validate_member_cursor(&self, _token: &[u8]) -> Result<()> {
        Ok(())
    }
    fn name(&self) -> &str;
    async fn list_cluster_metadata(
        &self,
        request: &PageRequest,
    ) -> Result<ListClusterMetadataResponse>;
    async fn get_cluster_metadata(&self, cluster_name: &str) -> Result<ClusterMetadata>;
    async fn save_cluster_metadata(&self, request: &SaveClusterMetadataRequest) -> Result<bool>;
    async fn delete_cluster_metadata(&self, cluster_name: &str) -> Result<()>;
    async fn get_cluster_members(
        &self,
        request: &GetClusterMembersRequest,
    ) -> Result<GetClusterMembersResponse>;
    async fn upsert_cluster_membership(
        &self,
        request: &UpsertClusterMembershipRequest,
    ) -> Result<()>;
    async fn prune_cluster_membership(&self) -> Result<()>;
}

#[async_trait]
pub trait ExecutionStore: Send + Sync {
    fn name(&self) -> &str;

    /// Go's optional `RunAlreadyExistsChecker`.
    fn supports_check_run_already_exists(&self) -> bool {
        false
    }

    async fn create_workflow_execution(
        &self,
        request: &CreateWorkflowExecutionRequest,
    ) -> Result<()>;
    async fn create_workflow_execution_guarded(
        &self,
        request: &CreateWorkflowExecutionRequest,
        check_owner: &(dyn Fn() -> Result<()> + Sync),
    ) -> Result<()> {
        check_owner()?;
        self.create_workflow_execution(request).await
    }
    async fn update_workflow_execution(
        &self,
        request: &UpdateWorkflowExecutionRequest,
    ) -> Result<()>;
    async fn update_workflow_execution_guarded(
        &self,
        request: &UpdateWorkflowExecutionRequest,
        check_owner: &(dyn Fn() -> Result<()> + Sync),
    ) -> Result<()> {
        check_owner()?;
        self.update_workflow_execution(request).await
    }
    async fn conflict_resolve_workflow_execution(
        &self,
        request: &ConflictResolveWorkflowExecutionRequest,
    ) -> Result<()>;
    /// Publish an existing reset winner and its terminated base together.
    async fn publish_reset_signal(
        &self,
        _request: &ConflictResolveWorkflowExecutionRequest,
    ) -> Result<()> {
        Err(crate::error::PersistenceError::InvalidPersistenceRequest(
            "atomic reset publication unsupported".into(),
        ))
    }
    async fn set_workflow_execution(&self, request: &SetWorkflowExecutionRequest) -> Result<()>;
    async fn delete_workflow_execution(&self, request: &WorkflowKeyRequest) -> Result<()>;
    async fn delete_current_workflow_execution(&self, request: &WorkflowKeyRequest) -> Result<()>;
    async fn get_current_execution(
        &self,
        request: &WorkflowKeyRequest,
    ) -> Result<GetCurrentExecutionResponse>;
    async fn get_workflow_execution(
        &self,
        request: &WorkflowKeyRequest,
    ) -> Result<GetWorkflowExecutionResponse>;
    async fn list_concrete_executions(
        &self,
        shard_id: i32,
        request: &PageRequest,
    ) -> Result<ListConcreteExecutionsResponse>;

    async fn add_history_tasks(&self, request: &AddHistoryTasksRequest) -> Result<()>;
    async fn get_history_tasks(
        &self,
        request: &GetHistoryTasksRequest,
    ) -> Result<GetHistoryTasksResponse>;
    async fn complete_history_task(&self, request: &CompleteHistoryTaskRequest) -> Result<()>;
    async fn range_complete_history_tasks(
        &self,
        request: &RangeCompleteHistoryTasksRequest,
    ) -> Result<()>;

    async fn put_replication_task_to_dlq(
        &self,
        request: &PutReplicationTaskToDlqRequest,
    ) -> Result<()>;
    async fn get_replication_tasks_from_dlq(
        &self,
        request: &GetReplicationTasksFromDlqRequest,
    ) -> Result<GetHistoryTasksResponse>;
    async fn delete_replication_task_from_dlq(
        &self,
        request: &DeleteReplicationTaskFromDlqRequest,
    ) -> Result<()>;
    async fn range_delete_replication_task_from_dlq(
        &self,
        request: &RangeDeleteReplicationTaskFromDlqRequest,
    ) -> Result<()>;
    async fn is_replication_dlq_empty(
        &self,
        request: &GetReplicationTasksFromDlqRequest,
    ) -> Result<bool>;

    async fn append_history_nodes(&self, request: &AppendHistoryNodesRequest) -> Result<()>;
    async fn delete_history_nodes(&self, request: &DeleteHistoryNodesRequest) -> Result<()>;
    async fn read_history_branch(
        &self,
        request: &ReadHistoryBranchRequest,
    ) -> Result<ReadHistoryBranchResponse>;
    async fn fork_history_branch(&self, request: &ForkHistoryBranchRequest) -> Result<()>;
    async fn delete_history_branch(&self, request: &DeleteHistoryBranchRequest) -> Result<()>;
    /// The serialized `HistoryTreeInfo` of every branch in the tree of the given branch.
    async fn get_history_tree_containing_branch(
        &self,
        shard_id: i32,
        branch_token: &[u8],
    ) -> Result<Vec<DataBlob>>;
    async fn get_all_history_tree_branches(
        &self,
        request: &PageRequest,
    ) -> Result<GetAllHistoryTreeBranchesResponse>;
}

/// The namespace replication queue and its dead letter queue.
#[async_trait]
pub trait Queue: Send + Sync {
    async fn init(&self, blob: &DataBlob) -> Result<()>;
    async fn enqueue_message(&self, blob: &DataBlob) -> Result<()>;
    /// Messages after `last_message_id`.
    async fn read_messages(
        &self,
        last_message_id: i64,
        max_count: i32,
    ) -> Result<Vec<QueueMessage>>;
    async fn delete_messages_before(&self, message_id: i64) -> Result<()>;
    async fn update_ack_level(&self, metadata: &QueueMetadata) -> Result<()>;
    async fn get_ack_levels(&self) -> Result<QueueMetadata>;

    async fn enqueue_message_to_dlq(&self, blob: &DataBlob) -> Result<i64>;
    /// Messages with IDs in `(first, last]`, and the next page token.
    async fn read_messages_from_dlq(
        &self,
        first_message_id: i64,
        last_message_id: i64,
        page_size: i32,
        page_token: &[u8],
    ) -> Result<(Vec<QueueMessage>, Vec<u8>)>;
    async fn delete_message_from_dlq(&self, message_id: i64) -> Result<()>;
    /// Deletes IDs in `(first, last]`.
    async fn range_delete_messages_from_dlq(
        &self,
        first_message_id: i64,
        last_message_id: i64,
    ) -> Result<()>;
    /// Deletes the messages whose ID still has the same content, and returns how many. Not in Go: the
    /// IDs of an empty queue start again, so an ID alone may meanwhile name another message.
    async fn delete_unchanged_messages_from_dlq(&self, messages: &[QueueMessage]) -> Result<i64>;
    async fn update_dlq_ack_level(&self, metadata: &QueueMetadata) -> Result<()>;
    async fn get_dlq_ack_levels(&self) -> Result<QueueMetadata>;
}

#[async_trait]
pub trait QueueV2: Send + Sync {
    /// Returns the ID of the new message.
    async fn enqueue_message(
        &self,
        queue_type: i32,
        queue_name: &str,
        blob: &DataBlob,
    ) -> Result<i64>;
    async fn read_messages(
        &self,
        queue_type: i32,
        queue_name: &str,
        page: &PageRequest,
    ) -> Result<ReadMessagesResponse>;
    async fn create_queue(&self, queue_type: i32, queue_name: &str) -> Result<()>;
    /// Deletes messages up to and including the ID. `None` if the queue never had a message,
    /// where Go returns a nil response.
    async fn range_delete_messages(
        &self,
        queue_type: i32,
        queue_name: &str,
        inclusive_max_message_id: i64,
    ) -> Result<Option<i64>>;
    async fn list_queues(&self, queue_type: i32, page: &PageRequest) -> Result<ListQueuesResponse>;
}

#[async_trait]
pub trait NexusEndpointStore: Send + Sync {
    fn name(&self) -> &str;
    async fn create_or_update_nexus_endpoint(
        &self,
        last_known_table_version: i64,
        endpoint: &NexusEndpoint,
    ) -> Result<()>;
    async fn delete_nexus_endpoint(&self, last_known_table_version: i64, id: &str) -> Result<()>;
    async fn get_nexus_endpoint(&self, id: &str) -> Result<NexusEndpoint>;
    async fn list_nexus_endpoints(
        &self,
        request: &ListNexusEndpointsRequest,
    ) -> Result<ListNexusEndpointsResponse>;
}

#[async_trait]
pub trait DataStoreFactory: Send + Sync {
    fn new_task_store(&self) -> Result<Arc<dyn TaskStore>>;
    fn new_fair_task_store(&self) -> Result<Arc<dyn TaskStore>>;
    fn new_shard_store(&self) -> Result<Arc<dyn ShardStore>>;
    fn new_metadata_store(&self) -> Result<Arc<dyn MetadataStore>>;
    fn new_execution_store(&self) -> Result<Arc<dyn ExecutionStore>>;
    fn new_queue(&self, queue_type: i32) -> Result<Arc<dyn Queue>>;
    fn new_queue_v2(&self) -> Result<Arc<dyn QueueV2>>;
    fn new_cluster_metadata_store(&self) -> Result<Arc<dyn ClusterMetadataStore>>;
    fn new_nexus_endpoint_store(&self) -> Result<Arc<dyn NexusEndpointStore>>;
    async fn close(&self);
}
