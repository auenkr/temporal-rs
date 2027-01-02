//! History RPC dispatch. The shard owns one workflow cache and one queue
//! engine. Dropping the engine on shard shutdown also drops its cached runs.
pub mod concurrency;
mod deletion;
pub(crate) mod dlq;
pub mod health;
mod legacy_dlq;
mod namespace_mutation;
mod nexus;
pub mod remote;
mod replication;
pub use replication::ActivityProgress;
pub(crate) use replication::checkpoint as replication_checkpoint;
pub(crate) use replication::positions as replication_positions;
mod replication_poll;
mod replication_sync;
mod scheduler;
mod standalone;
mod system_nexus;
mod task_admin;
mod worker_group;
use std::sync::Arc;

use async_trait::async_trait;
use temporal_common::error::ServiceError;
use temporal_persistence::PersistenceError;
use temporal_proto::temporal::server::api::historyservice::v1::*;
use tonic::{Request, Response, Status};

use crate::engine::{Matching, WorkflowApi};
use crate::error::{Error, Result};
use crate::shard::{Controller, Engine, EngineFactory, ShardContext, ShardImplFactory, TaskMap};

/// Wrap the configured queue factory at service startup. Its notifications
/// and shutdown semantics remain unchanged.
pub struct WorkflowEngineFactory<F> {
    pub queues: Arc<dyn EngineFactory>,
    pub workflows: F,
}

#[derive(Default)]
struct ReplicationWatermark {
    last_id: Option<i64>,
    visibility: Option<crate::time::Time>,
    refresh: Option<crate::time::Time>,
}

struct WorkflowEngine {
    replication_max: std::sync::Mutex<ReplicationWatermark>,
    queues: Arc<dyn Engine>,
    api: WorkflowApi,
}

#[async_trait]
impl<F> EngineFactory for WorkflowEngineFactory<F>
where
    F: Fn(&Arc<dyn ShardContext>) -> WorkflowApi + Send + Sync,
{
    async fn create_engine(&self, shard: Arc<dyn ShardContext>) -> Arc<dyn Engine> {
        let api = (self.workflows)(&shard);
        let queues = self.queues.create_engine(shard).await;
        Arc::new(WorkflowEngine {
            queues,
            api,
            replication_max: Default::default(),
        })
    }
}

#[async_trait]
impl Engine for WorkflowEngine {
    fn workflows(&self) -> Option<&WorkflowApi> {
        Some(&self.api)
    }

    fn notify_new_tasks(&self, tasks: &TaskMap) {
        if let Some(batch) = tasks.get(&crate::tasks::Category::REPLICATION) {
            let mut max = self
                .replication_max
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            for task in batch.iter().filter(|task| task.task_id > 0) {
                max.last_id = max.last_id.max(Some(task.task_id));
                max.visibility = max.visibility.max(Some(task.visibility_time));
            }
        }
        self.queues.notify_new_tasks(tasks);
    }

    fn max_replication_task(&self) -> Option<(i64, crate::time::Time)> {
        let max = self
            .replication_max
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        Some((
            max.last_id?,
            max.visibility.unwrap_or_else(chrono::Utc::now),
        ))
    }

    fn replication_poll_end(
        &self,
        high: i64,
        now: crate::time::Time,
        refresh: crate::time::Time,
    ) -> i64 {
        let mut max = self
            .replication_max
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let end = if max.refresh.is_none_or(|deadline| deadline < now) {
            max.refresh = Some(refresh);
            high
        } else {
            max.last_id
                .map_or(high, |id| high.min(id.saturating_add(1)))
        };
        max.last_id = Some(end - 1);
        end
    }

    async fn stop(&self) {
        self.queues.stop().await;
    }
}

pub struct HistoryHandler {
    pub remote_methods: remote::Registry,
    pub activity_progress: Arc<ActivityProgress>,
    pub deep: health::DeepHealth,
    pub grpc_health: Box<dyn Fn() -> tonic::codegen::BoxFuture<&'static str, Status> + Send + Sync>,
    pub visibility: Arc<dyn temporal_persistence_visibility_manager::VisibilityManager>,
    pub nexus_endpoints: temporal_persistence::manager::NexusEndpointManager,
    pub clients: Arc<dyn temporal_client::Bean>,
    /// Repeats requests, like Go's `resource.MatchingClient`.
    pub matching: Arc<dyn temporal_proto::temporal::server::api::matchingservice::v1::matching_service_server::MatchingService>,
    /// Does not. For sticky queries.
    pub raw_matching: Arc<dyn temporal_proto::temporal::server::api::matchingservice::v1::matching_service_server::MatchingService>,
    pub dynamic_config: Arc<temporal_dynamicconfig::Collection>,
    pub controller: Arc<Controller<ShardImplFactory>>,
    pub task_queues: temporal_persistence::manager::HistoryTaskQueueManager,
    pub current_host: String,
    pub owner: Box<dyn Fn(i32) -> Option<String> + Send + Sync>,
}

impl HistoryHandler {
    fn describe_host(
        &self,
        input: DescribeHistoryHostRequest,
    ) -> Result<DescribeHistoryHostResponse> {
        use temporal_proto::temporal::server::api::namespace::v1::NamespaceCacheInfo;
        if !input.namespace_id.is_empty()
            && let Some(execution) = input.workflow_execution
        {
            self.controller
                .shard_of_workflow(&input.namespace_id, &execution.workflow_id)?;
        } else if input.shard_id > 0 {
            self.controller.shard(input.shard_id)?;
        }
        let (ids, names) = self.controller.services().namespaces.registry_size();
        let shard_ids = self.controller.shard_ids();
        Ok(DescribeHistoryHostResponse {
            shards_number: shard_ids.len() as i32,
            shard_ids,
            namespace_cache: Some(NamespaceCacheInfo {
                items_in_cache_by_id_count: ids,
                items_in_cache_by_name_count: names,
            }),
            address: self.current_host.clone(),
        })
    }

    async fn mutable_state(
        &self,
        input: GetMutableStateRequest,
        deadline: Option<crate::time::Time>,
    ) -> std::result::Result<GetMutableStateResponse, Status> {
        if input.namespace_id.is_empty() {
            return Err(Status::invalid_argument("Namespace not set on request."));
        }
        let execution = input
            .execution
            .as_ref()
            .ok_or_else(|| Status::invalid_argument("WorkflowExecution not set on request."))?;
        let engine = self
            .engine(&input.namespace_id, &execution.workflow_id)
            .await
            .map_err(|e| self.status(e))?;
        let api = engine
            .workflows()
            .ok_or_else(|| Status::unimplemented("workflow engine not configured"))?;
        api.get_mutable_state(input, deadline)
            .await
            .map_err(|e| self.status(e))
    }

    async fn engine(&self, namespace: &str, workflow: &str) -> Result<Arc<dyn Engine>> {
        self.controller
            .shard_of_workflow(namespace, workflow)?
            .engine()
            .await
    }

    fn status(&self, error: Error) -> Status {
        use PersistenceError as P;
        match error {
            Error::Service(e) => e.into(),
            Error::Persistence(P::ShardOwnershipLost { shard_id, .. }) => {
                let owner = if shard_id > 0 {
                    (self.owner)(shard_id)
                } else {
                    None
                };
                ServiceError::shard_ownership_lost(&owner.unwrap_or_default(), &self.current_host)
                    .into()
            }
            Error::Persistence(
                P::AppendHistoryTimeout(msg) | P::WorkflowConditionFailed { msg, .. },
            ) => Status::unavailable(msg),
            Error::Persistence(P::CurrentWorkflowConditionFailed(e)) => Status::unavailable(e.msg),
            Error::Persistence(P::TransactionSizeLimit(msg)) => Status::invalid_argument(msg),
            Error::Persistence(P::Timeout(msg)) => Status::deadline_exceeded(msg),
            Error::Persistence(e) => ServiceError::from(e).into(),
            Error::NotPorted(msg) => Status::unimplemented(msg),
            // Go returns plain errors here.
            Error::Machine(e) => Status::unknown(e.to_string()),
            other => Status::internal(other.to_string()),
        }
    }
}

// Expand before async_trait so that the generated methods share the same
// lifetime transformation as the generated HistoryService trait.
macro_rules! workflow_methods {
    ($($method:ident $request:ident $response:ident $execution:ident $(.$nested:ident)* $([$component:ident])?),+ $(,)?) => {
        #[async_trait]
        impl history_service_server::HistoryService for HistoryHandler {
            async fn delete_workflow_visibility_record(&self, request: Request<DeleteWorkflowVisibilityRecordRequest>) -> std::result::Result<Response<DeleteWorkflowVisibilityRecordResponse>, Status> {
                self.remove_visibility(request.into_inner()).await.map(Response::new).map_err(|error| self.status(error))
            }

            async fn force_delete_workflow_execution(&self, request: Request<ForceDeleteWorkflowExecutionRequest>) -> std::result::Result<Response<ForceDeleteWorkflowExecutionResponse>, Status> {
                self.deep.observe("ForceDeleteWorkflowExecutionRequest", false, async {
                    self.force_delete(request.into_inner()).await.map(Response::new).map_err(|error| self.status(error))
                }).await
            }

            async fn delete_execution(&self, request: Request<DeleteExecutionRequest>) -> std::result::Result<Response<DeleteExecutionResponse>, Status> {
                self.deep.observe("DeleteExecutionRequest", false, async {
                    self.remove_execution(request.into_inner()).await.map(Response::new).map_err(|error| self.status(error))
                }).await
            }

            async fn replicate_workflow_state(&self, request: Request<ReplicateWorkflowStateRequest>) -> std::result::Result<Response<ReplicateWorkflowStateResponse>, Status> {
                self.deep.observe("ReplicateWorkflowStateRequest", false, async {
                    let input = request.into_inner();
                    let info = input.workflow_state.as_ref().and_then(|state| state.execution_info.as_ref())
                        .ok_or_else(|| Status::invalid_argument("Missing workflow execution info."))?;
                    let engine = self.engine(&info.namespace_id, &info.workflow_id).await.map_err(|error| self.status(error))?;
                    let api = engine.workflows().ok_or_else(|| Status::unimplemented("workflow engine not configured"))?;
                    api.replicate_workflow_state(input).await.map(Response::new).map_err(|error| self.status(error))
                }).await
            }

            async fn stream_workflow_replication_messages(
                &self,
                request: Request<tonic::Streaming<StreamWorkflowReplicationMessagesRequest>>,
            ) -> std::result::Result<Response<tonic::codegen::BoxStream<StreamWorkflowReplicationMessagesResponse>>, Status> {
                self.replication_stream(request).await
            }

            async fn deep_health_check(&self, _: Request<DeepHealthCheckRequest>) -> std::result::Result<Response<DeepHealthCheckResponse>, Status> {
                Ok(Response::new(self.deep.check((self.grpc_health)().await)))
            }

            async fn sync_shard_status(&self, request: Request<SyncShardStatusRequest>) -> std::result::Result<Response<SyncShardStatusResponse>, Status> {
                self.deep.observe("SyncShardStatusRequest", false, async {
                    let input = request.into_inner();
                    if input.source_cluster.is_empty() {
                        return Err(Status::invalid_argument("Source Cluster not set on request."));
                    }
                    if input.shard_id == 0 {
                        return Err(Status::invalid_argument("ShardId not set on request."));
                    }
                    let time = crate::time::time_value(input.status_time.as_ref());
                    if crate::time::is_zero(time) {
                        return Err(Status::invalid_argument("Timestamp not set on request."));
                    }
                    let shard = self.controller.shard(input.shard_id).map_err(|e| self.status(e))?;
                    shard.sync_remote_time(&input.source_cluster, time).await.map_err(|e| self.status(e))?;
                    Ok(Response::new(SyncShardStatusResponse {}))
                }).await
            }

            async fn sync_activity(&self, request: Request<SyncActivityRequest>) -> std::result::Result<Response<SyncActivityResponse>, Status> {
                self.deep.observe("SyncActivityRequest", false, async {
                    if !self.controller.services().clusters.is_global_namespace_enabled() {
                        return Err(Status::unavailable("The cluster has global namespace disabled. The operation is not supported."));
                    }
                    let input = request.into_inner();
                    if uuid::Uuid::parse_str(&input.namespace_id).is_err() {
                        return Err(Status::invalid_argument("Namespace not set on request."));
                    }
                    if input.workflow_id.is_empty() {
                        return Err(Status::invalid_argument("WorkflowId is not set on request."));
                    }
                    if uuid::Uuid::parse_str(&input.run_id).is_err() {
                        return Err(Status::invalid_argument("RunId is not valid UUID."));
                    }
                    let engine = self.engine(&input.namespace_id, &input.workflow_id).await.map_err(|e| self.status(e))?;
                    engine.workflows().ok_or_else(|| Status::unimplemented("workflow engine not configured"))?.sync_activity(input).await.map_err(|e| self.status(e))?;
                    Ok(Response::new(SyncActivityResponse {}))
                }).await
            }

            async fn get_replication_status(&self, request: Request<GetReplicationStatusRequest>) -> std::result::Result<Response<GetReplicationStatusResponse>, Status> {
                self.deep.observe("GetReplicationStatusRequest", false, async {
                    if !self.controller.services().clusters.is_global_namespace_enabled() {
                        return Err(Status::unavailable("The cluster has global namespace disabled. The operation is not supported."));
                    }
                    self.replication_status(request.into_inner()).await.map(Response::new).map_err(|e| self.status(e))
                }).await
            }

            async fn describe_history_host(&self, request: Request<DescribeHistoryHostRequest>) -> std::result::Result<Response<DescribeHistoryHostResponse>, Status> {
                self.deep.observe("DescribeHistoryHostRequest", false, async {
                    self.describe_host(request.into_inner()).map(Response::new).map_err(|e| self.status(e))
                }).await
            }

            async fn get_shard(&self, request: Request<GetShardRequest>) -> std::result::Result<Response<GetShardResponse>, Status> {
                self.deep.observe("GetShardRequest", false, async {
                    let id = request.into_inner().shard_id;
                    let shard = self.controller.services().shard_manager.get_or_create_shard(id, None)
                        .await.map_err(|e| self.status(e.into()))?;
                    Ok(Response::new(GetShardResponse { shard_info: Some(shard.into_message()) }))
                }).await
            }

            async fn close_shard(&self, request: Request<CloseShardRequest>) -> std::result::Result<Response<CloseShardResponse>, Status> {
                self.deep.observe("CloseShardRequest", false, async {
                    self.controller.close_shard(request.into_inner().shard_id).await;
                    Ok(Response::new(CloseShardResponse {}))
                }).await
            }

            async fn get_dlq_messages(&self, request: Request<GetDlqMessagesRequest>) -> std::result::Result<Response<GetDlqMessagesResponse>, Status> {
                self.legacy_read(request.into_inner()).await.map(Response::new)
            }

            async fn purge_dlq_messages(&self, request: Request<PurgeDlqMessagesRequest>) -> std::result::Result<Response<PurgeDlqMessagesResponse>, Status> {
                self.legacy_purge(request.into_inner()).await.map(Response::new)
            }

            async fn merge_dlq_messages(&self, request: Request<MergeDlqMessagesRequest>) -> std::result::Result<Response<MergeDlqMessagesResponse>, Status> {
                self.legacy_merge(request.into_inner()).await.map(Response::new)
            }

            async fn get_replication_messages(&self, request: Request<GetReplicationMessagesRequest>) -> std::result::Result<Response<GetReplicationMessagesResponse>, Status> {
                self.deep.observe("GetReplicationMessagesRequest", false, async {
                    self.replication_poll(request.into_inner()).await.map(Response::new)
                }).await
            }

            async fn get_dlq_replication_messages(&self, request: Request<GetDlqReplicationMessagesRequest>) -> std::result::Result<Response<GetDlqReplicationMessagesResponse>, Status> {
                self.deep.observe("GetDLQReplicationMessagesRequest", false, async {
                    self.legacy_replication(request.into_inner()).await.map(Response::new)
                }).await
            }

            async fn get_dlq_tasks(&self, request: Request<GetDlqTasksRequest>) -> std::result::Result<Response<GetDlqTasksResponse>, Status> {
                self.dlq_tasks(request.into_inner()).await.map(Response::new).map_err(|e| self.status(e))
            }

            async fn delete_dlq_tasks(&self, request: Request<DeleteDlqTasksRequest>) -> std::result::Result<Response<DeleteDlqTasksResponse>, Status> {
                self.delete_from_dlq(request.into_inner()).await.map(Response::new).map_err(|e| self.status(e))
            }

            async fn list_queues(&self, request: Request<ListQueuesRequest>) -> std::result::Result<Response<ListQueuesResponse>, Status> {
                self.deep.observe("ListQueuesRequest", false, async {
                    self.queues(request.into_inner()).await.map(Response::new).map_err(|e| self.status(e))
                }).await
            }

            async fn list_tasks(&self, request: Request<ListTasksRequest>) -> std::result::Result<Response<ListTasksResponse>, Status> {
                self.deep.observe("ListTasksRequest", false, async {
                    self.list_persisted_tasks(request.into_inner()).await.map(Response::new).map_err(|e| self.status(e))
                }).await
            }

            async fn remove_task(&self, request: Request<RemoveTaskRequest>) -> std::result::Result<Response<RemoveTaskResponse>, Status> {
                self.deep.observe("RemoveTaskRequest", false, async {
                    self.remove_persisted_task(request.into_inner()).await.map(Response::new).map_err(|e| self.status(e))
                }).await
            }

            async fn add_tasks(&self, request: Request<AddTasksRequest>) -> std::result::Result<Response<AddTasksResponse>, Status> {
                self.deep.observe("AddTasksRequest", false, async {
                    let (headers, _, input) = request.into_parts();
                    temporal_common::headers::scope::scope(headers, self.add_to_shard(input)).await.map(Response::new).map_err(|e| self.status(e))
                }).await
            }

            async fn get_mutable_state(&self, request: Request<GetMutableStateRequest>) -> std::result::Result<Response<GetMutableStateResponse>, Status> {
                self.deep.observe("GetMutableStateRequest", false, async {
                    let deadline = crate::engine::query_deadline::deadline(request.metadata(), chrono::Utc::now());
                    self.mutable_state(request.into_inner(), deadline).await.map(Response::new)
                }).await
            }

            async fn poll_workflow_execution_time_skipping(&self, request: Request<PollWorkflowExecutionTimeSkippingRequest>) -> std::result::Result<Response<PollWorkflowExecutionTimeSkippingResponse>, Status> {
                let input = request.into_inner();
                let id = input.request.as_ref().and_then(|r| r.workflow_execution.as_ref()).map_or("", |e| e.workflow_id.as_str());
                let engine = self.engine(&input.namespace_id, id).await.map_err(|e| self.status(e))?;
                let api = engine.workflows().ok_or_else(|| Status::unimplemented("workflow engine not configured"))?;
                api.poll_workflow_execution_time_skipping(input).await.map(Response::new).map_err(|e| self.status(e))
            }

            async fn poll_mutable_state(&self, request: Request<PollMutableStateRequest>) -> std::result::Result<Response<PollMutableStateResponse>, Status> {
                let deadline = crate::engine::query_deadline::deadline(request.metadata(), chrono::Utc::now());
                let input = request.into_inner();
                let response = self.mutable_state(GetMutableStateRequest {
                    namespace_id: input.namespace_id,
                    execution: input.execution,
                    expected_next_event_id: input.expected_next_event_id,
                    current_branch_token: input.current_branch_token,
                    version_history_item: input.version_history_item,
                    versioned_transition: None,
                }, deadline).await?;
                Ok(Response::new(PollMutableStateResponse {
                    execution: response.execution,
                    workflow_type: response.workflow_type,
                    next_event_id: response.next_event_id,
                    previous_started_event_id: response.previous_started_event_id,
                    last_first_event_id: response.last_first_event_id,
                    last_first_event_txn_id: response.last_first_event_txn_id,
                    task_queue: response.task_queue,
                    sticky_task_queue: response.sticky_task_queue,
                    sticky_task_queue_schedule_to_start_timeout: response.sticky_task_queue_schedule_to_start_timeout,
                    current_branch_token: response.current_branch_token,
                    version_histories: response.version_histories,
                    workflow_state: response.workflow_state,
                    workflow_status: response.workflow_status,
                    first_execution_run_id: response.first_execution_run_id,
                }))
            }

            async fn invoke_state_machine_method(&self, request: Request<InvokeStateMachineMethodRequest>) -> std::result::Result<Response<InvokeStateMachineMethodResponse>, Status> {
                self.deep.observe("InvokeStateMachineMethodRequest", false, async {
                    let input = request.into_inner();
                    let engine = self.engine(&input.namespace_id, &input.workflow_id).await.map_err(|error| self.status(error))?;
                    self.remote_methods.execute(engine.as_ref(), input).await.map(Response::new)
                }).await
            }

            async fn start_nexus_operation(&self, request: Request<StartNexusOperationRequest>) -> std::result::Result<Response<StartNexusOperationResponse>, Status> {
                self.deep.observe("StartNexusOperationRequest", false, async {
                    let (headers, _, input) = request.into_parts();
                    temporal_common::headers::scope::scope(headers, self.start_system_operation(input)).await.map(Response::new)
                }).await
            }

            async fn cancel_nexus_operation(&self, request: Request<CancelNexusOperationRequest>) -> std::result::Result<Response<CancelNexusOperationResponse>, Status> {
                self.deep.observe("CancelNexusOperationRequest", false, async {
                    let cancel = request.into_inner().request.unwrap_or_default();
                    system_nexus::validate_operation(&cancel.service, &cancel.operation)?;
                    Err(Status::unknown("handler error (NOT_IMPLEMENTED): not implemented"))
                }).await
            }

            async fn complete_nexus_operation_chasm(&self, request: Request<CompleteNexusOperationChasmRequest>) -> std::result::Result<Response<CompleteNexusOperationChasmResponse>, Status> {
                self.deep.observe("CompleteNexusOperationChasmRequest", false, async {
                    let (headers, _, input) = request.into_parts();
                    temporal_common::headers::scope::scope(headers, self.complete_chasm_operation(input)).await
                }).await
            }

            async fn complete_nexus_operation(&self, request: Request<CompleteNexusOperationRequest>) -> std::result::Result<Response<CompleteNexusOperationResponse>, Status> {
                self.deep.observe("CompleteNexusOperationRequest", false, async {
                    let (headers, _, input) = request.into_parts();
                    temporal_common::headers::scope::scope(headers, self.complete_operation(input)).await
                }).await
            }

            async fn query_workflow(&self, request: Request<QueryWorkflowRequest>) -> std::result::Result<Response<QueryWorkflowResponse>, Status> {
                let (headers, _, input) = request.into_parts();
                let deadline = crate::engine::query_deadline::deadline(&headers, chrono::Utc::now());
                temporal_common::headers::scope::scope(headers,async {
                    let execution=input.request.as_ref().and_then(|r|r.execution.as_ref()).ok_or_else(||Status::invalid_argument("WorkflowExecution not set on request."))?;
                    let engine=self.engine(&input.namespace_id,&execution.workflow_id).await.map_err(|e|self.status(e))?;
                    let api=engine.workflows().ok_or_else(||Status::unimplemented("workflow engine not configured"))?;
                    api.query_workflow(input, &self.raw_matching, &self.matching, &self.dynamic_config, deadline).await.map(Response::new).map_err(|e|self.status(e))
                }).await
            }

            async fn execute_multi_operation(&self, request: Request<ExecuteMultiOperationRequest>) -> std::result::Result<Response<ExecuteMultiOperationResponse>, Status> {
                let (headers, _, input) = request.into_parts();
                let deadline = crate::engine::query_deadline::deadline(&headers, chrono::Utc::now());
                temporal_common::headers::scope::scope(headers, async {
                    if input.namespace_id.is_empty() {
                        return Err(Status::invalid_argument("Namespace not set on request."));
                    }
                    let engine = self.engine(&input.namespace_id, &input.workflow_id).await.map_err(|e| self.status(e))?;
                    let api = engine.workflows().ok_or_else(|| Status::unimplemented("workflow engine not configured"))?;
                    Box::pin(api.execute_multi_operation(input, Matching { client: self.matching.as_ref(), deadline })).await.map(Response::new).map_err(|e| self.status(e))
                }).await
            }

            async fn update_workflow_execution(&self, request: Request<UpdateWorkflowExecutionRequest>) -> std::result::Result<Response<UpdateWorkflowExecutionResponse>, Status> {
                let (headers, _, input) = request.into_parts();
                let deadline = crate::engine::query_deadline::deadline(&headers, chrono::Utc::now());
                temporal_common::headers::scope::scope(headers, async {
                    if input.namespace_id.is_empty() {
                        return Err(Status::invalid_argument("Namespace not set on request."));
                    }
                    let execution = input.request.as_ref().and_then(|r| r.workflow_execution.as_ref()).ok_or_else(|| Status::invalid_argument("WorkflowExecution not set on request."))?;
                    let engine = self.engine(&input.namespace_id, &execution.workflow_id).await.map_err(|e| self.status(e))?;
                    let api = engine.workflows().ok_or_else(|| Status::unimplemented("workflow engine not configured"))?;
                    api.update_workflow_execution(input, Matching { client: self.matching.as_ref(), deadline }).await.map(Response::new).map_err(|e| self.status(e))
                }).await
            }

            async fn get_workflow_execution_history(&self, request: Request<GetWorkflowExecutionHistoryRequest>) -> std::result::Result<Response<GetWorkflowExecutionHistoryResponse>, Status> {
                self.deep.observe("GetWorkflowExecutionHistoryRequest", request.get_ref().request.as_ref().is_some_and(|r| r.wait_new_event), async {
                    let headers = request.metadata().clone();
                    let deadline = crate::engine::query_deadline::deadline(&headers, chrono::Utc::now());
                    let input = request.into_inner();
                    let execution = input.request.as_ref().and_then(|r| r.execution.as_ref()).ok_or_else(|| Status::invalid_argument("WorkflowExecution not set on request."))?;
                    let engine = self.engine(&input.namespace_id, &execution.workflow_id).await.map_err(|e| self.status(e))?;
                    let api = engine.workflows().ok_or_else(|| Status::unimplemented("workflow engine not configured"))?;
                    temporal_common::headers::scope::scope(headers, api.get_workflow_execution_history_with_deadline(input, deadline)).await.map(Response::new).map_err(|e| self.status(e))
                }).await
            }

            async fn record_activity_task_heartbeat(&self, request: Request<RecordActivityTaskHeartbeatRequest>) -> std::result::Result<Response<RecordActivityTaskHeartbeatResponse>, Status> {
                self.deep.observe("RecordActivityTaskHeartbeatRequest", false, async {
                    use prost::Message;
                    use temporal_proto::temporal::server::api::token::v1::Task;
                    let input = request.into_inner();
                    let heartbeat = input.heartbeat_request.as_ref().ok_or_else(|| Status::invalid_argument("Missing heartbeat request."))?;
                    let token = Task::decode(&heartbeat.task_token[..]).map_err(|_| Status::invalid_argument("invalid task token"))?;
                    if !token.component_ref.is_empty() {
                        return self.standalone_heartbeat(token, input).await;
                    }
                    if token.namespace_id != input.namespace_id || token.workflow_id.is_empty() {
                        return Err(Status::invalid_argument("invalid task token"));
                    }
                    let engine = self.engine(&input.namespace_id, &token.workflow_id).await.map_err(|e| self.status(e))?;
                    let api = engine.workflows().ok_or_else(|| Status::unimplemented("workflow engine not configured"))?;
                    api.record_activity_task_heartbeat(token, input).await.map(Response::new).map_err(|e| self.status(e))
                }).await
            }

            async fn respond_activity_task_completed(&self, request: Request<RespondActivityTaskCompletedRequest>) -> std::result::Result<Response<RespondActivityTaskCompletedResponse>, Status> {
                self.deep.observe("RespondActivityTaskCompletedRequest", false, async {
                    use prost::Message;
                    use temporal_proto::temporal::server::api::token::v1::Task;
                    let input = request.into_inner();
                    let complete = input.complete_request.as_ref().ok_or_else(|| Status::invalid_argument("Missing completion request."))?;
                    let token = Task::decode(&complete.task_token[..]).map_err(|_| Status::invalid_argument("invalid task token"))?;
                    if !token.component_ref.is_empty() {
                        return self.standalone_write(token, &input.namespace_id, standalone::Update::Complete(complete.result.clone(), complete.identity.clone())).await;
                    }
                    if token.namespace_id != input.namespace_id || token.workflow_id.is_empty() {
                        return Err(Status::invalid_argument("invalid task token"));
                    }
                    let engine = self.engine(&input.namespace_id, &token.workflow_id).await.map_err(|e| self.status(e))?;
                    let api = engine.workflows().ok_or_else(|| Status::unimplemented("workflow engine not configured"))?;
                    api.respond_activity_task_completed(token, input).await.map(Response::new).map_err(|e| self.status(e))
                }).await
            }

            async fn respond_workflow_task_completed(&self, request: Request<RespondWorkflowTaskCompletedRequest>) -> std::result::Result<Response<RespondWorkflowTaskCompletedResponse>, Status> {
                self.deep.observe("RespondWorkflowTaskCompletedRequest", false, async {
                    use prost::Message;
                    use temporal_proto::temporal::server::api::token::v1::Task;
                    let input = request.into_inner();
                    let complete = input.complete_request.as_ref().ok_or_else(|| Status::invalid_argument("Missing completion request."))?;
                    let token = Task::decode(&complete.task_token[..]).map_err(|_| Status::invalid_argument("invalid task token"))?;
                    if token.namespace_id != input.namespace_id || token.workflow_id.is_empty() {
                        return Err(Status::invalid_argument("invalid task token"));
                    }
                    let engine = self.engine(&input.namespace_id, &token.workflow_id).await.map_err(|e| self.status(e))?;
                    let api = engine.workflows().ok_or_else(|| Status::unimplemented("workflow engine not configured"))?;
                    api.complete_with_matching(token, input, Some(self.matching.as_ref()), Some(&self.nexus_endpoints)).await.map(Response::new).map_err(|e| self.status(e))
                }).await
            }

            async fn respond_activity_task_failed(&self, request: Request<RespondActivityTaskFailedRequest>) -> std::result::Result<Response<RespondActivityTaskFailedResponse>, Status> {
                self.deep.observe("RespondActivityTaskFailedRequest", false, async {
                    use prost::Message;
                    use temporal_proto::temporal::server::api::token::v1::Task;
                    let input = request.into_inner();
                    let inner = input.failed_request.as_ref().ok_or_else(|| Status::invalid_argument("Missing failure request."))?;
                    let token = Task::decode(&inner.task_token[..]).map_err(|_| Status::invalid_argument("invalid task token"))?;
                    if !token.component_ref.is_empty() {
                        return self.standalone_write(token, &input.namespace_id, standalone::Update::Fail(inner.failure.clone().map(Box::new), inner.identity.clone())).await;
                    }
                    if token.namespace_id != input.namespace_id || token.workflow_id.is_empty() {
                        return Err(Status::invalid_argument("invalid task token"));
                    }
                    let engine = self.engine(&input.namespace_id, &token.workflow_id).await.map_err(|e| self.status(e))?;
                    let api = engine.workflows().ok_or_else(|| Status::unimplemented("workflow engine not configured"))?;
                    api.respond_activity_task_failed(token, input).await.map(Response::new).map_err(|e| self.status(e))
                }).await
            }

            async fn respond_activity_task_canceled(&self, request: Request<RespondActivityTaskCanceledRequest>) -> std::result::Result<Response<RespondActivityTaskCanceledResponse>, Status> {
                self.deep.observe("RespondActivityTaskCanceledRequest", false, async {
                    use prost::Message;
                    use temporal_proto::temporal::server::api::token::v1::Task;
                    let input = request.into_inner();
                    let inner = input.cancel_request.as_ref().ok_or_else(|| Status::invalid_argument("Missing cancel request."))?;
                    let token = Task::decode(&inner.task_token[..]).map_err(|_| Status::invalid_argument("invalid task token"))?;
                    if !token.component_ref.is_empty() {
                        return self.standalone_write(token, &input.namespace_id, standalone::Update::Cancel(inner.details.clone(), inner.identity.clone())).await;
                    }
                    if token.namespace_id != input.namespace_id || token.workflow_id.is_empty() {
                        return Err(Status::invalid_argument("invalid task token"));
                    }
                    let engine = self.engine(&input.namespace_id, &token.workflow_id).await.map_err(|e| self.status(e))?;
                    let api = engine.workflows().ok_or_else(|| Status::unimplemented("workflow engine not configured"))?;
                    api.respond_activity_task_canceled(token, input).await.map(Response::new).map_err(|e| self.status(e))
                }).await
            }

            async fn respond_workflow_task_failed(&self, request: Request<RespondWorkflowTaskFailedRequest>) -> std::result::Result<Response<RespondWorkflowTaskFailedResponse>, Status> {
                self.deep.observe("RespondWorkflowTaskFailedRequest", false, async {
                    use prost::Message;
                    use temporal_proto::temporal::server::api::token::v1::Task;
                    let input = request.into_inner();
                    let inner = input.failed_request.as_ref().ok_or_else(|| Status::invalid_argument("Missing failure request."))?;
                    let token = Task::decode(&inner.task_token[..]).map_err(|_| Status::invalid_argument("error deserializing task token"))?;
                    if token.namespace_id != input.namespace_id || token.workflow_id.is_empty() {
                        return Err(Status::invalid_argument("invalid task token"));
                    }
                    let engine = self.engine(&input.namespace_id, &token.workflow_id).await.map_err(|e| self.status(e))?;
                    let api = engine.workflows().ok_or_else(|| Status::unimplemented("workflow engine not configured"))?;
                    api.respond_workflow_task_failed(token, input).await.map(Response::new).map_err(|e| self.status(e))
                }).await
            }

            $(async fn $method(&self, request: Request<$request>) -> std::result::Result<Response<$response>, Status> {
                self.deep.observe(stringify!($request), false, async {
                    let input = request.into_inner();
                    if input.namespace_id.is_empty() && !matches!(stringify!($request), "GenerateLastHistoryReplicationTasksRequest" | "RefreshWorkflowTasksRequest") {
                        return Err(Status::invalid_argument("Namespace not set on request."));
                    }
                    $(if !input.$component.is_empty() {
                        let reference = temporal_chasm::component_ref::ComponentRef::deserialize(&input.$component).map_err(Status::from)?;
                        if reference.archetype_id != crate::workflow::mutable_state::standalone::archetype()
                            || reference.key.namespace_id != input.namespace_id || reference.key.business_id.is_empty() || reference.key.run_id.is_empty() {
                            return Err(Status::invalid_argument("invalid standalone activity component"));
                        }
                        if !reference.path.is_empty() && stringify!($request) != "IsActivityTaskValidRequest" {
                            return Err(Status::invalid_argument("invalid standalone activity component"));
                        }
                        let engine = self.engine(&input.namespace_id, &reference.key.business_id).await.map_err(|e| self.status(e))?;
                        let api = engine.workflows().ok_or_else(|| Status::unavailable("History engine unavailable"))?;
                        return api.$method(input).await.map(Response::new).map_err(|e| self.status(e));
                    })?
                    let execution = input.$execution.as_ref()$(.and_then(|req| req.$nested.as_ref()))*.ok_or_else(|| Status::invalid_argument("WorkflowExecution not set on request."))?;
                    let engine = self.engine(&input.namespace_id, &execution.workflow_id).await.map_err(|e| self.status(e))?;
                    let api = engine.workflows().ok_or_else(|| Status::unimplemented("workflow engine not configured"))?;
                    api.$method(input).await.map(Response::new).map_err(|e| self.status(e))
                }).await
            })+
        }
    };
}

workflow_methods! {
    sync_workflow_state SyncWorkflowStateRequest SyncWorkflowStateResponse execution,
    rebuild_mutable_state RebuildMutableStateRequest RebuildMutableStateResponse execution,
    generate_last_history_replication_tasks GenerateLastHistoryReplicationTasksRequest GenerateLastHistoryReplicationTasksResponse execution,
    reapply_events ReapplyEventsRequest ReapplyEventsResponse request.workflow_execution,
    replicate_events_v2 ReplicateEventsV2Request ReplicateEventsV2Response workflow_execution,
    import_workflow_execution ImportWorkflowExecutionRequest ImportWorkflowExecutionResponse execution,
    get_workflow_execution_raw_history GetWorkflowExecutionRawHistoryRequest GetWorkflowExecutionRawHistoryResponse request.execution,
    get_workflow_execution_raw_history_v2 GetWorkflowExecutionRawHistoryV2Request GetWorkflowExecutionRawHistoryV2Response request.execution,
    delete_workflow_execution DeleteWorkflowExecutionRequest DeleteWorkflowExecutionResponse workflow_execution,
    terminate_workflow_execution TerminateWorkflowExecutionRequest TerminateWorkflowExecutionResponse terminate_request.workflow_execution,
    poll_workflow_execution_update PollWorkflowExecutionUpdateRequest PollWorkflowExecutionUpdateResponse request.update_ref.workflow_execution,
    describe_mutable_state DescribeMutableStateRequest DescribeMutableStateResponse execution,
    describe_workflow_execution DescribeWorkflowExecutionRequest DescribeWorkflowExecutionResponse request.execution,
    schedule_workflow_task ScheduleWorkflowTaskRequest ScheduleWorkflowTaskResponse workflow_execution,
    record_child_execution_completed RecordChildExecutionCompletedRequest RecordChildExecutionCompletedResponse parent_execution,
    signal_workflow_execution SignalWorkflowExecutionRequest SignalWorkflowExecutionResponse signal_request.workflow_execution,
    request_cancel_workflow_execution RequestCancelWorkflowExecutionRequest RequestCancelWorkflowExecutionResponse cancel_request.workflow_execution,
    get_workflow_execution_history_reverse GetWorkflowExecutionHistoryReverseRequest GetWorkflowExecutionHistoryReverseResponse request.execution,
    refresh_workflow_tasks RefreshWorkflowTasksRequest RefreshWorkflowTasksResponse request.execution,
    update_workflow_execution_options UpdateWorkflowExecutionOptionsRequest UpdateWorkflowExecutionOptionsResponse update_request.workflow_execution,
    verify_first_workflow_task_scheduled VerifyFirstWorkflowTaskScheduledRequest VerifyFirstWorkflowTaskScheduledResponse workflow_execution,
    verify_child_execution_completion_recorded VerifyChildExecutionCompletionRecordedRequest VerifyChildExecutionCompletionRecordedResponse parent_execution,
    record_activity_task_started RecordActivityTaskStartedRequest RecordActivityTaskStartedResponse workflow_execution[component_ref],
    start_workflow_execution StartWorkflowExecutionRequest StartWorkflowExecutionResponse start_request,
    signal_with_start_workflow_execution SignalWithStartWorkflowExecutionRequest SignalWithStartWorkflowExecutionResponse signal_with_start_request,
    record_workflow_task_started RecordWorkflowTaskStartedRequest RecordWorkflowTaskStartedResponse workflow_execution,
    is_workflow_task_valid IsWorkflowTaskValidRequest IsWorkflowTaskValidResponse execution,
    is_activity_task_valid IsActivityTaskValidRequest IsActivityTaskValidResponse execution[component_ref],
    pause_activity PauseActivityRequest PauseActivityResponse frontend_request.execution,
    unpause_activity UnpauseActivityRequest UnpauseActivityResponse frontend_request.execution,
    reset_activity ResetActivityRequest ResetActivityResponse frontend_request.execution,
    update_activity_options UpdateActivityOptionsRequest UpdateActivityOptionsResponse update_request.execution,
    pause_workflow_execution PauseWorkflowExecutionRequest PauseWorkflowExecutionResponse pause_request,
    unpause_workflow_execution UnpauseWorkflowExecutionRequest UnpauseWorkflowExecutionResponse unpause_request,
    reset_workflow_execution ResetWorkflowExecutionRequest ResetWorkflowExecutionResponse reset_request.workflow_execution,
    reset_sticky_task_queue ResetStickyTaskQueueRequest ResetStickyTaskQueueResponse execution,
    unbind_session UnbindSessionRequest UnbindSessionResponse execution,
    remove_signal_mutable_state RemoveSignalMutableStateRequest RemoveSignalMutableStateResponse workflow_execution,
}
