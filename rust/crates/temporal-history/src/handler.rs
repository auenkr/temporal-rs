//! History RPC dispatch. The shard owns one workflow cache and one queue
//! engine. Dropping the engine on shard shutdown also drops its cached runs.
pub mod concurrency;
use std::sync::Arc;

use async_trait::async_trait;
use temporal_common::error::ServiceError;
use temporal_persistence::PersistenceError;
use temporal_proto::temporal::server::api::historyservice::v1::*;
use tonic::{Request, Response, Status};

use crate::engine::WorkflowApi;
use crate::error::{Error, Result};
use crate::shard::{Controller, Engine, EngineFactory, ShardContext, ShardImplFactory, TaskMap};

/// Wrap the configured queue factory at service startup. Its notifications
/// and shutdown semantics remain unchanged.
pub struct WorkflowEngineFactory<F> {
    pub queues: Arc<dyn EngineFactory>,
    pub workflows: F,
}

struct WorkflowEngine {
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
        Arc::new(WorkflowEngine { queues, api })
    }
}

#[async_trait]
impl Engine for WorkflowEngine {
    fn workflows(&self) -> Option<&WorkflowApi> {
        Some(&self.api)
    }

    fn notify_new_tasks(&self, tasks: &TaskMap) {
        self.queues.notify_new_tasks(tasks);
    }

    async fn stop(&self) {
        self.queues.stop().await;
    }
}

pub struct HistoryHandler {
    pub matching: Arc<dyn temporal_proto::temporal::server::api::matchingservice::v1::matching_service_server::MatchingService>,
    pub dynamic_config: Arc<temporal_dynamicconfig::Collection>,
    pub controller: Arc<Controller<ShardImplFactory>>,
    pub current_host: String,
    pub owner: Box<dyn Fn(i32) -> Option<String> + Send + Sync>,
}

impl HistoryHandler {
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
            async fn query_workflow(&self, request: Request<QueryWorkflowRequest>) -> std::result::Result<Response<QueryWorkflowResponse>, Status> {
                let (headers, _, input) = request.into_parts();
                let deadline = crate::engine::query_deadline::deadline(&headers, chrono::Utc::now());
                temporal_common::headers::scope::scope(headers,async {
                    let execution=input.request.as_ref().and_then(|r|r.execution.as_ref()).ok_or_else(||Status::invalid_argument("WorkflowExecution not set on request."))?;
                    let engine=self.engine(&input.namespace_id,&execution.workflow_id).await.map_err(|e|self.status(e))?;
                    let api=engine.workflows().ok_or_else(||Status::unimplemented("workflow engine not configured"))?;
                    api.query_workflow(input, self.matching.as_ref(), &self.dynamic_config, deadline).await.map(Response::new).map_err(|e|self.status(e))
                }).await
            }

            async fn update_workflow_execution(&self, request: Request<UpdateWorkflowExecutionRequest>) -> std::result::Result<Response<UpdateWorkflowExecutionResponse>, Status> {
                let (headers, _, input) = request.into_parts();
                temporal_common::headers::scope::scope(headers, async {
                    if input.namespace_id.is_empty() {
                        return Err(Status::invalid_argument("Namespace not set on request."));
                    }
                    let execution = input.request.as_ref().and_then(|r| r.workflow_execution.as_ref()).ok_or_else(|| Status::invalid_argument("WorkflowExecution not set on request."))?;
                    let engine = self.engine(&input.namespace_id, &execution.workflow_id).await.map_err(|e| self.status(e))?;
                    let api = engine.workflows().ok_or_else(|| Status::unimplemented("workflow engine not configured"))?;
                    api.update_workflow_execution(input, self.matching.as_ref()).await.map(Response::new).map_err(|e| self.status(e))
                }).await
            }

            async fn get_workflow_execution_history(&self, request: Request<GetWorkflowExecutionHistoryRequest>) -> std::result::Result<Response<GetWorkflowExecutionHistoryResponse>, Status> {
                let input = request.into_inner();
                let execution = input.request.as_ref().and_then(|r| r.execution.as_ref()).ok_or_else(|| Status::invalid_argument("WorkflowExecution not set on request."))?;
                let engine = self.engine(&input.namespace_id, &execution.workflow_id).await.map_err(|e| self.status(e))?;
                let api = engine.workflows().ok_or_else(|| Status::unimplemented("workflow engine not configured"))?;
                api.get_workflow_execution_history(input).await.map(Response::new).map_err(|e| self.status(e))
            }

            async fn record_activity_task_heartbeat(&self, request: Request<RecordActivityTaskHeartbeatRequest>) -> std::result::Result<Response<RecordActivityTaskHeartbeatResponse>, Status> {
                use prost::Message;
                use temporal_proto::temporal::server::api::token::v1::Task;
                let input = request.into_inner();
                let heartbeat = input.heartbeat_request.as_ref().ok_or_else(|| Status::invalid_argument("Missing heartbeat request."))?;
                let token = Task::decode(&heartbeat.task_token[..]).map_err(|_| Status::invalid_argument("invalid task token"))?;
                if token.namespace_id != input.namespace_id || token.workflow_id.is_empty() {
                    return Err(Status::invalid_argument("invalid task token"));
                }
                let engine = self.engine(&input.namespace_id, &token.workflow_id).await.map_err(|e| self.status(e))?;
                let api = engine.workflows().ok_or_else(|| Status::unimplemented("workflow engine not configured"))?;
                api.record_activity_task_heartbeat(token, input).await.map(Response::new).map_err(|e| self.status(e))
            }

            async fn respond_activity_task_completed(&self, request: Request<RespondActivityTaskCompletedRequest>) -> std::result::Result<Response<RespondActivityTaskCompletedResponse>, Status> {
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
                api.respond_activity_task_completed(token, input).await.map(Response::new).map_err(|e| self.status(e))
            }

            async fn respond_workflow_task_completed(&self, request: Request<RespondWorkflowTaskCompletedRequest>) -> std::result::Result<Response<RespondWorkflowTaskCompletedResponse>, Status> {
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
                api.respond_workflow_task_completed(token, input).await.map(Response::new).map_err(|e| self.status(e))
            }

            async fn respond_activity_task_failed(&self, request: Request<RespondActivityTaskFailedRequest>) -> std::result::Result<Response<RespondActivityTaskFailedResponse>, Status> {
                use prost::Message;
                use temporal_proto::temporal::server::api::token::v1::Task;
                let input = request.into_inner();
                let inner = input.failed_request.as_ref().ok_or_else(|| Status::invalid_argument("Missing failure request."))?;
                let token = Task::decode(&inner.task_token[..]).map_err(|_| Status::invalid_argument("invalid task token"))?;
                if token.namespace_id != input.namespace_id || token.workflow_id.is_empty() {
                    return Err(Status::invalid_argument("invalid task token"));
                }
                let engine = self.engine(&input.namespace_id, &token.workflow_id).await.map_err(|e| self.status(e))?;
                let api = engine.workflows().ok_or_else(|| Status::unimplemented("workflow engine not configured"))?;
                api.respond_activity_task_failed(token, input).await.map(Response::new).map_err(|e| self.status(e))
            }

            async fn respond_activity_task_canceled(&self, request: Request<RespondActivityTaskCanceledRequest>) -> std::result::Result<Response<RespondActivityTaskCanceledResponse>, Status> {
                use prost::Message;
                use temporal_proto::temporal::server::api::token::v1::Task;
                let input = request.into_inner();
                let inner = input.cancel_request.as_ref().ok_or_else(|| Status::invalid_argument("Missing cancel request."))?;
                let token = Task::decode(&inner.task_token[..]).map_err(|_| Status::invalid_argument("invalid task token"))?;
                if token.namespace_id != input.namespace_id || token.workflow_id.is_empty() {
                    return Err(Status::invalid_argument("invalid task token"));
                }
                let engine = self.engine(&input.namespace_id, &token.workflow_id).await.map_err(|e| self.status(e))?;
                let api = engine.workflows().ok_or_else(|| Status::unimplemented("workflow engine not configured"))?;
                api.respond_activity_task_canceled(token, input).await.map(Response::new).map_err(|e| self.status(e))
            }

            async fn respond_workflow_task_failed(&self, request: Request<RespondWorkflowTaskFailedRequest>) -> std::result::Result<Response<RespondWorkflowTaskFailedResponse>, Status> {
                use prost::Message;
                use temporal_proto::temporal::server::api::token::v1::Task;
                let input = request.into_inner();
                let inner = input.failed_request.as_ref().ok_or_else(|| Status::invalid_argument("Missing failure request."))?;
                let token = Task::decode(&inner.task_token[..]).map_err(|_| Status::invalid_argument("invalid task token"))?;
                if token.namespace_id != input.namespace_id || token.workflow_id.is_empty() {
                    return Err(Status::invalid_argument("invalid task token"));
                }
                let engine = self.engine(&input.namespace_id, &token.workflow_id).await.map_err(|e| self.status(e))?;
                let api = engine.workflows().ok_or_else(|| Status::unimplemented("workflow engine not configured"))?;
                api.respond_workflow_task_failed(token, input).await.map(Response::new).map_err(|e| self.status(e))
            }

            $(async fn $method(&self, request: Request<$request>) -> std::result::Result<Response<$response>, Status> {
                let input = request.into_inner();
                if input.namespace_id.is_empty() {
                    return Err(Status::invalid_argument("Namespace not set on request."));
                }
                $(if !input.$component.is_empty() {
                    return Err(Status::unimplemented("standalone activity component validation"));
                })?
                let execution = input.$execution.as_ref()$(.and_then(|req| req.$nested.as_ref()))*.ok_or_else(|| Status::invalid_argument("WorkflowExecution not set on request."))?;
                let engine = self.engine(&input.namespace_id, &execution.workflow_id).await.map_err(|e| self.status(e))?;
                let api = engine.workflows().ok_or_else(|| Status::unimplemented("workflow engine not configured"))?;
                api.$method(input).await.map(Response::new).map_err(|e| self.status(e))
            })+
        }
    };
}

workflow_methods! {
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
    get_mutable_state GetMutableStateRequest GetMutableStateResponse execution,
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
