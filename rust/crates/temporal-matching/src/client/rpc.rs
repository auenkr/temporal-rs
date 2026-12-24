//! Adapters for the generated service traits implemented by temporal-client.

use std::sync::Arc;

use temporal_common::headers::scope;
use temporal_proto::temporal::server::api::historyservice::v1::history_service_server::HistoryService;
use temporal_proto::temporal::server::api::matchingservice::v1::matching_service_server::MatchingService;
use temporal_proto::temporal::server::chasm::lib::flowcontrol::proto::v1::concurrency_service_server::ConcurrencyService;
use tonic::{Request, Response, Status};

use super::*;
use crate::fc::client::{
    BatchRequest, BatchResponse, ConcurrencyClient, WaitRequest, WaitResponse,
};
use crate::fc_manager::hints_from_trailer;

/// Shared by forwarding, partition scaling and user data propagation.
pub struct MatchingRpc(pub Arc<dyn MatchingService>);

/// Used by backlog validation and session unbinding.
pub struct HistoryRpc(pub Arc<dyn HistoryService>);

/// The concurrency service of the history hosts.
pub struct ConcurrencyRpc(pub Arc<dyn ConcurrencyService>);

#[async_trait]
impl ConcurrencyClient for ConcurrencyRpc {
    async fn batch(&self, request: BatchRequest, deadline: Deadline) -> Result<BatchResponse> {
        Ok(call(request, deadline, |r| self.0.batch(r))
            .await?
            .into_inner())
    }

    async fn wait(&self, request: WaitRequest) -> Result<WaitResponse> {
        Ok(call(request, None, |r| self.0.wait(r)).await?.into_inner())
    }
}

pub(crate) async fn call<I, O, F>(
    input: I,
    deadline: Deadline,
    send: impl FnOnce(Request<I>) -> F,
) -> Result<Response<O>, Status>
where
    F: Future<Output = Result<Response<O>, Status>>,
{
    let mut request = Request::new(input);
    scope::propagate_current(request.metadata_mut());
    let Some(deadline) = deadline else {
        return send(request).await;
    };
    let remaining = deadline.saturating_duration_since(Instant::now());
    let expired = || Status::deadline_exceeded("matching RPC deadline exceeded");
    if remaining.is_zero() {
        return Err(expired());
    }
    request.set_timeout(remaining);
    tokio::time::timeout_at(deadline, send(request))
        .await
        .map_err(|_| expired())?
}

fn added<T>(response: Result<Response<T>, Status>) -> Added {
    match response {
        Ok(response) => Added {
            hints: hints_from_trailer(response.metadata()),
            result: Ok(()),
        },
        Err(status) => Added {
            hints: hints_from_trailer(status.metadata()),
            result: Err(status.into()),
        },
    }
}

#[async_trait]
impl MatchingClient for MatchingRpc {
    async fn add_workflow_task(
        &self,
        request: AddWorkflowTaskRequest,
        deadline: Deadline,
    ) -> Added {
        added(call(request, deadline, |r| self.0.add_workflow_task(r)).await)
    }

    async fn add_activity_task(
        &self,
        request: AddActivityTaskRequest,
        deadline: Deadline,
    ) -> Added {
        added(call(request, deadline, |r| self.0.add_activity_task(r)).await)
    }

    async fn query_workflow(
        &self,
        request: QueryWorkflowRequest,
        deadline: Deadline,
    ) -> Result<QueryWorkflowResponse> {
        Ok(call(request, deadline, |r| self.0.query_workflow(r))
            .await?
            .into_inner())
    }

    async fn dispatch_nexus_task(
        &self,
        request: DispatchNexusTaskRequest,
        deadline: Deadline,
    ) -> Result<DispatchNexusTaskResponse> {
        Ok(call(request, deadline, |r| self.0.dispatch_nexus_task(r))
            .await?
            .into_inner())
    }

    async fn poll_workflow_task_queue(
        &self,
        request: PollWorkflowTaskQueueRequest,
        deadline: Deadline,
    ) -> Result<PollWorkflowTaskQueueResponse> {
        Ok(
            call(request, deadline, |r| self.0.poll_workflow_task_queue(r))
                .await?
                .into_inner(),
        )
    }

    async fn poll_activity_task_queue(
        &self,
        request: PollActivityTaskQueueRequest,
        deadline: Deadline,
    ) -> Result<PollActivityTaskQueueResponse> {
        Ok(
            call(request, deadline, |r| self.0.poll_activity_task_queue(r))
                .await?
                .into_inner(),
        )
    }

    async fn poll_nexus_task_queue(
        &self,
        request: PollNexusTaskQueueRequest,
        deadline: Deadline,
    ) -> Result<PollNexusTaskQueueResponse> {
        Ok(call(request, deadline, |r| self.0.poll_nexus_task_queue(r))
            .await?
            .into_inner())
    }

    async fn describe_task_queue_partition(
        &self,
        request: DescribeTaskQueuePartitionRequest,
        deadline: Deadline,
    ) -> Result<DescribeTaskQueuePartitionResponse> {
        Ok(call(request, deadline, |r| {
            self.0.describe_task_queue_partition(r)
        })
        .await?
        .into_inner())
    }

    async fn force_load_task_queue_partition(
        &self,
        request: ForceLoadTaskQueuePartitionRequest,
        deadline: Deadline,
    ) -> Result<ForceLoadTaskQueuePartitionResponse> {
        Ok(call(request, deadline, |r| {
            self.0.force_load_task_queue_partition(r)
        })
        .await?
        .into_inner())
    }
}

#[async_trait]
impl UserDataClient for MatchingRpc {
    async fn get_task_queue_user_data(
        &self,
        request: GetTaskQueueUserDataRequest,
        deadline: Deadline,
    ) -> Result<GetTaskQueueUserDataResponse> {
        Ok(
            call(request, deadline, |r| self.0.get_task_queue_user_data(r))
                .await?
                .into_inner(),
        )
    }

    async fn update_task_queue_user_data(
        &self,
        request: UpdateTaskQueueUserDataRequest,
        deadline: Deadline,
    ) -> Result<()> {
        call(request, deadline, |r| self.0.update_task_queue_user_data(r)).await?;
        Ok(())
    }

    async fn replicate_task_queue_user_data(
        &self,
        request: ReplicateTaskQueueUserDataRequest,
        deadline: Deadline,
    ) -> Result<()> {
        call(request, deadline, |r| {
            self.0.replicate_task_queue_user_data(r)
        })
        .await?;
        Ok(())
    }
}

#[async_trait]
impl WorkerClient for MatchingRpc {
    async fn cancel_worker_polls(
        &self,
        request: CancelOutstandingWorkerPollsPartitionRequest,
        deadline: Deadline,
    ) -> Result<i32> {
        let response = call(request, deadline, |r| {
            self.0.cancel_outstanding_worker_polls_partition(r)
        })
        .await?;
        Ok(response.into_inner().cancelled_count)
    }

    async fn describe_task_queue(
        &self,
        request: DescribeTaskQueueRequest,
        deadline: Deadline,
    ) -> Result<DescribeTaskQueueResponse> {
        Ok(call(request, deadline, |r| self.0.describe_task_queue(r))
            .await?
            .into_inner())
    }

    async fn describe_worker(
        &self,
        request: DescribeWorkerRequest,
        deadline: Deadline,
    ) -> Result<DescribeWorkerResponse> {
        Ok(call(request, deadline, |r| self.0.describe_worker(r))
            .await?
            .into_inner())
    }

    async fn drain_worker_queue(
        &self,
        request: DrainSessionWorkerQueueRequest,
        deadline: Deadline,
    ) -> Result<()> {
        call(request, deadline, |r| self.0.drain_session_worker_queue(r)).await?;
        Ok(())
    }
}

#[async_trait]
impl HistoryClient for HistoryRpc {
    async fn is_workflow_task_valid(
        &self,
        request: IsWorkflowTaskValidRequest,
        deadline: Deadline,
    ) -> Result<bool> {
        Ok(
            call(request, deadline, |r| self.0.is_workflow_task_valid(r))
                .await?
                .into_inner()
                .is_valid,
        )
    }

    async fn is_activity_task_valid(
        &self,
        request: IsActivityTaskValidRequest,
        deadline: Deadline,
    ) -> Result<bool> {
        Ok(
            call(request, deadline, |r| self.0.is_activity_task_valid(r))
                .await?
                .into_inner()
                .is_valid,
        )
    }

    async fn unbind_session(
        &self,
        request: UnbindSessionRequest,
        deadline: Deadline,
    ) -> Result<()> {
        call(request, deadline, |r| self.0.unbind_session(r)).await?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fc_manager::set_hints_trailer;
    use std::time::Duration;
    use temporal_common::headers::{self, CALLER_NAME};
    use temporal_proto::temporal::server::api::historyservice::v1::IsWorkflowTaskValidResponse;
    use temporal_proto::temporal::server::api::matchingservice::v1::AddWorkflowTaskResponse;
    use tonic::metadata::MetadataMap;

    struct Peer;

    #[async_trait]
    impl MatchingService for Peer {
        async fn add_workflow_task(
            &self,
            request: Request<AddWorkflowTaskRequest>,
        ) -> Result<Response<AddWorkflowTaskResponse>, Status> {
            assert_eq!(headers::get(request.metadata(), CALLER_NAME), "payments");
            assert!(request.metadata().contains_key("grpc-timeout"));
            let hints = vec![LimiterHint {
                generation: 9,
                ..Default::default()
            }];
            if request.into_inner().namespace_id.is_empty() {
                let mut status = Status::unavailable("ownership changed");
                set_hints_trailer(status.metadata_mut(), hints);
                return Err(status);
            }
            let mut response = Response::new(AddWorkflowTaskResponse::default());
            set_hints_trailer(response.metadata_mut(), hints);
            Ok(response)
        }
    }

    #[async_trait]
    impl HistoryService for Peer {
        async fn is_workflow_task_valid(
            &self,
            request: Request<IsWorkflowTaskValidRequest>,
        ) -> Result<Response<IsWorkflowTaskValidResponse>, Status> {
            if request.into_inner().namespace_id.is_empty() {
                return std::future::pending().await;
            }
            Ok(Response::new(IsWorkflowTaskValidResponse {
                is_valid: true,
            }))
        }
    }

    #[tokio::test(start_paused = true)]
    async fn forwards_context_and_preserves_hints_even_on_error() {
        let client = MatchingRpc(Arc::new(Peer));
        let mut metadata = MetadataMap::new();
        headers::set(&mut metadata, CALLER_NAME, "payments");
        let deadline = Some(Instant::now() + Duration::from_secs(1));
        for namespace_id in ["id", ""] {
            let request = AddWorkflowTaskRequest {
                namespace_id: namespace_id.into(),
                ..Default::default()
            };
            let call = client.add_workflow_task(request, deadline);
            let added = scope::scope(metadata.clone(), call).await;
            assert_eq!(added.hints[0].generation, 9);
            if namespace_id.is_empty() {
                assert_eq!(added.result.unwrap_err().code(), tonic::Code::Unavailable);
            } else {
                added.result.unwrap();
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn history_validation_obeys_the_callers_deadline() {
        let client = HistoryRpc(Arc::new(Peer));
        let request = IsWorkflowTaskValidRequest {
            namespace_id: "id".into(),
            ..Default::default()
        };
        assert!(client.is_workflow_task_valid(request, None).await.unwrap());
        let deadline = Instant::now() + Duration::from_secs(1);
        let result = client
            .is_workflow_task_valid(Default::default(), Some(deadline))
            .await;
        assert_eq!(result.unwrap_err().code(), tonic::Code::DeadlineExceeded);
        assert_eq!(Instant::now(), deadline);
    }
}
