use temporal_proto::temporal::server::api::matchingservice::v1::{
    self as matching, matching_service_client::MatchingServiceClient,
    matching_service_server::MatchingService,
};
use tonic::{Request, Response, Status, transport::Channel};
// The eval cluster runs a single Go matching process.
pub struct EvalMatching(pub MatchingServiceClient<Channel>);

#[tonic::async_trait]
impl MatchingService for EvalMatching {
    async fn sync_deployment_user_data(
        &self,
        request: Request<matching::SyncDeploymentUserDataRequest>,
    ) -> Result<Response<matching::SyncDeploymentUserDataResponse>, Status> {
        self.0.clone().sync_deployment_user_data(request).await
    }
    async fn describe_task_queue(
        &self,
        request: Request<matching::DescribeTaskQueueRequest>,
    ) -> Result<Response<matching::DescribeTaskQueueResponse>, Status> {
        self.0.clone().describe_task_queue(request).await
    }

    async fn check_task_queue_user_data_propagation(
        &self,
        request: Request<matching::CheckTaskQueueUserDataPropagationRequest>,
    ) -> Result<Response<matching::CheckTaskQueueUserDataPropagationResponse>, Status> {
        self.0
            .clone()
            .check_task_queue_user_data_propagation(request)
            .await
    }
}
