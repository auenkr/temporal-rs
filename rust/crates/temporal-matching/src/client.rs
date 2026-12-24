//! What matching calls on other nodes. Dropping a future cancels its call, and the headers of the
//! current request go with it.

use async_trait::async_trait;
use temporal_proto::temporal::server::api::historyservice::v1::{
    IsActivityTaskValidRequest, IsWorkflowTaskValidRequest,
};
use temporal_proto::temporal::server::api::matchingservice::v1::{
    AddActivityTaskRequest, AddWorkflowTaskRequest, DispatchNexusTaskRequest,
    DispatchNexusTaskResponse, GetTaskQueueUserDataRequest, GetTaskQueueUserDataResponse,
    PollActivityTaskQueueRequest, PollActivityTaskQueueResponse, PollNexusTaskQueueRequest,
    PollNexusTaskQueueResponse, PollWorkflowTaskQueueRequest, PollWorkflowTaskQueueResponse,
    QueryWorkflowRequest, QueryWorkflowResponse, ReplicateTaskQueueUserDataRequest,
    UpdateTaskQueueUserDataRequest,
};
use temporal_proto::temporal::server::api::taskqueue::v1::LimiterHint;
use tokio::time::Instant;

use crate::error::Result;

type Deadline = Option<Instant>;

/// The answer to an added task.
#[derive(Debug, Clone)]
pub struct Added {
    /// From the trailer, which also comes with errors. See `fc_manager::hints_from_trailer`.
    pub hints: Vec<LimiterHint>,
    pub result: Result<()>,
}

/// The matching node that owns the task queue partition in the request.
#[async_trait]
pub trait MatchingClient: Send + Sync {
    async fn add_workflow_task(&self, request: AddWorkflowTaskRequest, deadline: Deadline)
    -> Added;

    async fn add_activity_task(&self, request: AddActivityTaskRequest, deadline: Deadline)
    -> Added;

    async fn query_workflow(
        &self,
        request: QueryWorkflowRequest,
        deadline: Deadline,
    ) -> Result<QueryWorkflowResponse>;

    async fn dispatch_nexus_task(
        &self,
        request: DispatchNexusTaskRequest,
        deadline: Deadline,
    ) -> Result<DispatchNexusTaskResponse>;

    async fn poll_workflow_task_queue(
        &self,
        request: PollWorkflowTaskQueueRequest,
        deadline: Deadline,
    ) -> Result<PollWorkflowTaskQueueResponse>;

    async fn poll_activity_task_queue(
        &self,
        request: PollActivityTaskQueueRequest,
        deadline: Deadline,
    ) -> Result<PollActivityTaskQueueResponse>;

    async fn poll_nexus_task_queue(
        &self,
        request: PollNexusTaskQueueRequest,
        deadline: Deadline,
    ) -> Result<PollNexusTaskQueueResponse>;
}

/// The matching node that owns the task queue partition in the request, or for updates the user data
/// of the namespace.
#[async_trait]
pub trait UserDataClient: Send + Sync {
    async fn get_task_queue_user_data(
        &self,
        request: GetTaskQueueUserDataRequest,
        deadline: Deadline,
    ) -> Result<GetTaskQueueUserDataResponse>;

    /// Writes user data to the database if it still has the version in the request.
    async fn update_task_queue_user_data(
        &self,
        request: UpdateTaskQueueUserDataRequest,
        deadline: Deadline,
    ) -> Result<()>;

    /// Sends user data to the other clusters of the namespace.
    async fn replicate_task_queue_user_data(
        &self,
        request: ReplicateTaskQueueUserDataRequest,
        deadline: Deadline,
    ) -> Result<()>;
}

/// The history shard that owns the workflow in the request.
#[async_trait]
pub trait HistoryClient: Send + Sync {
    async fn is_workflow_task_valid(
        &self,
        request: IsWorkflowTaskValidRequest,
        deadline: Deadline,
    ) -> Result<bool>;

    async fn is_activity_task_valid(
        &self,
        request: IsActivityTaskValidRequest,
        deadline: Deadline,
    ) -> Result<bool>;
}
