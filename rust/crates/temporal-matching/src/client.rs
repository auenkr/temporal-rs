//! What matching calls on other nodes. Dropping a future cancels its call, and the headers of the
//! current request go with it.

use async_trait::async_trait;
use temporal_namespace::Namespace;
use temporal_proto::temporal::api::deployment::v1::Deployment;
use temporal_proto::temporal::api::enums::v1::TaskQueueType;
use temporal_proto::temporal::server::api::historyservice::v1::{
    IsActivityTaskValidRequest, IsWorkflowTaskValidRequest, UnbindSessionRequest,
};
use temporal_proto::temporal::server::api::matchingservice::v1::{
    AddActivityTaskRequest, AddWorkflowTaskRequest, CancelOutstandingWorkerPollsPartitionRequest,
    DescribeTaskQueuePartitionRequest, DescribeTaskQueuePartitionResponse,
    DescribeTaskQueueRequest, DescribeTaskQueueResponse, DescribeWorkerRequest,
    DescribeWorkerResponse, DispatchNexusTaskRequest,
    DispatchNexusTaskResponse, DrainSessionWorkerQueueRequest, ForceLoadTaskQueuePartitionRequest,
    ForceLoadTaskQueuePartitionResponse, GetTaskQueueUserDataRequest, GetTaskQueueUserDataResponse,
    PollActivityTaskQueueRequest, PollActivityTaskQueueResponse, PollNexusTaskQueueRequest,
    PollNexusTaskQueueResponse, PollWorkflowTaskQueueRequest, PollWorkflowTaskQueueResponse,
    QueryWorkflowRequest, QueryWorkflowResponse, ReplicateTaskQueueUserDataRequest,
    UpdateTaskQueueUserDataRequest,
};
use temporal_proto::temporal::server::api::taskqueue::v1::LimiterHint;
use tokio::time::Instant;

use crate::error::Result;

pub mod activity;
mod registration;
pub mod workflow;
pub use registration::{DeploymentVisibility, Deployments};
pub(crate) mod rpc;
pub use rpc::{ConcurrencyRpc, HistoryRpc, MatchingRpc};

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

    async fn describe_task_queue_partition(
        &self,
        request: DescribeTaskQueuePartitionRequest,
        deadline: Deadline,
    ) -> Result<DescribeTaskQueuePartitionResponse>;

    async fn force_load_task_queue_partition(
        &self,
        request: ForceLoadTaskQueuePartitionRequest,
        deadline: Deadline,
    ) -> Result<ForceLoadTaskQueuePartitionResponse>;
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

/// The matching node that owns the task queue partition in the request.
#[async_trait]
pub trait WorkerClient: Send + Sync {
    /// Returns how many polls were canceled.
    async fn cancel_worker_polls(
        &self,
        request: CancelOutstandingWorkerPollsPartitionRequest,
        deadline: Deadline,
    ) -> Result<i32>;

    /// This one goes to the owner of the root partition.
    async fn describe_task_queue(
        &self,
        request: DescribeTaskQueueRequest,
        deadline: Deadline,
    ) -> Result<DescribeTaskQueueResponse>;

    /// This one goes to the node that has the heartbeats of the namespace.
    async fn describe_worker(
        &self,
        request: DescribeWorkerRequest,
        deadline: Deadline,
    ) -> Result<DescribeWorkerResponse>;

    async fn drain_worker_queue(
        &self,
        request: DrainSessionWorkerQueueRequest,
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

    /// Moves a workflow from the queue of its session worker back to the normal one.
    async fn unbind_session(&self, request: UnbindSessionRequest, deadline: Deadline)
    -> Result<()>;
}

/// The workflows that manage worker deployments.
#[async_trait]
pub trait DeploymentClient: Send + Sync {
    /// Makes a task queue part of a deployment version, and the version part of its deployment.
    async fn register_task_queue_worker(
        &self,
        namespace: &Namespace,
        deployment: &Deployment,
        task_queue: &str,
        task_type: TaskQueueType,
        deadline: Deadline,
    ) -> Result<()>;
}
