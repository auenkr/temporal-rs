//! What a request is routed by between clusters
//! (`common/rpc/interceptor/routing_key_{extractor,interceptor}.go`).

use std::any::Any;

use prost::Message;
use temporal_common::api;
use temporal_proto::temporal::api::workflowservice::v1::{
    ExecuteMultiOperationRequest, execute_multi_operation_request::operation::Operation,
};
use temporal_proto::temporal::server::api::token::v1::Task;

use crate::request::ApiRequest;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum RoutingStrategy {
    #[default]
    Default,
    /// The ID is that of a poller group.
    PollerGroup,
}

/// For example a workflow ID, or empty.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RoutingKey {
    pub id: String,
    pub strategy: RoutingStrategy,
}

impl From<&str> for RoutingKey {
    fn from(id: &str) -> Self {
        Self {
            id: id.to_owned(),
            strategy: RoutingStrategy::Default,
        }
    }
}

/// The routing key of a WorkflowService request; the default key for other services and for requests
/// without a key.
pub fn routing_key(full_method: &str, request: &dyn ApiRequest) -> RoutingKey {
    let Some(name) = full_method.strip_prefix(api::WORKFLOW_SERVICE) else {
        return RoutingKey::default();
    };
    let annotated = request.annotated_routing_key();
    if !annotated.id.is_empty() {
        return annotated;
    }
    // Clients that do not fill in `resource_id` yet.
    let id = match name {
        "RecordActivityTaskHeartbeatById"
        | "RespondActivityTaskCompletedById"
        | "RespondActivityTaskCanceledById"
        | "RespondActivityTaskFailedById" => request.workflow_id().map(str::to_owned),
        "RecordActivityTaskHeartbeat"
        | "RespondActivityTaskCompleted"
        | "RespondActivityTaskCanceled"
        | "RespondActivityTaskFailed"
        | "RespondWorkflowTaskCompleted"
        | "RespondWorkflowTaskFailed" => request
            .task_token()
            .and_then(|token| Task::decode(token).ok())
            .map(|task| task.workflow_id),
        "ExecuteMultiOperation" => multi_operation_workflow_id(request),
        "FetchWorkerConfig" | "UpdateWorkerConfig" | "DescribeWorker" | "RecordWorkerHeartbeat" => {
            request.namespace().map(str::to_owned)
        }
        _ => None,
    };
    RoutingKey {
        id: id.unwrap_or_default(),
        strategy: RoutingStrategy::Default,
    }
}

/// The workflow ID of the first operation.
fn multi_operation_workflow_id(request: &dyn ApiRequest) -> Option<String> {
    let request: &ExecuteMultiOperationRequest = (request as &dyn Any).downcast_ref()?;
    match request.operations.first()?.operation.as_ref()? {
        Operation::StartWorkflow(start) => Some(start.workflow_id.clone()),
        Operation::UpdateWorkflow(update) => {
            Some(update.workflow_execution.as_ref()?.workflow_id.clone())
        }
    }
}

/// The cases of `routing_key_interceptor_test.go`.
#[cfg(test)]
mod tests {
    use temporal_proto::temporal::api::common::v1::WorkflowExecution;
    use temporal_proto::temporal::api::deployment::v1::WorkerDeploymentVersion;
    use temporal_proto::temporal::api::taskqueue::v1::TaskQueue;
    use temporal_proto::temporal::api::update::v1::UpdateRef;
    use temporal_proto::temporal::api::workflowservice::v1::*;

    use super::*;

    fn execution() -> Option<WorkflowExecution> {
        Some(WorkflowExecution {
            workflow_id: "wf-id".into(),
            ..Default::default()
        })
    }

    fn version() -> Option<WorkerDeploymentVersion> {
        Some(WorkerDeploymentVersion {
            deployment_name: "test-deployment".into(),
            ..Default::default()
        })
    }

    fn token() -> prost::bytes::Bytes {
        let task = Task {
            workflow_id: "wf-id".into(),
            ..Default::default()
        };
        task.encode_to_vec().into()
    }

    fn key(method: &str, request: &dyn ApiRequest) -> RoutingKey {
        routing_key(&format!("{}{method}", api::WORKFLOW_SERVICE), request)
    }

    macro_rules! check {
        ($($request:ident { $field:ident: $value:expr } => $strategy:ident $id:literal,)*) => {$(
            let method = stringify!($request).trim_end_matches("Request");
            // `..Default` is not needed for requests with a single field.
            #[allow(clippy::needless_update)]
            let request = $request { $field: $value, ..Default::default() };
            let want = RoutingKey { id: $id.into(), strategy: RoutingStrategy::$strategy };
            assert_eq!(key(method, &request), want, "{method}");
        )*};
    }

    fn multi_operation(operation: Option<Operation>) -> ExecuteMultiOperationRequest {
        ExecuteMultiOperationRequest {
            operations: vec![execute_multi_operation_request::Operation { operation }],
            ..Default::default()
        }
    }

    #[test]
    #[allow(deprecated)]
    fn all_methods() {
        check! {
            StartWorkflowExecutionRequest { workflow_id: "wf-id".into() } => Default "wf-id",
            SignalWithStartWorkflowExecutionRequest { workflow_id: "wf-id".into() } => Default "wf-id",
            PauseWorkflowExecutionRequest { workflow_id: "wf-id".into() } => Default "wf-id",
            UnpauseWorkflowExecutionRequest { workflow_id: "wf-id".into() } => Default "wf-id",
            RecordActivityTaskHeartbeatByIdRequest { workflow_id: "wf-id".into() } => Default "wf-id",
            RespondActivityTaskCompletedByIdRequest { workflow_id: "wf-id".into() } => Default "wf-id",
            RespondActivityTaskCanceledByIdRequest { workflow_id: "wf-id".into() } => Default "wf-id",
            RespondActivityTaskFailedByIdRequest { workflow_id: "wf-id".into() } => Default "wf-id",
            DeleteWorkflowExecutionRequest { workflow_execution: execution() } => Default "wf-id",
            RequestCancelWorkflowExecutionRequest { workflow_execution: execution() } => Default "wf-id",
            ResetWorkflowExecutionRequest { workflow_execution: execution() } => Default "wf-id",
            SignalWorkflowExecutionRequest { workflow_execution: execution() } => Default "wf-id",
            TerminateWorkflowExecutionRequest { workflow_execution: execution() } => Default "wf-id",
            UpdateWorkflowExecutionRequest { workflow_execution: execution() } => Default "wf-id",
            UpdateWorkflowExecutionOptionsRequest { workflow_execution: execution() } => Default "wf-id",
            DescribeWorkflowExecutionRequest { execution: execution() } => Default "wf-id",
            GetWorkflowExecutionHistoryRequest { execution: execution() } => Default "wf-id",
            GetWorkflowExecutionHistoryReverseRequest { execution: execution() } => Default "wf-id",
            QueryWorkflowRequest { execution: execution() } => Default "wf-id",
            ResetStickyTaskQueueRequest { execution: execution() } => Default "wf-id",
            ResetActivityRequest { execution: execution() } => Default "wf-id",
            PauseActivityRequest { execution: execution() } => Default "wf-id",
            UnpauseActivityRequest { execution: execution() } => Default "wf-id",
            UpdateActivityOptionsRequest { execution: execution() } => Default "wf-id",
            TriggerWorkflowRuleRequest { execution: execution() } => Default "wf-id",
            RecordActivityTaskHeartbeatRequest { task_token: token() } => Default "wf-id",
            RespondActivityTaskCompletedRequest { task_token: token() } => Default "wf-id",
            RespondActivityTaskCanceledRequest { task_token: token() } => Default "wf-id",
            RespondActivityTaskFailedRequest { task_token: token() } => Default "wf-id",
            RespondWorkflowTaskCompletedRequest { task_token: token() } => Default "wf-id",
            RespondWorkflowTaskFailedRequest { task_token: token() } => Default "wf-id",
            UpdateTaskQueueConfigRequest { task_queue: "test-task-queue".into() } => Default "test-task-queue",
            UpdateWorkerVersioningRulesRequest { task_queue: "test-task-queue".into() } => Default "test-task-queue",
            GetWorkerVersioningRulesRequest { task_queue: "test-task-queue".into() } => Default "test-task-queue",
            UpdateWorkerBuildIdCompatibilityRequest { task_queue: "test-task-queue".into() } => Default "test-task-queue",
            GetWorkerBuildIdCompatibilityRequest { task_queue: "test-task-queue".into() } => Default "test-task-queue",
            ListTaskQueuePartitionsRequest { task_queue: Some(TaskQueue { name: "test-task-queue".into(), ..Default::default() }) } => Default "test-task-queue",
            CreateWorkerDeploymentRequest { deployment_name: "test-deployment".into() } => Default "test-deployment",
            DescribeWorkerDeploymentRequest { deployment_name: "test-deployment".into() } => Default "test-deployment",
            DeleteWorkerDeploymentRequest { deployment_name: "test-deployment".into() } => Default "test-deployment",
            SetWorkerDeploymentCurrentVersionRequest { deployment_name: "test-deployment".into() } => Default "test-deployment",
            SetWorkerDeploymentManagerRequest { deployment_name: "test-deployment".into() } => Default "test-deployment",
            SetWorkerDeploymentRampingVersionRequest { deployment_name: "test-deployment".into() } => Default "test-deployment",
            DescribeWorkerDeploymentVersionRequest { deployment_version: version() } => Default "test-deployment",
            DeleteWorkerDeploymentVersionRequest { deployment_version: version() } => Default "test-deployment",
            UpdateWorkerDeploymentVersionMetadataRequest { deployment_version: version() } => Default "test-deployment",
            CreateWorkerDeploymentVersionRequest { deployment_version: version() } => Default "test-deployment",
            UpdateWorkerDeploymentVersionComputeConfigRequest { deployment_version: version() } => Default "test-deployment",
            ValidateWorkerDeploymentVersionComputeConfigRequest { deployment_version: version() } => Default "test-deployment",
            DeleteActivityExecutionRequest { activity_id: "test-activity-id".into() } => Default "test-activity-id",
            StartNexusOperationExecutionRequest { operation_id: "test-operation-id".into() } => Default "test-operation-id",
            DescribeNexusOperationExecutionRequest { operation_id: "test-operation-id".into() } => Default "test-operation-id",
            PollNexusOperationExecutionRequest { operation_id: "test-operation-id".into() } => Default "test-operation-id",
            RequestCancelNexusOperationExecutionRequest { operation_id: "test-operation-id".into() } => Default "test-operation-id",
            TerminateNexusOperationExecutionRequest { operation_id: "test-operation-id".into() } => Default "test-operation-id",
            DeleteNexusOperationExecutionRequest { operation_id: "test-operation-id".into() } => Default "test-operation-id",
            FetchWorkerConfigRequest { namespace: "test-namespace".into() } => Default "test-namespace",
            UpdateWorkerConfigRequest { namespace: "test-namespace".into() } => Default "test-namespace",
            DescribeWorkerRequest { namespace: "test-namespace".into() } => Default "test-namespace",
            RecordWorkerHeartbeatRequest { namespace: "test-namespace".into() } => Default "test-namespace",
            PollWorkflowTaskQueueRequest { poller_group_id: "test-poller-group-id".into() } => PollerGroup "test-poller-group-id",
            PollActivityTaskQueueRequest { poller_group_id: "test-poller-group-id".into() } => PollerGroup "test-poller-group-id",
            PollNexusTaskQueueRequest { poller_group_id: "test-poller-group-id".into() } => PollerGroup "test-poller-group-id",
            RespondQueryTaskCompletedRequest { poller_group_id: "test-poller-group-id".into() } => PollerGroup "test-poller-group-id",
            RespondNexusTaskCompletedRequest { poller_group_id: "test-poller-group-id".into() } => PollerGroup "test-poller-group-id",
            RespondNexusTaskFailedRequest { poller_group_id: "test-poller-group-id".into() } => PollerGroup "test-poller-group-id",
            PollWorkflowExecutionUpdateRequest {
                update_ref: Some(UpdateRef { workflow_execution: execution(), ..Default::default() })
            } => Default "wf-id",
        }
        let start = StartWorkflowExecutionRequest {
            workflow_id: "wf-id".into(),
            ..Default::default()
        };
        assert_eq!(
            key(
                "ExecuteMultiOperation",
                &multi_operation(Some(Operation::StartWorkflow(start)))
            ),
            "wf-id".into()
        );
    }

    #[test]
    fn prefers_resource_id() {
        let request = RespondActivityTaskCompletedRequest {
            task_token: token(),
            resource_id: "workflow:a:b".into(),
            ..Default::default()
        };
        assert_eq!(key("RespondActivityTaskCompleted", &request), "a:b".into());
    }

    #[test]
    fn skips_other_services_and_methods_without_key() {
        let request = StartWorkflowExecutionRequest {
            workflow_id: "should-not-extract".into(),
            ..Default::default()
        };
        let method = "/temporal.api.operatorservice.v1.OperatorService/AddSearchAttributes";
        assert_eq!(routing_key(method, &request), RoutingKey::default());
        assert_eq!(
            key("ListNamespaces", &ListNamespacesRequest::default()),
            RoutingKey::default()
        );
    }

    #[test]
    fn incomplete_requests() {
        let none = RoutingKey::default();
        let terminate = TerminateWorkflowExecutionRequest::default();
        assert_eq!(key("TerminateWorkflowExecution", &terminate), none);
        let invalid = RespondActivityTaskCompletedRequest {
            task_token: b"invalid".as_slice().into(),
            ..Default::default()
        };
        assert_eq!(key("RespondActivityTaskCompleted", &invalid), none);
        let empty = ExecuteMultiOperationRequest::default();
        assert_eq!(key("ExecuteMultiOperation", &empty), none);
        assert_eq!(key("ExecuteMultiOperation", &multi_operation(None)), none);
        let update = UpdateWorkflowExecutionRequest {
            workflow_execution: execution(),
            ..Default::default()
        };
        assert_eq!(
            key(
                "ExecuteMultiOperation",
                &multi_operation(Some(Operation::UpdateWorkflow(update)))
            ),
            "wf-id".into()
        );
    }
}
