//! Messages sent by matching to history for a new deployment version.
//! See `service/worker/workerdeployment/{client,util}.go`.

use std::collections::BTreeMap;

use prost::Name;
use temporal_common::{
    error::ServiceError, farm::fingerprint64, payload, primitives::PER_NS_WORKER_TASK_QUEUE,
};
use temporal_proto::temporal::{
    api::{
        common::v1::{
            Payload, Payloads, Priority, SearchAttributes, WorkflowExecution, WorkflowType,
        },
        enums::v1::{
            TaskQueueType, UpdateWorkflowExecutionLifecycleStage, WorkflowIdConflictPolicy,
            WorkflowIdReusePolicy,
        },
        taskqueue::v1::TaskQueue,
        update::v1::{Input, Meta, Request, WaitPolicy},
        workflowservice::v1 as api,
    },
    server::api::{
        deployment::v1::{
            RegisterWorkerInWorkerDeploymentArgs, WorkerDeploymentLocalState,
            WorkerDeploymentWorkflowArgs,
        },
        historyservice::v1::{
            self as history,
            execute_multi_operation_request::{Operation, operation::Operation as Op},
        },
    },
};
use temporal_searchattribute::{encode_keyword, sadefs::TEMPORAL_NAMESPACE_DIVISION};
use temporal_worker_versioning::{Version, WORKER_DEPLOYMENT_WORKFLOW_ID_PREFIX, version};

pub const WORKFLOW_TYPE: &str = "temporal-sys-worker-deployment-workflow";
pub const VERSION_WORKFLOW_TYPE: &str = "temporal-sys-worker-deployment-version-workflow";
pub const REGISTER_WORKER: &str = "register-worker-in-deployment";
pub const VISIBILITY_QUERY: &str = "WorkflowType = 'temporal-sys-worker-deployment-workflow' AND TemporalNamespaceDivision = 'TemporalWorkerDeployment' AND ExecutionStatus = 'Running'";

/// The same poll on different partitions must deduplicate to a single update.
pub fn request_id(build_id: &str, queue: &str, task_type: TaskQueueType) -> String {
    format!(
        "_auto_create_{}-{}-{}",
        fingerprint64(build_id.as_bytes()),
        fingerprint64(queue.as_bytes()),
        task_type as i32
    )
}

/// The deployment client uses the Go SDK's PreferProtoDataConverter.
fn input<T: Name>(message: &T) -> Payloads {
    payload::payloads([Payload {
        metadata: BTreeMap::from([
            (
                payload::ENCODING.into(),
                payload::encoding::PROTO.to_owned().into(),
            ),
            (payload::MESSAGE_TYPE.into(), T::full_name().into()),
        ]),
        data: message.encode_to_vec().into(),
        ..Default::default()
    }])
}

/// Inputs from the poll, namespace registry and namespace-scoped configuration.
pub struct Registration<'a> {
    pub namespace_id: &'a str,
    pub namespace: &'a str,
    pub deployment: &'a str,
    pub build_id: &'a str,
    pub task_queue: &'a str,
    pub task_type: TaskQueueType,
    pub max_task_queues: i32,
}

impl Registration<'_> {
    pub fn workflow_id(&self) -> String {
        format!(
            "{}{}{}",
            WORKER_DEPLOYMENT_WORKFLOW_ID_PREFIX,
            version::DELIMITER,
            self.deployment
        )
    }

    pub fn describe(&self) -> history::DescribeWorkflowExecutionRequest {
        history::DescribeWorkflowExecutionRequest {
            namespace_id: self.namespace_id.into(),
            request: Some(api::DescribeWorkflowExecutionRequest {
                namespace: self.namespace.into(),
                execution: Some(WorkflowExecution {
                    workflow_id: self.workflow_id(),
                    run_id: String::new(),
                }),
            }),
        }
    }

    /// Build once and reuse the exact request when a successful update is not yet complete.
    pub fn update_with_start(
        &self,
        max_id_length: i64,
    ) -> Result<history::ExecuteMultiOperationRequest, ServiceError> {
        version::validate_field(version::BUILD_ID_FIELD, self.build_id, max_id_length)?;
        version::validate_field(
            version::DEPLOYMENT_NAME_FIELD,
            self.deployment,
            max_id_length,
        )?;
        let id = request_id(self.build_id, self.task_queue, self.task_type);
        let identity = "matching service";
        let workflow_id = self.workflow_id();
        let args = WorkerDeploymentWorkflowArgs {
            namespace_name: self.namespace.into(),
            namespace_id: self.namespace_id.into(),
            deployment_name: self.deployment.into(),
            state: Some(WorkerDeploymentLocalState {
                sync_batch_size: 25,
                create_request_id: id.clone(),
                ..Default::default()
            }),
        };
        let start = api::StartWorkflowExecutionRequest {
            namespace: self.namespace.into(),
            workflow_id: workflow_id.clone(),
            workflow_type: Some(WorkflowType {
                name: WORKFLOW_TYPE.into(),
            }),
            task_queue: Some(TaskQueue {
                name: PER_NS_WORKER_TASK_QUEUE.into(),
                ..Default::default()
            }),
            input: Some(input(&args)),
            workflow_id_reuse_policy: WorkflowIdReusePolicy::AllowDuplicate as i32,
            workflow_id_conflict_policy: WorkflowIdConflictPolicy::UseExisting as i32,
            search_attributes: Some(SearchAttributes {
                indexed_fields: BTreeMap::from([(
                    TEMPORAL_NAMESPACE_DIVISION.into(),
                    encode_keyword("TemporalWorkerDeployment"),
                )]),
            }),
            identity: identity.into(),
            request_id: id.clone(),
            priority: Some(Priority {
                priority_key: 1,
                ..Default::default()
            }),
            ..Default::default()
        };
        let args = RegisterWorkerInWorkerDeploymentArgs {
            task_queue_name: self.task_queue.into(),
            task_queue_type: self.task_type as i32,
            max_task_queues: self.max_task_queues,
            version: Some(Version {
                deployment_name: self.deployment.into(),
                build_id: self.build_id.into(),
            }),
        };
        let update = api::UpdateWorkflowExecutionRequest {
            namespace: self.namespace.into(),
            workflow_execution: Some(WorkflowExecution {
                workflow_id: workflow_id.clone(),
                run_id: String::new(),
            }),
            request: Some(Request {
                meta: Some(Meta {
                    update_id: id,
                    identity: identity.into(),
                }),
                input: Some(Input {
                    name: REGISTER_WORKER.into(),
                    args: Some(input(&args)),
                    ..Default::default()
                }),
                ..Default::default()
            }),
            wait_policy: Some(WaitPolicy {
                lifecycle_stage: UpdateWorkflowExecutionLifecycleStage::Completed as i32,
            }),
            ..Default::default()
        };
        let ops = [
            Op::StartWorkflow(history::StartWorkflowExecutionRequest {
                namespace_id: self.namespace_id.into(),
                start_request: Some(start),
                ..Default::default()
            }),
            Op::UpdateWorkflow(history::UpdateWorkflowExecutionRequest {
                namespace_id: self.namespace_id.into(),
                request: Some(update),
            }),
        ];
        Ok(history::ExecuteMultiOperationRequest {
            namespace_id: self.namespace_id.into(),
            workflow_id,
            operations: ops
                .map(|operation| Operation {
                    operation: Some(operation),
                })
                .into(),
        })
    }
}
