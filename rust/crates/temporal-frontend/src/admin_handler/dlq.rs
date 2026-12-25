//! Jobs on the dead letter queues of the history service. Each is a workflow in the system namespace
//! (`temporal_worker::dlq`). Its ID names the queue, so there is one job at a time.

use std::time::Duration;

use prost::Message;
use temporal_common::{
    error::ErrorKind,
    payload,
    primitives::{DEFAULT_WORKER_TASK_QUEUE, SYSTEM_LOCAL_NAMESPACE},
};
use temporal_persistence::manager::history_task_queue::history_task_queue_name;
use temporal_proto::temporal::{
    api::{
        common::v1::{WorkflowExecution, WorkflowType},
        enums::v1::{TaskQueueKind, WorkflowExecutionStatus},
        query::v1::WorkflowQuery,
        taskqueue::v1::TaskQueue,
        workflow::v1::WorkflowExecutionInfo,
        workflowservice::v1::{
            DescribeWorkflowExecutionRequest, QueryWorkflowRequest, StartWorkflowExecutionRequest,
            TerminateWorkflowExecutionRequest,
        },
    },
    server::api::{
        common::v1::{HistoryDlqKey, HistoryDlqTaskMetadata},
        enums::v1::{DlqOperationState, DlqOperationType},
    },
};
use temporal_worker::dlq;

use super::*;

const IDENTITY: &str = "temporal-system";
/// How long the client of the Go SDK waits for an answer.
const CALL_TIMEOUT: Duration = Duration::from_secs(10);

/// History knows which categories there are. A job for another one fails.
fn check_key(key: Option<HistoryDlqKey>) -> Result<HistoryDlqKey, ServiceError> {
    let key = key.unwrap_or_default();
    for (cluster, name) in [
        (&key.source_cluster, "SourceCluster"),
        (&key.target_cluster, "TargetCluster"),
    ] {
        if cluster.is_empty() {
            return Err(ServiceError::invalid_argument(format!(
                "{name} is not set on request."
            )));
        }
    }
    Ok(key)
}

/// Go panics without it. A default would be the first message.
fn last_message(metadata: Option<HistoryDlqTaskMetadata>) -> Result<i64, ServiceError> {
    let metadata = metadata
        .ok_or_else(|| ServiceError::invalid_argument("must supply inclusive_max_task_metadata"))?;
    Ok(metadata.message_id)
}

fn workflow_key(key: &HistoryDlqKey) -> dlq::Key {
    dlq::Key {
        task_category_id: key.task_category.into(),
        source_cluster: key.source_cluster.clone(),
        target_cluster: key.target_cluster.clone(),
    }
}

/// The workflow that a job token names.
fn job(token: &[u8]) -> Result<Option<WorkflowExecution>, ServiceError> {
    let token = DlqJobToken::decode(token).map_err(|_| {
        ServiceError::invalid_argument(
            "Invalid DLQ job token.: proto: cannot parse invalid wire-format data",
        )
    })?;
    Ok(Some(WorkflowExecution {
        workflow_id: token.workflow_id,
        run_id: token.run_id,
    }))
}

impl AdminHandler {
    /// Returns the token of the job. If one runs on the queue already, that is the job.
    async fn start_dlq_job(
        &self,
        context: &Context,
        key: &HistoryDlqKey,
        params: &dlq::WorkflowParams,
    ) -> Result<Vec<u8>, Status> {
        let input = payload::encode(params).map_err(|e| Status::unknown(e.to_string()))?;
        let name =
            history_task_queue_name(key.task_category, &key.source_cluster, &key.target_cluster);
        let workflow_id = format!("manage-dlq-tasks-{name}");
        let start = StartWorkflowExecutionRequest {
            namespace: SYSTEM_LOCAL_NAMESPACE.into(),
            workflow_id: workflow_id.clone(),
            workflow_type: Some(WorkflowType {
                name: dlq::WORKFLOW_TYPE.into(),
            }),
            task_queue: Some(TaskQueue {
                name: DEFAULT_WORKER_TASK_QUEUE.into(),
                kind: TaskQueueKind::Normal.into(),
                ..Default::default()
            }),
            input: Some(payload::payloads([input])),
            // The Go SDK sends these even if they are empty, and the history keeps them.
            workflow_execution_timeout: Some(Default::default()),
            workflow_run_timeout: Some(Default::default()),
            workflow_task_timeout: Some(Default::default()),
            header: Some(Default::default()),
            request_id: uuid::Uuid::new_v4().to_string(),
            identity: IDENTITY.into(),
            ..Default::default()
        };
        let start = context.call_within(CALL_TIMEOUT, start);
        let run_id = match self.parts.frontend.start_workflow_execution(start).await {
            Ok(response) => response.into_inner().run_id,
            Err(status) => match ServiceError::from(status.clone()).kind() {
                ErrorKind::WorkflowExecutionAlreadyStarted(running) => running.run_id.clone(),
                _ => return Err(status),
            },
        };
        let token = DlqJobToken {
            workflow_id,
            run_id,
        };
        Ok(token.encode_to_vec())
    }

    async fn dlq_job_info(
        &self,
        context: &Context,
        execution: Option<WorkflowExecution>,
    ) -> Result<WorkflowExecutionInfo, Status> {
        let describe = DescribeWorkflowExecutionRequest {
            namespace: SYSTEM_LOCAL_NAMESPACE.into(),
            execution,
        };
        let describe = context.call_within(CALL_TIMEOUT, describe);
        let frontend = &self.parts.frontend;
        let response = frontend.describe_workflow_execution(describe).await?;
        let info = response.into_inner().workflow_execution_info;
        Ok(info.unwrap_or_default())
    }

    pub(super) async fn purge_dlq_tasks(
        &self,
        context: Context,
        request: PurgeDlqTasksRequest,
    ) -> Result<PurgeDlqTasksResponse, Status> {
        let key = check_key(request.dlq_key)?;
        let params = dlq::WorkflowParams {
            workflow_type: dlq::TYPE_DELETE.into(),
            delete_params: dlq::DeleteParams {
                key: workflow_key(&key),
                max_message_id: last_message(request.inclusive_max_task_metadata)?,
            },
            ..Default::default()
        };
        let token = self.start_dlq_job(&context, &key, &params).await?;
        Ok(PurgeDlqTasksResponse {
            job_token: token.into(),
        })
    }

    pub(super) async fn merge_dlq_tasks(
        &self,
        context: Context,
        request: MergeDlqTasksRequest,
    ) -> Result<MergeDlqTasksResponse, Status> {
        let key = check_key(request.dlq_key)?;
        let params = dlq::WorkflowParams {
            workflow_type: dlq::TYPE_MERGE.into(),
            merge_params: dlq::MergeParams {
                key: workflow_key(&key),
                max_message_id: last_message(request.inclusive_max_task_metadata)?,
                // The workflow checks it.
                batch_size: request.batch_size.into(),
            },
            ..Default::default()
        };
        let token = self.start_dlq_job(&context, &key, &params).await?;
        Ok(MergeDlqTasksResponse {
            job_token: token.into(),
        })
    }

    pub(super) async fn describe_dlq_job(
        &self,
        context: Context,
        request: DescribeDlqJobRequest,
    ) -> Result<DescribeDlqJobResponse, Status> {
        let execution = job(&request.job_token)?;
        let info = self.dlq_job_info(&context, execution.clone()).await?;
        let query = QueryWorkflowRequest {
            namespace: SYSTEM_LOCAL_NAMESPACE.into(),
            execution,
            query: Some(WorkflowQuery {
                query_type: dlq::PROGRESS_QUERY.into(),
                ..Default::default()
            }),
            ..Default::default()
        };
        let query = context.call_within(CALL_TIMEOUT, query);
        let answer = self.parts.frontend.query_workflow(query).await?;
        let answer = answer.into_inner().query_result.unwrap_or_default();
        let answer = answer
            .payloads
            .first()
            .ok_or_else(|| Status::unknown("no data available"))?;
        let progress: dlq::Progress =
            payload::decode(answer).map_err(|e| Status::unknown(e.to_string()))?;

        let operation_state = match info.status() {
            WorkflowExecutionStatus::Running => DlqOperationState::Running,
            WorkflowExecutionStatus::Completed => DlqOperationState::Completed,
            _ => DlqOperationState::Failed,
        };
        let operation_type = match &*progress.workflow_type {
            dlq::TYPE_DELETE => DlqOperationType::Purge,
            dlq::TYPE_MERGE => DlqOperationType::Merge,
            // Go prints the result of this match, not the type of the workflow.
            _ => {
                return Err(
                    ServiceError::internal("Invalid DLQ workflow type: Unspecified").into(),
                );
            }
        };
        Ok(DescribeDlqJobResponse {
            dlq_key: Some(HistoryDlqKey {
                // Go cuts it off too.
                task_category: progress.dlq_key.task_category_id as i32,
                source_cluster: progress.dlq_key.source_cluster,
                target_cluster: progress.dlq_key.target_cluster,
            }),
            operation_type: operation_type.into(),
            operation_state: operation_state.into(),
            start_time: info.start_time,
            end_time: info.close_time,
            max_message_id: progress.max_message_id_to_process,
            last_processed_message_id: progress.last_processed_message_id,
            messages_processed: progress.number_of_messages_processed,
        })
    }

    /// Terminates the workflow. An activity that runs then still finishes its batch.
    pub(super) async fn cancel_dlq_job(
        &self,
        context: Context,
        request: CancelDlqJobRequest,
    ) -> Result<CancelDlqJobResponse, Status> {
        let execution = job(&request.job_token)?;
        let info = self.dlq_job_info(&context, execution.clone()).await?;
        if info.status() != WorkflowExecutionStatus::Running {
            return Ok(CancelDlqJobResponse { canceled: false });
        }
        let terminate = TerminateWorkflowExecutionRequest {
            namespace: SYSTEM_LOCAL_NAMESPACE.into(),
            workflow_execution: execution,
            reason: request.reason,
            identity: IDENTITY.into(),
            ..Default::default()
        };
        let terminate = context.call_within(CALL_TIMEOUT, terminate);
        let frontend = &self.parts.frontend;
        frontend.terminate_workflow_execution(terminate).await?;
        Ok(CancelDlqJobResponse { canceled: true })
    }
}
