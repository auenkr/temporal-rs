use prost::Message;
use temporal_common::{payload, primitives::SYSTEM_LOCAL_NAMESPACE};
use temporal_proto::temporal::{
    api::{
        common::v1::Payloads,
        enums::v1::WorkflowExecutionStatus,
        errordetails::v1::WorkflowExecutionAlreadyStartedFailure,
        workflow::v1::WorkflowExecutionInfo,
    },
    server::api::{
        common::v1::{HistoryDlqKey, HistoryDlqTaskMetadata},
        enums::v1::{DlqOperationState, DlqOperationType},
    },
};
use temporal_worker::dlq;

use super::*;

fn key() -> HistoryDlqKey {
    HistoryDlqKey {
        task_category: 2,
        source_cluster: "source".into(),
        target_cluster: "target".into(),
    }
}

fn purge() -> PurgeDlqTasksRequest {
    PurgeDlqTasksRequest {
        dlq_key: Some(key()),
        inclusive_max_task_metadata: Some(HistoryDlqTaskMetadata { message_id: 7 }),
    }
}

fn merge() -> MergeDlqTasksRequest {
    MergeDlqTasksRequest {
        dlq_key: Some(key()),
        inclusive_max_task_metadata: Some(HistoryDlqTaskMetadata { message_id: 7 }),
        batch_size: -3,
    }
}

fn token() -> Vec<u8> {
    let token = DlqJobToken {
        workflow_id: "workflow-id".into(),
        run_id: RUN_ID.into(),
    };
    token.encode_to_vec()
}

/// The input of the only workflow that was started, as JSON.
fn started(peers: &Peers, token: &[u8], run_id: &str) -> serde_json::Value {
    let start: workflow::StartWorkflowExecutionRequest = peers.sent();
    assert_eq!(start.namespace, SYSTEM_LOCAL_NAMESPACE);
    assert_eq!(
        start.workflow_type.unwrap().name,
        "temporal-sys-dlq-workflow"
    );
    assert_eq!(start.task_queue.unwrap().name, "default-worker-tq");
    assert!(!start.request_id.is_empty());
    let name = "manage-dlq-tasks-2_source_target_";
    assert!(start.workflow_id.starts_with(name), "{}", start.workflow_id);
    let token = DlqJobToken::decode(token).unwrap();
    assert_eq!(token.workflow_id, start.workflow_id);
    assert_eq!(token.run_id, run_id);
    let input = &start.input.unwrap().payloads[0];
    assert_eq!(input.metadata["encoding"], "json/plain");
    serde_json::from_slice(&input.data).unwrap()
}

fn described(peers: &Peers, status: WorkflowExecutionStatus) {
    let info = WorkflowExecutionInfo {
        status: status.into(),
        start_time: Some(prost_types::Timestamp {
            seconds: 1,
            nanos: 0,
        }),
        close_time: Some(prost_types::Timestamp {
            seconds: 2,
            nanos: 0,
        }),
        ..Default::default()
    };
    let answer = workflow::DescribeWorkflowExecutionResponse {
        workflow_execution_info: Some(info),
        ..Default::default()
    };
    let answers = &peers.answers;
    answers.push("describe_workflow_execution", Ok(answer));
}

fn answered(peers: &Peers, workflow_type: &str) {
    let progress = dlq::Progress {
        max_message_id_to_process: 7,
        last_processed_message_id: 5,
        number_of_messages_processed: 4,
        workflow_type: workflow_type.into(),
        dlq_key: dlq::Key {
            task_category_id: 2,
            source_cluster: "source".into(),
            target_cluster: "target".into(),
        },
    };
    let answer = workflow::QueryWorkflowResponse {
        query_result: Some(payload::payloads([payload::encode(&progress).unwrap()])),
        ..Default::default()
    };
    peers.answers.push("query_workflow", Ok(answer));
}

#[tokio::test]
async fn starts_jobs() {
    let (handler, peers) = handler();
    let params = |key: &str| {
        let mut params = serde_json::json!({
            "WorkflowType": key,
            "DeleteParams": {
                "TaskCategoryID": 0, "SourceCluster": "", "TargetCluster": "", "MaxMessageID": 0,
            },
            "MergeParams": {
                "TaskCategoryID": 0, "SourceCluster": "", "TargetCluster": "", "MaxMessageID": 0,
                "BatchSize": 0,
            },
        });
        let own = if key == "delete" {
            &mut params["DeleteParams"]
        } else {
            &mut params["MergeParams"]
        };
        own["TaskCategoryID"] = 2.into();
        own["SourceCluster"] = "source".into();
        own["TargetCluster"] = "target".into();
        own["MaxMessageID"] = 7.into();
        params
    };
    let response = handler.purge_dlq_tasks(Request::new(purge())).await;
    let token = response.unwrap().into_inner().job_token;
    assert_eq!(started(&peers, &token, "started"), params("delete"));

    let response = handler.merge_dlq_tasks(Request::new(merge())).await;
    let token = response.unwrap().into_inner().job_token;
    let mut expected = params("merge");
    expected["MergeParams"]["BatchSize"] = (-3).into();
    assert_eq!(started(&peers, &token, "started"), expected);

    // The job that runs already is the answer, whatever it does.
    let running = ServiceError::workflow_execution_already_started(
        "running",
        WorkflowExecutionAlreadyStartedFailure {
            run_id: RUN_ID.into(),
            ..Default::default()
        },
    );
    let running: Result<workflow::StartWorkflowExecutionResponse, Status> = Err(running.into());
    peers.answers.push("start_workflow_execution", running);
    let response = handler.purge_dlq_tasks(Request::new(purge())).await;
    let token = response.unwrap().into_inner().job_token;
    started(&peers, &token, RUN_ID);

    let refused: Result<workflow::StartWorkflowExecutionResponse, Status> =
        Err(ServiceError::unavailable("down").into());
    peers.answers.push("start_workflow_execution", refused);
    let response = handler.merge_dlq_tasks(Request::new(merge())).await;
    assert_error(response, &ErrorKind::Unavailable, "down");
}

#[tokio::test]
async fn refuses_incomplete_requests() {
    let (handler, peers) = handler();
    let without = |change: fn(&mut HistoryDlqKey)| {
        let mut key = key();
        change(&mut key);
        Some(key)
    };
    for (dlq_key, message) in [
        (None, "SourceCluster is not set on request."),
        (
            without(|key| key.source_cluster.clear()),
            "SourceCluster is not set on request.",
        ),
        (
            without(|key| key.target_cluster.clear()),
            "TargetCluster is not set on request.",
        ),
    ] {
        let request = PurgeDlqTasksRequest {
            dlq_key: dlq_key.clone(),
            ..purge()
        };
        let response = handler.purge_dlq_tasks(Request::new(request)).await;
        assert_invalid(response, message);
        let request = MergeDlqTasksRequest { dlq_key, ..merge() };
        let response = handler.merge_dlq_tasks(Request::new(request)).await;
        assert_invalid(response, message);
    }
    let request = PurgeDlqTasksRequest {
        inclusive_max_task_metadata: None,
        ..purge()
    };
    let response = handler.purge_dlq_tasks(Request::new(request)).await;
    assert_invalid(response, "must supply inclusive_max_task_metadata");

    let message = "Invalid DLQ job token.: proto: cannot parse invalid wire-format data";
    let request = DescribeDlqJobRequest {
        job_token: "?".into(),
    };
    let response = handler.describe_dlq_job(Request::new(request)).await;
    assert_invalid(response, message);
    let request = CancelDlqJobRequest {
        job_token: "?".into(),
        ..Default::default()
    };
    let response = handler.cancel_dlq_job(Request::new(request)).await;
    assert_invalid(response, message);
    assert!(peers.is_unused());
}

#[tokio::test]
async fn describes_jobs() {
    let (handler, peers) = handler();
    let describe = || {
        handler.describe_dlq_job(Request::new(DescribeDlqJobRequest {
            job_token: token().into(),
        }))
    };
    for (status, workflow_type, state, operation) in [
        (
            WorkflowExecutionStatus::Running,
            dlq::TYPE_MERGE,
            DlqOperationState::Running,
            DlqOperationType::Merge,
        ),
        (
            WorkflowExecutionStatus::Completed,
            dlq::TYPE_DELETE,
            DlqOperationState::Completed,
            DlqOperationType::Purge,
        ),
        (
            WorkflowExecutionStatus::Terminated,
            dlq::TYPE_MERGE,
            DlqOperationState::Failed,
            DlqOperationType::Merge,
        ),
    ] {
        described(&peers, status);
        answered(&peers, workflow_type);
        let response = describe().await.unwrap().into_inner();
        let expected = DescribeDlqJobResponse {
            dlq_key: Some(key()),
            operation_type: operation.into(),
            operation_state: state.into(),
            start_time: Some(prost_types::Timestamp {
                seconds: 1,
                nanos: 0,
            }),
            end_time: Some(prost_types::Timestamp {
                seconds: 2,
                nanos: 0,
            }),
            max_message_id: 7,
            last_processed_message_id: 5,
            messages_processed: 4,
        };
        assert_eq!(response, expected);
        let mut requests = std::mem::take(&mut *lock(&peers.requests)).into_iter();
        let mut next = || requests.next().unwrap();
        let sent = next().downcast::<workflow::DescribeWorkflowExecutionRequest>();
        let sent = sent.unwrap();
        assert_eq!(sent.namespace, SYSTEM_LOCAL_NAMESPACE);
        assert_eq!(sent.execution, execution(RUN_ID));
        let sent = next().downcast::<workflow::QueryWorkflowRequest>().unwrap();
        assert_eq!(sent.namespace, SYSTEM_LOCAL_NAMESPACE);
        assert_eq!(sent.execution, execution(RUN_ID));
        assert_eq!(sent.query.unwrap().query_type, "dlq-job-progress-query");
    }

    // The job was started with another type.
    answered(&peers, "other");
    let message = "Invalid DLQ workflow type: Unspecified";
    assert_error(describe().await, &ErrorKind::Internal, message);

    let empty = workflow::QueryWorkflowResponse {
        query_result: Some(Payloads::default()),
        ..Default::default()
    };
    peers.answers.push("query_workflow", Ok(empty));
    assert_error(describe().await, &ErrorKind::Unknown, "no data available");
}

#[tokio::test]
async fn cancels_jobs() {
    let (handler, peers) = handler();
    let cancel = || {
        handler.cancel_dlq_job(Request::new(CancelDlqJobRequest {
            job_token: token().into(),
            reason: "reason".into(),
        }))
    };
    described(&peers, WorkflowExecutionStatus::Completed);
    assert!(!cancel().await.unwrap().into_inner().canceled);
    let _: workflow::DescribeWorkflowExecutionRequest = peers.sent();

    described(&peers, WorkflowExecutionStatus::Running);
    assert!(cancel().await.unwrap().into_inner().canceled);
    let last = lock(&peers.requests).pop().unwrap();
    let sent = last.downcast::<workflow::TerminateWorkflowExecutionRequest>();
    let sent = sent.unwrap();
    assert_eq!(sent.namespace, SYSTEM_LOCAL_NAMESPACE);
    assert_eq!(sent.workflow_execution, execution(RUN_ID));
    assert_eq!(sent.reason, "reason");
}
