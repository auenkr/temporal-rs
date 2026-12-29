use std::sync::Mutex;

use temporal_proto::temporal::api::{
    errordetails::v1::WorkflowExecutionAlreadyStartedFailure,
    workflowservice::v1::StartWorkflowExecutionResponse,
};
use tonic::{Response, Status};

use super::*;

/// Fails with these errors, last one first, and then succeeds.
#[derive(Default)]
struct Frontend {
    errors: Mutex<Vec<Status>>,
    requests: Mutex<Vec<StartWorkflowExecutionRequest>>,
}

#[tonic::async_trait]
impl WorkflowService for Frontend {
    async fn start_workflow_execution(
        &self,
        request: Request<StartWorkflowExecutionRequest>,
    ) -> Result<Response<StartWorkflowExecutionResponse>, Status> {
        self.requests.lock().unwrap().push(request.into_inner());
        match self.errors.lock().unwrap().pop() {
            Some(error) => Err(error),
            None => Ok(Response::new(Default::default())),
        }
    }
}

#[tokio::test(start_paused = true)]
async fn execution_cron_matches_pinned_go() {
    let running = ServiceError::workflow_execution_already_started(
        "running",
        WorkflowExecutionAlreadyStartedFailure::default(),
    );
    let frontend = Frontend {
        errors: Mutex::new(vec![running.into(), Status::unavailable("retry")]),
        ..Default::default()
    };
    let stop = CancellationToken::new();
    start_queue(&frontend, "evals-cron", "worker", &stop, executions_request).await;
    stop.cancel();
    start_queue(&frontend, "evals-cron", "worker", &stop, executions_request).await;
    let requests = frontend.requests.into_inner().unwrap();
    assert_eq!(requests.len(), 2);
    assert_ne!(requests[0].request_id, requests[1].request_id);
    for r in requests {
        assert_eq!(r.namespace, "evals-cron");
        assert_eq!(r.identity, "worker");
        assert!(r.input.is_none());
        let options = serde_json::json!([
            r.workflow_id,
            r.workflow_type.unwrap().name,
            r.task_queue.unwrap().name,
            r.cron_schedule,
            r.workflow_id_reuse_policy,
            r.workflow_run_timeout.unwrap().seconds,
        ]);
        if let Ok(path) = std::env::var("GO_EXECUTION_OPTIONS") {
            let bytes = std::fs::read(path).unwrap();
            let expected: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
            assert_eq!(options, expected);
        }
        assert_eq!(options[0], "temporal-sys-executions-scanner");
        assert_eq!(options[5], 0);
    }
}

#[tokio::test(start_paused = true)]
async fn starts_until_the_workflow_runs() {
    let running = ServiceError::workflow_execution_already_started(
        "running",
        WorkflowExecutionAlreadyStartedFailure::default(),
    );
    let frontend = Frontend {
        errors: Mutex::new(vec![
            running.into(),
            Status::invalid_argument("even this"),
            Status::unavailable("no history"),
        ]),
        ..Default::default()
    };
    start_with_retry(&frontend, "ns", "me", &CancellationToken::new()).await;
    let requests = frontend.requests.into_inner().unwrap();
    assert_eq!(requests.len(), 3);
    assert_ne!(requests[0].request_id, requests[1].request_id);
    assert_eq!(requests[0].cron_schedule, "0 */12 * * *");
    assert_eq!(requests[0].workflow_run_timeout.unwrap().seconds, 432_000);
}

#[tokio::test(start_paused = true)]
async fn stops_starting() {
    let frontend = Frontend {
        errors: Mutex::new(vec![Status::unavailable("no history"); 1000]),
        ..Default::default()
    };
    let stop = CancellationToken::new();
    let cancel = async {
        tokio::time::sleep(std::time::Duration::from_secs(5)).await;
        stop.cancel();
    };
    tokio::join!(start_with_retry(&frontend, "ns", "me", &stop), cancel);
    let requests = frontend.requests.into_inner().unwrap().len();
    assert!((2..6).contains(&requests), "{requests}");
}

#[test]
fn only_scanner_workers_request_frequent_heartbeats() {
    let scanner = worker_config("ns", "scanner", &Collection::noop());
    assert_eq!(
        scanner.max_heartbeat_throttle_interval,
        std::time::Duration::from_secs(1)
    );
    assert_eq!(
        WorkerConfig::new("ns", "other", "worker").max_heartbeat_throttle_interval,
        std::time::Duration::from_secs(60)
    );
}
