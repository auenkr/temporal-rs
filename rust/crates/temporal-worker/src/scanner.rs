//! The scanner that removes expired tasks and abandoned task queues (`service/worker/scanner`). See
//! `doc/memory/m9-scanner.md`.
//!
//! The workflow must have [`TASK_QUEUE`] for itself: a worker of that queue without the activity would
//! take tasks away from one that has it.

pub mod build_id;
pub mod executions;
pub mod family;
pub mod history;
pub mod taskqueue;

pub use taskqueue::register_activities;

use std::sync::Arc;

use temporal_common::{
    backoff::{Exponential, retry},
    error::{ErrorKind, ServiceError},
    headers::{CallerInfo, caller_type},
    timestamp::to_proto_duration,
};
use temporal_dynamicconfig::{Collection, keys};
use temporal_proto::temporal::api::{
    common::v1::{RetryPolicy, WorkflowType},
    enums::v1::{TaskQueueKind, WorkflowIdReusePolicy},
    taskqueue::v1::TaskQueue,
    workflowservice::v1::{
        StartWorkflowExecutionRequest, workflow_service_server::WorkflowService,
    },
};
use temporal_workflow::{ActivityOptions, Duration, Registry, worker::WorkerConfig};
use tokio_util::sync::CancellationToken;
use tonic::Request;
use uuid::Uuid;

pub const WORKFLOW_ID: &str = "temporal-sys-tq-scanner";
pub const WORKFLOW_TYPE: &str = "temporal-sys-tq-scanner-workflow";
pub const TASK_QUEUE: &str = "temporal-sys-tq-scanner-taskqueue-0";
pub const ACTIVITY: &str = "temporal-sys-tq-scanner-scvg-activity";
pub const CRON_SCHEDULE: &str = "0 */12 * * *";

const RUN_TIMEOUT: Duration = Duration::from_secs(5 * 24 * 3600);
/// Go's `infiniteDuration`.
const FOREVER: Duration = Duration::from_secs(20 * 365 * 24 * 3600);
const START_TIMEOUT: Duration = Duration::from_secs(5 * 60);

/// Whom the calls of the activity come from.
pub fn activity_caller() -> CallerInfo {
    CallerInfo::system(caller_type::BACKGROUND_HIGH)
}

/// Whether a server with an SQL default store runs the scanner. It is not for other stores.
pub fn is_enabled(config: &Arc<Collection>) -> bool {
    keys::TASK_QUEUE_SCANNER_ENABLED.get(config).get()
}

pub fn worker_config(namespace: &str, identity: &str, config: &Arc<Collection>) -> WorkerConfig {
    let mut worker = WorkerConfig::new(namespace, TASK_QUEUE, identity);
    // This dedicated queue has no worker control stream. A blocked delete can
    // only observe cancellation in a heartbeat response. Keep the five-minute
    // failure detector in workflow history independent of cancellation latency.
    worker.max_heartbeat_throttle_interval = taskqueue::HEARTBEAT_INTERVAL;
    let limits = [
        (
            &mut worker.concurrent_activities,
            &keys::WORKER_SCANNER_MAX_CONCURRENT_ACTIVITY_EXECUTION_SIZE,
        ),
        (
            &mut worker.concurrent_workflow_tasks,
            &keys::WORKER_SCANNER_MAX_CONCURRENT_WORKFLOW_TASK_EXECUTION_SIZE,
        ),
        (
            &mut worker.activity_pollers,
            &keys::WORKER_SCANNER_MAX_CONCURRENT_ACTIVITY_TASK_POLLERS,
        ),
        (
            &mut worker.workflow_pollers,
            &keys::WORKER_SCANNER_MAX_CONCURRENT_WORKFLOW_TASK_POLLERS,
        ),
    ];
    for (limit, key) in limits {
        // Zero is the default of the SDK.
        match usize::try_from(key.get(config).get()) {
            Ok(0) | Err(_) => {}
            Ok(value) => *limit = value,
        }
    }
    worker
}

pub fn register_workflow(registry: &mut Registry) {
    register_scan(registry, WORKFLOW_TYPE, ACTIVITY);
}

fn register_scan(registry: &mut Registry, workflow: &'static str, activity: &'static str) {
    registry.workflow(workflow, move |context, _| async move {
        let options = ActivityOptions {
            schedule_to_start: Duration::from_secs(5 * 60),
            start_to_close: FOREVER,
            heartbeat: Duration::from_secs(5 * 60),
            retry_policy: Some(RetryPolicy {
                initial_interval: Some(to_proto_duration(Duration::from_secs(10))),
                backoff_coefficient: 1.7,
                maximum_interval: Some(to_proto_duration(Duration::from_secs(5 * 60))),
                ..Default::default()
            }),
            ..Default::default()
        };
        context
            .execute_activity(options, activity, [])
            .get()
            .await?;
        Ok(None)
    });
}

/// What the client of Go's scanner sends.
pub fn start_request(namespace: &str, identity: &str) -> StartWorkflowExecutionRequest {
    StartWorkflowExecutionRequest {
        namespace: namespace.to_owned(),
        workflow_id: WORKFLOW_ID.to_owned(),
        workflow_type: Some(WorkflowType {
            name: WORKFLOW_TYPE.to_owned(),
        }),
        task_queue: Some(TaskQueue {
            name: TASK_QUEUE.to_owned(),
            kind: TaskQueueKind::Normal as i32,
            ..Default::default()
        }),
        workflow_execution_timeout: Some(Default::default()),
        workflow_run_timeout: Some(to_proto_duration(RUN_TIMEOUT)),
        workflow_task_timeout: Some(Default::default()),
        identity: identity.to_owned(),
        request_id: Uuid::new_v4().to_string(),
        workflow_id_reuse_policy: WorkflowIdReusePolicy::AllowDuplicate as i32,
        cron_schedule: CRON_SCHEDULE.to_owned(),
        header: Some(Default::default()),
        ..Default::default()
    }
}

/// Starts the workflow unless it runs already, however long it takes. Returns early if `stop` is
/// cancelled.
pub async fn start_with_retry(
    frontend: &dyn WorkflowService,
    namespace: &str,
    identity: &str,
    stop: &CancellationToken,
) {
    start_queue(frontend, namespace, identity, stop, start_request).await;
}

pub(crate) fn history_request(namespace: &str, identity: &str) -> StartWorkflowExecutionRequest {
    let mut request = start_request(namespace, identity);
    request.workflow_id = history::WORKFLOW_ID.into();
    request.workflow_type = Some(WorkflowType {
        name: history::WORKFLOW_TYPE.into(),
    });
    request.task_queue.as_mut().unwrap().name = history::TASK_QUEUE.into();
    request.workflow_run_timeout = Some(Default::default());
    request
}

pub(crate) fn executions_request(namespace: &str, identity: &str) -> StartWorkflowExecutionRequest {
    let mut request = start_request(namespace, identity);
    request.workflow_id = executions::WORKFLOW_ID.into();
    request.workflow_type = Some(WorkflowType {
        name: executions::WORKFLOW_TYPE.into(),
    });
    request.task_queue.as_mut().unwrap().name = executions::TASK_QUEUE.into();
    request.workflow_run_timeout = Some(Default::default());
    request
}

pub(crate) type StartRequest = fn(&str, &str) -> StartWorkflowExecutionRequest;
pub(crate) async fn start_queue(
    frontend: &dyn WorkflowService,
    namespace: &str,
    identity: &str,
    stop: &CancellationToken,
    make: StartRequest,
) {
    let policy = Exponential::new(Duration::SECOND)
        .maximum(Duration::MINUTE)
        .expiration(Duration::ZERO);
    let start = retry(
        policy,
        |_: &ServiceError| true,
        None,
        || start(frontend, make(namespace, identity)),
    );
    tokio::select! {
        biased;
        () = stop.cancelled() => {}
        _ = start => {}
    }
}

async fn start(
    frontend: &dyn WorkflowService,
    start: StartWorkflowExecutionRequest,
) -> Result<(), ServiceError> {
    let workflow_type = start
        .workflow_type
        .as_ref()
        .map(|t| t.name.clone())
        .unwrap_or_default();
    let mut request = Request::new(start);
    request.set_timeout(START_TIMEOUT.to_std());
    let response = tokio::time::timeout(
        START_TIMEOUT.to_std(),
        frontend.start_workflow_execution(request),
    )
    .await;
    let error = match response {
        Ok(Ok(_)) => {
            tracing::info!(
                %workflow_type,
                "workflow successfully started"
            );
            return Ok(());
        }
        Ok(Err(status)) => ServiceError::from(status),
        Err(_) => ServiceError::deadline_exceeded("context deadline exceeded"),
    };
    if matches!(error.kind(), ErrorKind::WorkflowExecutionAlreadyStarted(_)) {
        return Ok(());
    }
    tracing::error!(%workflow_type, %error, "error starting workflow");
    Err(error)
}

#[cfg(test)]
mod tests;
