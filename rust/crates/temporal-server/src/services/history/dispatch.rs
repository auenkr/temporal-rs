//! Hands tasks to Matching, and what follows if the worker of a sticky queue is gone.
use temporal_client::MatchingClient;
use temporal_common::error::{ErrorKind, ServiceError};
use temporal_history::engine::WorkflowApi;
use temporal_history::queues::TaskError;
use temporal_proto::temporal::api::enums::v1::TaskQueueKind;
use temporal_proto::temporal::api::taskqueue::v1::TaskQueue;
use temporal_proto::temporal::server::api::matchingservice::v1::{
    AddActivityTaskRequest, AddWorkflowTaskRequest,
};

/// The answer to a request that did not fail because of a missing sticky worker.
fn is_sent<T>(answer: Result<T, tonic::Status>) -> Result<bool, TaskError> {
    match answer.map_err(ServiceError::from) {
        Ok(_) => Ok(true),
        Err(error) if matches!(error.kind(), ErrorKind::StickyWorkerUnavailable) => Ok(false),
        Err(error) => Err(error.into()),
    }
}

fn normal(queue: TaskQueue) -> TaskQueue {
    TaskQueue {
        name: queue.normal_name,
        kind: TaskQueueKind::Normal as i32,
        ..Default::default()
    }
}

pub(super) async fn workflow_task(
    api: &WorkflowApi,
    matching: &dyn MatchingClient,
    mut request: AddWorkflowTaskRequest,
) -> Result<(), TaskError> {
    let answer = matching.add_workflow_task(tonic::Request::new(request.clone()));
    if is_sent(answer.await)? {
        return Ok(());
    }
    let queue = request.task_queue.take().unwrap_or_default();
    if request.session_directive.is_some() {
        api.unbind_from_dead_worker(&request.namespace_id, request.execution, &queue.name)
            .await?;
        return Ok(());
    }
    // The timeout stays that of the sticky queue: its timer runs already, and resets the sticky
    // queue if no other worker takes the task.
    request.task_queue = Some(normal(queue));
    matching
        .add_workflow_task(tonic::Request::new(request))
        .await
        .map_err(ServiceError::from)?;
    Ok(())
}

pub(super) async fn activity_task(
    api: &WorkflowApi,
    matching: &dyn MatchingClient,
    mut request: AddActivityTaskRequest,
) -> Result<(), TaskError> {
    let answer = matching.add_activity_task(tonic::Request::new(request.clone()));
    if is_sent(answer.await)? {
        return Ok(());
    }
    let queue = request.task_queue.take().unwrap_or_default();
    match request.session_directive.take() {
        // Go drops the task too: the task queue became versioned, which sessions do not support.
        Some(session) if session.is_exclusive_worker_assigned => {}
        Some(_) => {
            api.unbind_from_dead_worker(&request.namespace_id, request.execution, &queue.name)
                .await?;
        }
        None => {
            request.task_queue = Some(normal(queue));
            matching
                .add_activity_task(tonic::Request::new(request))
                .await
                .map_err(ServiceError::from)?;
        }
    }
    Ok(())
}
