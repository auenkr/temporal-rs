//! Replays a history to check that workflow code still fits it (`WorkflowReplayer` in the Go SDK).

use std::sync::Arc;

use async_trait::async_trait;
use temporal_proto::temporal::api::{
    common::v1::WorkflowExecution,
    enums::v1::{CommandType, EventType},
    history::v1::{History, HistoryEvent, history_event::Attributes},
    workflowservice::v1::{PollWorkflowTaskQueueResponse, RespondWorkflowTaskCompletedRequest},
};

use crate::{
    Completion, HistoryPages, Registry, Responder, Run, TaskError, WorkerOptions, WorkflowTask,
    task::Heartbeat,
};

struct NoServer;

#[async_trait]
impl HistoryPages for NoServer {
    fn has_next(&self) -> bool {
        false
    }

    async fn next(&mut self) -> Result<Vec<HistoryEvent>, String> {
        Err("a replay has all events at once".to_owned())
    }

    async fn restart(&mut self) -> Result<(), String> {
        Err("a replay has all events at once".to_owned())
    }
}

#[async_trait]
impl Responder for NoServer {
    async fn heartbeat(&self, _: RespondWorkflowTaskCompletedRequest) -> Result<Heartbeat, String> {
        Err("a replay has no server".to_owned())
    }
}

/// Fails if the workflow would not make the commands of the history.
pub async fn replay(
    registry: Arc<Registry>,
    namespace: &str,
    execution: WorkflowExecution,
    history: History,
) -> Result<(), TaskError> {
    let error = |message: &str| Err(TaskError::History(message.to_owned()));
    if history.events.len() < 3 {
        return error("at least 3 events expected in the history");
    }
    let Some(Attributes::WorkflowExecutionStartedEventAttributes(started)) =
        &history.events[0].attributes
    else {
        return error("first event is not WorkflowExecutionStarted");
    };
    let end = history
        .events
        .last()
        .map(HistoryEvent::event_type)
        .unwrap_or_default();
    let response = PollWorkflowTaskQueueResponse {
        attempt: 1,
        task_token: b"ReplayTaskToken"[..].into(),
        workflow_type: started.workflow_type.clone(),
        workflow_execution: Some(execution),
        history: Some(history),
        previous_started_event_id: i64::MAX,
        ..Default::default()
    };
    let options = WorkerOptions {
        namespace: namespace.to_owned(),
        identity: "replayID".to_owned(),
        supports_sdk_metadata: true,
        replay_only: true,
        ..Default::default()
    };
    let mut task = WorkflowTask {
        response,
        pages: Box::new(NoServer),
    };
    let mut run = Run::new(registry, Arc::new(options));
    let completion = run.process(&mut task, &NoServer).await?;
    let expected = match end {
        EventType::WorkflowExecutionCompleted => CommandType::CompleteWorkflowExecution,
        EventType::WorkflowExecutionContinuedAsNew => CommandType::ContinueAsNewWorkflowExecution,
        _ => return Ok(()),
    };
    match completion {
        Some(Completion::Task(request))
            if request
                .commands
                .iter()
                .any(|c| c.command_type == expected as i32) =>
        {
            Ok(())
        }
        _ => error("replay workflow doesn't return the same result as the last event"),
    }
}
