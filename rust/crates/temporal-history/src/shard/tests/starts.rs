//! What starts do when the workflow ID is in use, through the API of the engine and a real shard.

use temporal_proto::temporal::api::command::v1::CompleteWorkflowExecutionCommandAttributes;
use temporal_proto::temporal::api::command::v1::command::Attributes;
use temporal_proto::temporal::api::common::v1::WorkflowType;
use temporal_proto::temporal::api::enums::v1::{
    CommandType, EventType, WorkflowExecutionStatus as Status,
    WorkflowIdConflictPolicy as Conflict, WorkflowIdReusePolicy as Reuse,
};
use temporal_proto::temporal::api::history::v1::history_event::Attributes as EventAttributes;
use temporal_proto::temporal::api::workflow::v1::OnConflictOptions;
use temporal_proto::temporal::api::workflowservice::v1 as frontend;
use temporal_proto::temporal::server::api::historyservice::v1 as api;
use tonic::Code;

use super::workflow_tasks::{Run, command, message, queue, types};
use super::*;
use crate::error::Error;

fn start(request_id: &str, conflict: Conflict) -> frontend::StartWorkflowExecutionRequest {
    frontend::StartWorkflowExecutionRequest {
        workflow_id: "wf".into(),
        request_id: request_id.into(),
        task_queue: Some(queue()),
        workflow_type: Some(WorkflowType {
            name: "type".into(),
        }),
        workflow_id_reuse_policy: Reuse::AllowDuplicate as i32,
        workflow_id_conflict_policy: conflict as i32,
        ..Default::default()
    }
}

fn signal(
    request_id: &str,
    conflict: Conflict,
) -> frontend::SignalWithStartWorkflowExecutionRequest {
    let start = start(request_id, conflict);
    frontend::SignalWithStartWorkflowExecutionRequest {
        workflow_id: start.workflow_id,
        request_id: start.request_id,
        task_queue: start.task_queue,
        workflow_type: start.workflow_type,
        workflow_id_reuse_policy: start.workflow_id_reuse_policy,
        workflow_id_conflict_policy: start.workflow_id_conflict_policy,
        signal_name: "signal".into(),
        ..Default::default()
    }
}

impl Run {
    async fn start_again(
        &self,
        request: frontend::StartWorkflowExecutionRequest,
    ) -> Result<api::StartWorkflowExecutionResponse, Error> {
        let request = api::StartWorkflowExecutionRequest {
            namespace_id: LOCAL_NS.into(),
            attempt: 1,
            start_request: Some(request),
            ..Default::default()
        };
        Box::pin(self.api.start_workflow_execution(request)).await
    }

    async fn signal_with_start(
        &self,
        request: frontend::SignalWithStartWorkflowExecutionRequest,
    ) -> Result<api::SignalWithStartWorkflowExecutionResponse, Error> {
        let request = api::SignalWithStartWorkflowExecutionRequest {
            namespace_id: LOCAL_NS.into(),
            signal_with_start_request: Some(request),
        };
        Box::pin(self.api.signal_with_start_workflow_execution(request)).await
    }

    pub(super) async fn close(&mut self) {
        let (_, token) = self.poll().await;
        let attributes = Attributes::CompleteWorkflowExecutionCommandAttributes(
            CompleteWorkflowExecutionCommandAttributes::default(),
        );
        let complete = command(CommandType::CompleteWorkflowExecution, attributes);
        self.commands(&token, vec![complete]).await.unwrap();
    }

    pub(super) async fn types(&self) -> Vec<EventType> {
        types(&self.history().await)
    }
}

const STARTED: [EventType; 2] = [
    EventType::WorkflowExecutionStarted,
    EventType::WorkflowTaskScheduled,
];
const SIGNALED: [EventType; 3] = [
    EventType::WorkflowExecutionStarted,
    EventType::WorkflowExecutionSignaled,
    EventType::WorkflowTaskScheduled,
];

#[tokio::test(start_paused = true)]
async fn start_while_running() {
    let run = Run::start(None).await;
    let run_id = run.execution.run_id.clone();

    // The request that has created the run, whatever its policy.
    let again = run
        .start_again(start("start", Conflict::Fail))
        .await
        .unwrap();
    assert_eq!(again.run_id, run_id);
    assert_eq!(again.first_execution_run_id, run_id);
    assert!(again.started);

    let error = run
        .start_again(start("other", Conflict::Fail))
        .await
        .unwrap_err();
    let expected =
        format!("Workflow execution is already running. WorkflowId: wf, RunId: {run_id}.");
    assert_eq!(message(&error, Code::AlreadyExists), expected);

    let existing = start("other", Conflict::UseExisting);
    let used = run.start_again(existing.clone()).await.unwrap();
    assert_eq!(used.run_id, run_id);
    assert!(!used.started);
    assert_eq!(used.status, Status::Running as i32);
    assert_eq!(run.types().await, STARTED);

    let attach = frontend::StartWorkflowExecutionRequest {
        on_conflict_options: Some(OnConflictOptions {
            attach_request_id: true,
            ..Default::default()
        }),
        ..existing
    };
    // The second one finds its request ID.
    for _ in 0..2 {
        let used = run.start_again(attach.clone()).await.unwrap();
        assert_eq!(used.run_id, run_id);
        assert!(!used.started);
        let events = run.history().await;
        assert_eq!(events.len(), 3);
        let Some(EventAttributes::WorkflowExecutionOptionsUpdatedEventAttributes(options)) =
            &events[2].attributes
        else {
            panic!("{:?}", events[2])
        };
        assert_eq!(options.attached_request_id, "other");
    }
}

#[tokio::test(start_paused = true)]
async fn start_terminates_the_running_workflow() {
    let mut run = Run::start(None).await;
    let new = run
        .start_again(start("other", Conflict::TerminateExisting))
        .await
        .unwrap();
    assert!(new.started);
    assert_ne!(new.run_id, run.execution.run_id);
    assert_eq!(new.first_execution_run_id, new.run_id);
    let last = run.types().await.pop();
    assert_eq!(last, Some(EventType::WorkflowExecutionTerminated));
    run.execution.run_id = new.run_id;
    assert_eq!(run.types().await, STARTED);
    // The new run gets its workflow task.
    run.poll().await;
}

#[tokio::test(start_paused = true)]
async fn start_after_the_end() {
    let mut run = Run::start(None).await;
    run.close().await;
    let run_id = run.execution.run_id.clone();
    let request = |reuse: Reuse| frontend::StartWorkflowExecutionRequest {
        workflow_id_reuse_policy: reuse as i32,
        ..start("other", Conflict::Fail)
    };
    let prefix = format!("WorkflowId: wf, RunId: {run_id}. Workflow Id reuse policy:");
    let error = run.start_again(request(Reuse::RejectDuplicate)).await;
    assert_eq!(
        message(&error.unwrap_err(), Code::AlreadyExists),
        format!("Workflow execution already finished. {prefix} reject duplicate workflow Id.")
    );
    let error = run
        .start_again(request(Reuse::AllowDuplicateFailedOnly))
        .await;
    assert_eq!(
        message(&error.unwrap_err(), Code::AlreadyExists),
        format!(
            "Workflow execution already finished successfully. {prefix} \
             allow duplicate workflow Id if last run failed."
        )
    );
    let new = run
        .start_again(request(Reuse::AllowDuplicate))
        .await
        .unwrap();
    assert!(new.started);
    assert_ne!(new.run_id, run_id);
    run.execution.run_id = new.run_id;
    assert_eq!(run.types().await, STARTED);
}

#[tokio::test(start_paused = true)]
async fn signal_with_start_signals_the_running_workflow() {
    let run = Run::start(None).await;
    let run_id = run.execution.run_id.clone();
    // The second one is a repeated request.
    for _ in 0..2 {
        let signaled = run
            .signal_with_start(signal("other", Conflict::UseExisting))
            .await
            .unwrap();
        assert_eq!(signaled.run_id, run_id);
        assert_eq!(signaled.first_execution_run_id, run_id);
        assert!(!signaled.started);
        assert_eq!(
            run.types().await,
            [
                EventType::WorkflowExecutionStarted,
                EventType::WorkflowTaskScheduled,
                EventType::WorkflowExecutionSignaled,
            ]
        );
    }
}

#[tokio::test(start_paused = true)]
async fn signal_with_start_creates_a_run() {
    let mut run = Run::start(None).await;
    // No run has this workflow ID.
    let request = frontend::SignalWithStartWorkflowExecutionRequest {
        workflow_id: "new".into(),
        ..signal("create", Conflict::UseExisting)
    };
    let created = run.signal_with_start(request.clone()).await.unwrap();
    assert!(created.started);
    assert_eq!(created.first_execution_run_id, created.run_id);
    let again = run.signal_with_start(request).await.unwrap();
    assert_eq!(again.run_id, created.run_id);
    assert!(again.started);
    run.execution.workflow_id = "new".into();
    run.execution.run_id = created.run_id;
    assert_eq!(run.types().await, SIGNALED);

    // The run is closed.
    let mut run = Run::start(None).await;
    run.close().await;
    let reject = frontend::SignalWithStartWorkflowExecutionRequest {
        workflow_id_reuse_policy: Reuse::RejectDuplicate as i32,
        ..signal("other", Conflict::UseExisting)
    };
    let error = run.signal_with_start(reject).await.unwrap_err();
    message(&error, Code::AlreadyExists);
    let created = run
        .signal_with_start(signal("other", Conflict::UseExisting))
        .await
        .unwrap();
    assert!(created.started);
    assert_ne!(created.run_id, run.execution.run_id);
    run.execution.run_id = created.run_id;
    assert_eq!(run.types().await, SIGNALED);

    // The run is terminated.
    let created = run
        .signal_with_start(signal("third", Conflict::TerminateExisting))
        .await
        .unwrap();
    assert!(created.started);
    let last = run.types().await.pop();
    assert_eq!(last, Some(EventType::WorkflowExecutionTerminated));
    run.execution.run_id = created.run_id;
    assert_eq!(run.types().await, SIGNALED);
}
