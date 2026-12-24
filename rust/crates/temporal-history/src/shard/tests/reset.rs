//! Resets of running, closed and older runs, through the API of the engine and a real shard.

use temporal_proto::temporal::api::command::v1::ContinueAsNewWorkflowExecutionCommandAttributes;
use temporal_proto::temporal::api::command::v1::command::Attributes;
use temporal_proto::temporal::api::common::v1::WorkflowType;
use temporal_proto::temporal::api::enums::v1::{
    CommandType, EventType, ResetReapplyExcludeType, WorkflowTaskFailedCause as Cause,
};
use temporal_proto::temporal::api::history::v1::history_event::Attributes as EventAttributes;
use temporal_proto::temporal::api::workflow::v1::{PostResetOperation, post_reset_operation};
use temporal_proto::temporal::api::workflowservice::v1 as frontend;
use temporal_proto::temporal::server::api::enums::v1::WorkflowExecutionState as State;
use temporal_proto::temporal::server::api::historyservice::v1 as api;
use tonic::Code;

use super::workflow_tasks::{Run, activity, command, message, queue};
use super::*;
use crate::error::Error;

use EventType::{
    WorkflowExecutionSignaled as Signaled, WorkflowExecutionStarted as Started,
    WorkflowTaskFailed as TaskFailed, WorkflowTaskScheduled as TaskScheduled,
    WorkflowTaskStarted as TaskStarted,
};

/// What a reset to the first workflow task leaves, without later events.
const RESET: [EventType; 5] = [
    Started,
    TaskScheduled,
    TaskStarted,
    TaskFailed,
    TaskScheduled,
];

impl Run {
    fn reset_request(&self, finish_event_id: i64) -> frontend::ResetWorkflowExecutionRequest {
        frontend::ResetWorkflowExecutionRequest {
            workflow_execution: Some(self.execution.clone()),
            reason: "test".into(),
            workflow_task_finish_event_id: finish_event_id,
            request_id: "reset".into(),
            ..Default::default()
        }
    }

    async fn reset(
        &self,
        request: frontend::ResetWorkflowExecutionRequest,
    ) -> Result<String, Error> {
        let request = api::ResetWorkflowExecutionRequest {
            namespace_id: LOCAL_NS.into(),
            reset_request: Some(request),
        };
        let response = Box::pin(self.api.reset_workflow_execution(request)).await?;
        Ok(response.run_id)
    }

    async fn signal(&self, name: &str) {
        let request = api::SignalWorkflowExecutionRequest {
            namespace_id: LOCAL_NS.into(),
            signal_request: Some(frontend::SignalWorkflowExecutionRequest {
                workflow_execution: Some(self.execution.clone()),
                signal_name: name.into(),
                request_id: name.into(),
                ..Default::default()
            }),
            ..Default::default()
        };
        Box::pin(self.api.signal_workflow_execution(request))
            .await
            .unwrap();
    }

    async fn signals(&self) -> Vec<String> {
        let names = self.history().await.into_iter().filter_map(|event| {
            let Some(EventAttributes::WorkflowExecutionSignaledEventAttributes(signal)) =
                event.attributes
            else {
                return None;
            };
            Some(signal.signal_name)
        });
        names.collect()
    }

    async fn stored_state(&self) -> pb::WorkflowMutableState {
        let described = self.describe(false, &self.execution.run_id).await.unwrap();
        described.database_mutable_state.unwrap()
    }

    async fn complete_empty_task(&mut self) {
        let (_, token) = self.poll().await;
        self.commands(&token, Vec::new()).await.unwrap();
    }
}

#[tokio::test(start_paused = true)]
async fn reset_the_running_run() {
    let mut run = Run::start(None).await;
    let base_run_id = run.execution.run_id.clone();
    run.complete_empty_task().await;
    run.signal("first").await;
    run.poll().await;
    // It waits for the end of the workflow task.
    run.signal("buffered").await;

    let request = run.reset_request(4);
    let run_id = run.reset(request.clone()).await.unwrap();
    assert_ne!(run_id, base_run_id);
    let last = run.types().await.pop();
    assert_eq!(last, Some(EventType::WorkflowExecutionTerminated));
    let base = run.stored_state().await;
    assert_eq!(base.execution_state.unwrap().state(), State::Completed);
    let info = base.execution_info.unwrap();
    assert_eq!(info.reset_run_id, run_id);
    assert!(info.workflow_was_reset);

    // A repeated request finds the new run.
    let current = frontend::ResetWorkflowExecutionRequest {
        workflow_execution: Some(
            temporal_proto::temporal::api::common::v1::WorkflowExecution {
                workflow_id: "wf".into(),
                run_id: String::new(),
            },
        ),
        ..request.clone()
    };
    for request in [request, current] {
        assert_eq!(run.reset(request).await.unwrap(), run_id);
    }

    run.execution.run_id = run_id.clone();
    let expected = [
        Started,
        TaskScheduled,
        TaskStarted,
        TaskFailed,
        Signaled,
        Signaled,
        TaskScheduled,
    ];
    assert_eq!(run.types().await, expected);
    assert_eq!(run.signals().await, ["first", "buffered"]);
    let events = run.history().await;
    let Some(EventAttributes::WorkflowTaskFailedEventAttributes(failed)) = &events[3].attributes
    else {
        panic!("{:?}", events[3])
    };
    assert_eq!(failed.cause(), Cause::ResetWorkflow);
    assert_eq!(failed.base_run_id, base_run_id);
    assert_eq!(failed.new_run_id, run_id);
    assert_eq!(failed.failure.as_ref().unwrap().message, "test");

    let state = run.stored_state().await;
    assert_eq!(state.execution_state.unwrap().create_request_id, "reset");
    let base = state.execution_info.unwrap().base_execution_info.unwrap();
    assert_eq!(base.run_id, base_run_id);
    assert_eq!(base.lowest_common_ancestor_event_id, 3);

    let (task, token) = run.poll().await;
    assert_eq!(task.attempt, 1);
    assert_eq!(task.history.unwrap().events.len(), 8);
    run.commands(&token, Vec::new()).await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn reset_before_the_task_was_started() {
    let mut run = Run::start(None).await;
    run.poll().await;
    run.execution.run_id = run.reset(run.reset_request(3)).await.unwrap();
    assert_eq!(run.types().await, RESET);
    run.close().await;
}

#[tokio::test(start_paused = true)]
async fn reset_closed_and_older_runs() {
    let mut run = Run::start(None).await;
    let first = run.execution.run_id.clone();
    run.complete_empty_task().await;
    run.signal("kept").await;
    run.close().await;

    let second = run.reset(run.reset_request(4)).await.unwrap();
    // The closed run did not change.
    let last = run.types().await.pop();
    assert_eq!(last, Some(EventType::WorkflowExecutionCompleted));
    run.execution.run_id = second.clone();
    assert_eq!(run.signals().await, ["kept"]);

    // Now another run is the current one.
    run.execution.run_id = first.clone();
    let request = frontend::ResetWorkflowExecutionRequest {
        request_id: "again".into(),
        reset_reapply_exclude_types: vec![ResetReapplyExcludeType::Signal as i32],
        ..run.reset_request(4)
    };
    let third = run.reset(request).await.unwrap();
    assert_eq!(run.host.store.count("conflict_resolve"), 1);
    let base = run.stored_state().await.execution_info.unwrap();
    assert_eq!(base.reset_run_id, third);
    run.execution.run_id = second;
    let last = run.types().await.pop();
    assert_eq!(last, Some(EventType::WorkflowExecutionTerminated));
    run.execution.run_id = third;
    assert_eq!(run.types().await, RESET);
    run.close().await;
}

#[tokio::test(start_paused = true)]
async fn reset_without_a_current_run() {
    let mut run = Run::start(None).await;
    run.close().await;
    {
        let mut rows = run.host.store.rows();
        let current = rows.snapshot.take();
        rows.previous_runs.extend(current);
    }
    run.execution.run_id = run.reset(run.reset_request(4)).await.unwrap();
    assert_eq!(run.types().await, RESET);
    run.close().await;
}

#[tokio::test(start_paused = true)]
async fn reset_reapplies_the_events_of_later_runs() {
    let mut run = Run::start(None).await;
    let first = run.execution.run_id.clone();
    let (_, token) = run.poll().await;
    let attributes = ContinueAsNewWorkflowExecutionCommandAttributes {
        workflow_type: Some(WorkflowType {
            name: "type".into(),
        }),
        task_queue: Some(queue()),
        ..Default::default()
    };
    let attributes = Attributes::ContinueAsNewWorkflowExecutionCommandAttributes(attributes);
    let next = command(CommandType::ContinueAsNewWorkflowExecution, attributes);
    run.commands(&token, vec![next]).await.unwrap();
    let last = run.history().await.pop().unwrap();
    let Some(EventAttributes::WorkflowExecutionContinuedAsNewEventAttributes(next)) =
        last.attributes
    else {
        panic!("{last:?}")
    };
    run.execution.run_id = next.new_execution_run_id;
    run.signal("later").await;
    run.execution.run_id = first;
    run.execution.run_id = run.reset(run.reset_request(4)).await.unwrap();
    assert_eq!(run.signals().await, ["later"]);
}

#[tokio::test(start_paused = true)]
async fn reset_keeps_activities_that_did_not_start() {
    let mut run = Run::start(None).await;
    let (_, token) = run.poll().await;
    run.commands(&token, vec![activity(None)]).await.unwrap();
    run.signal("wake").await;
    run.complete_empty_task().await;
    run.execution.run_id = run.reset(run.reset_request(9)).await.unwrap();
    let events = run.types().await;
    assert_eq!(events[8..], [TaskFailed, TaskScheduled]);
    let state = run.stored_state().await;
    let start_time = state.execution_state.unwrap().start_time;
    let activity = &state.activity_infos[&5];
    assert_eq!(activity.started_event_id, 0);
    assert_eq!(activity.scheduled_time, start_time);
    assert_eq!(activity.first_scheduled_time, start_time);
    run.close().await;
}

#[tokio::test(start_paused = true)]
async fn reject_resets() {
    let mut run = Run::start(None).await;
    let (_, token) = run.poll().await;
    run.commands(&token, vec![activity(None)]).await.unwrap();
    run.signal("wake").await;
    // 1: started, scheduled. 3: started. 4: completed, activity. 6: signaled, scheduled.
    for (finish_event_id, expected) in [
        (1, "Workflow task finish ID must be > 1"),
        (8, "Workflow task finish ID must be > 1"),
        (
            5,
            "StateRebuilder unable to Rebuild mutable state to event ID: 4",
        ),
        (6, "Can only reset workflow to event ID in range"),
    ] {
        let error = run.reset(run.reset_request(finish_event_id)).await;
        let error = error.unwrap_err();
        let error = message(&error, Code::InvalidArgument);
        assert!(error.starts_with(expected), "{finish_event_id}: {error}");
    }

    let operation = |variant| frontend::ResetWorkflowExecutionRequest {
        post_reset_operations: vec![PostResetOperation {
            variant: Some(variant),
        }],
        ..run.reset_request(4)
    };
    let signal = post_reset_operation::Variant::SignalWorkflow(Default::default());
    let error = run.reset(operation(signal)).await.unwrap_err();
    assert_eq!(
        message(&error, Code::InvalidArgument),
        "unsupported post reset operation: *workflow.PostResetOperation_SignalWorkflow_"
    );
    let mut invalid = run.reset_request(4);
    invalid.post_reset_operations = vec![
        priority_update("priority", 2),
        priority_update("unknown", 3),
    ];
    let error = run.reset(invalid).await.unwrap_err();
    assert!(message(&error, Code::InvalidArgument).contains("invalid path"));

    // The run goes on.
    assert_eq!(run.types().await.len(), 7);
    run.close().await;
}

fn priority_update(path: &str, priority_key: i32) -> PostResetOperation {
    use temporal_proto::temporal::api::common::v1::Priority;
    use temporal_proto::temporal::api::workflow::v1::WorkflowExecutionOptions;
    let update = post_reset_operation::UpdateWorkflowOptions {
        workflow_execution_options: Some(WorkflowExecutionOptions {
            priority: Some(Priority {
                priority_key,
                ..Default::default()
            }),
            ..Default::default()
        }),
        update_mask: Some(prost_types::FieldMask {
            paths: vec![path.into()],
        }),
    };
    PostResetOperation {
        variant: Some(post_reset_operation::Variant::UpdateWorkflowOptions(update)),
    }
}

#[tokio::test(start_paused = true)]
async fn reset_options_follow_reapplied_signals_and_precede_scheduling() {
    let mut run = Run::start(None).await;
    run.complete_empty_task().await;
    run.signal("before").await;
    let mut request = run.reset_request(4);
    request.post_reset_operations = vec![
        priority_update("priority", 2),
        priority_update("priority.priority_key", 2),
        priority_update("priority.priority_key", 3),
    ];
    run.execution.run_id = run.reset(request).await.unwrap();
    let updated = EventType::WorkflowExecutionOptionsUpdated;
    assert_eq!(
        run.types().await,
        [
            Started,
            TaskScheduled,
            TaskStarted,
            TaskFailed,
            Signaled,
            updated,
            updated,
            TaskScheduled
        ]
    );
    let info = run.stored_state().await.execution_info.unwrap();
    assert_eq!(info.priority.unwrap().priority_key, 3);
    run.close().await;
}

#[tokio::test(start_paused = true)]
async fn auto_reset_replays_the_first_bad_task_once() {
    let mut run = Run::start(None).await;
    let first = run.execution.run_id.clone();
    let (_, token) = run.poll().await;
    run.complete(
        &token,
        frontend::RespondWorkflowTaskCompletedRequest {
            binary_checksum: "bad-v1".into(),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    run.signal("before").await;
    run.complete_empty_task().await;

    *lock(&run.host.namespace_store.bad_binary) = Some("bad-v1".into());
    run.host
        .services
        .namespaces
        .refresh_by_id(LOCAL_NS)
        .await
        .unwrap();
    run.signal("after").await;
    let task = run
        .host
        .store
        .tasks(Category::TRANSFER)
        .into_iter()
        .find(|task| matches!(task.kind, TaskKind::ResetWorkflow { .. }))
        .expect("the next transaction must enqueue a reset");
    Box::pin(run.api.auto_reset(&task)).await.unwrap();
    let info = run.stored_state().await.execution_info.unwrap();
    assert!(info.workflow_was_reset);
    assert_ne!(info.reset_run_id, first);
    assert!(!info.reset_run_id.is_empty());
    // A redelivery after persistence must not fork a second replacement.
    Box::pin(run.api.auto_reset(&task)).await.unwrap();
    assert_eq!(
        run.stored_state()
            .await
            .execution_info
            .unwrap()
            .reset_run_id,
        info.reset_run_id
    );
    run.execution.run_id = info.reset_run_id;
    assert_eq!(run.signals().await, ["before", "after"]);
    let events = run.history().await;
    let Some(EventAttributes::WorkflowTaskFailedEventAttributes(failed)) = &events[3].attributes
    else {
        panic!("{:?}", events[3])
    };
    assert_eq!(failed.base_run_id, first);
    assert_eq!(failed.new_run_id, run.execution.run_id);
    assert_eq!(failed.failure.as_ref().unwrap().message, "quarantined");
}

#[tokio::test(start_paused = true)]
async fn auto_reset_uses_an_inherited_point_and_terminates_the_successor() {
    let mut run = Run::start(None).await;
    let first = run.execution.run_id.clone();
    let (_, token) = run.poll().await;
    let next = ContinueAsNewWorkflowExecutionCommandAttributes {
        workflow_type: Some(WorkflowType {
            name: "type".into(),
        }),
        task_queue: Some(queue()),
        ..Default::default()
    };
    let next = Attributes::ContinueAsNewWorkflowExecutionCommandAttributes(next);
    run.complete(
        &token,
        frontend::RespondWorkflowTaskCompletedRequest {
            binary_checksum: "bad-parent".into(),
            commands: vec![command(CommandType::ContinueAsNewWorkflowExecution, next)],
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let last = run.history().await.pop().unwrap();
    let Some(EventAttributes::WorkflowExecutionContinuedAsNewEventAttributes(next)) =
        last.attributes
    else {
        panic!("{last:?}")
    };
    run.execution.run_id = next.new_execution_run_id;
    *lock(&run.host.namespace_store.bad_binary) = Some("bad-parent".into());
    run.host
        .services
        .namespaces
        .refresh_by_id(LOCAL_NS)
        .await
        .unwrap();
    run.signal("successor").await;
    let task = run
        .host
        .store
        .tasks(Category::TRANSFER)
        .into_iter()
        .find(|task| matches!(task.kind, TaskKind::ResetWorkflow { .. }))
        .expect("inherited bad binary");
    assert_eq!(task.workflow_key.run_id, run.execution.run_id);
    Box::pin(run.api.auto_reset(&task)).await.unwrap();
    assert_eq!(run.host.store.count("conflict_resolve"), 1);
    assert_eq!(
        run.types().await.last(),
        Some(&EventType::WorkflowExecutionTerminated)
    );
    run.execution.run_id = first.clone();
    run.execution.run_id = run
        .stored_state()
        .await
        .execution_info
        .unwrap()
        .reset_run_id;
    assert_eq!(run.signals().await, ["successor"]);
    let info = run.stored_state().await.execution_info.unwrap();
    assert_eq!(info.base_execution_info.unwrap().run_id, first);
}
