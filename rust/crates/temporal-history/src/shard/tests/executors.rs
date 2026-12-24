//! Timers, external requests and deletion on a real shard and a store in memory.
use temporal_proto::temporal::api::command::v1::command::Attributes;
use temporal_proto::temporal::api::command::v1::{
    Command, CompleteWorkflowExecutionCommandAttributes, ScheduleActivityTaskCommandAttributes,
    SignalExternalWorkflowExecutionCommandAttributes,
};
use temporal_proto::temporal::api::common::v1::{ActivityType, WorkflowExecution, WorkflowType};
use temporal_proto::temporal::api::enums::v1::{EventType, TaskQueueKind, TimeoutType};
use temporal_proto::temporal::api::session::v1::activity_session_options::Placement;
use temporal_proto::temporal::api::session::v1::worker_session_options::Admission;
use temporal_proto::temporal::api::session::v1::{
    ActivitySessionOptions, MultiSessionOptions, SingleSessionOptions, WorkerSessionOptions,
};
use temporal_proto::temporal::api::taskqueue::v1::TaskQueue;
use temporal_proto::temporal::api::workflowservice::v1 as frontend;
use temporal_proto::temporal::server::api::historyservice::v1 as api;
use temporal_proto::temporal::server::api::token::v1::Task as Token;

use super::*;
use crate::engine::WorkflowApi;
use crate::queues::TaskError;
use crate::time::to_proto_duration;
use crate::workflow::cache::Cache;

struct Run {
    host: Host,
    api: WorkflowApi,
    /// The API only holds a weak reference.
    _shard: Arc<dyn ShardContext>,
    execution: WorkflowExecution,
}

fn seconds(count: i64) -> Option<prost_types::Duration> {
    Some(to_proto_duration(Duration::from_secs(count)))
}

impl Run {
    async fn start(change: impl FnOnce(&mut frontend::StartWorkflowExecutionRequest)) -> Self {
        let host = Host::new().await;
        let shard: Arc<dyn ShardContext> = host.shard().await;
        let client = temporal_dynamicconfig::StaticClient::default();
        let api = WorkflowApi::new(
            &shard,
            Cache::new(SHARD, 8, Duration::HOUR),
            Collection::new(Arc::new(client)),
            |_| Default::default(),
        );
        let mut start = frontend::StartWorkflowExecutionRequest {
            workflow_id: "wf".into(),
            request_id: "start".into(),
            task_queue: Some(TaskQueue {
                name: "task-queue".into(),
                kind: 1,
                ..Default::default()
            }),
            workflow_type: Some(WorkflowType {
                name: "type".into(),
            }),
            ..Default::default()
        };
        change(&mut start);
        let started = api
            .start_workflow_execution(api::StartWorkflowExecutionRequest {
                namespace_id: LOCAL_NS.into(),
                attempt: 1,
                start_request: Some(start),
                ..Default::default()
            })
            .await
            .unwrap();
        Self {
            host,
            api,
            _shard: shard,
            execution: WorkflowExecution {
                workflow_id: "wf".into(),
                run_id: started.run_id,
            },
        }
    }

    /// Finishes the first workflow task with one command.
    async fn complete_task(&self, attributes: Attributes) {
        let task = self.start_task(Default::default()).await.unwrap();
        self.complete_started(task, vec![attributes]).await;
    }

    /// Starts the last workflow task that was scheduled.
    async fn start_task(
        &self,
        worker: frontend::PollWorkflowTaskQueueRequest,
    ) -> crate::error::Result<api::RecordWorkflowTaskStartedResponse> {
        let mut transfers = self.host.store.tasks(Category::TRANSFER);
        transfers.retain(|task| matches!(task.kind, TaskKind::Workflow { .. }));
        let api = &self.api;
        let dispatch = api.prepare_workflow_transfer(transfers.last().unwrap()).await?;
        let dispatch = dispatch.unwrap();
        api.record_workflow_task_started(api::RecordWorkflowTaskStartedRequest {
            namespace_id: LOCAL_NS.into(),
            workflow_execution: Some(self.execution.clone()),
            scheduled_event_id: dispatch.scheduled_event_id,
            stamp: dispatch.stamp,
            request_id: "poll".into(),
            clock: dispatch.clock,
            poll_request: Some(frontend::PollWorkflowTaskQueueRequest {
                identity: "worker".into(),
                task_queue: dispatch.task_queue,
                ..worker
            }),
            ..Default::default()
        })
        .await
    }

    async fn complete_started(
        &self,
        task: api::RecordWorkflowTaskStartedResponse,
        commands: Vec<Attributes>,
    ) {
        self.try_complete(task, commands).await.unwrap();
    }

    async fn try_complete(
        &self,
        task: api::RecordWorkflowTaskStartedResponse,
        commands: Vec<Attributes>,
    ) -> crate::error::Result<()> {
        let api = &self.api;
        let commands = commands.into_iter().map(|attributes| Command {
            attributes: Some(attributes),
            ..Default::default()
        });
        let token = Token {
            namespace_id: LOCAL_NS.into(),
            workflow_id: "wf".into(),
            run_id: self.execution.run_id.clone(),
            scheduled_event_id: task.scheduled_event_id,
            started_event_id: task.started_event_id,
            attempt: task.attempt,
            version: task.version,
            clock: task.clock,
            ..Default::default()
        };
        let request = api::RespondWorkflowTaskCompletedRequest {
            namespace_id: LOCAL_NS.into(),
            complete_request: Some(frontend::RespondWorkflowTaskCompletedRequest {
                commands: commands.collect(),
                ..Default::default()
            }),
        };
        let completed = Box::pin(api.respond_workflow_task_completed(token, request));
        completed.await.map(drop)
    }

    fn task(&self, category: Category, matches: impl Fn(&TaskKind) -> bool) -> Task {
        let tasks = self.host.store.tasks(category);
        let found = tasks.iter().find(|task| matches(&task.kind)).cloned();
        found.unwrap_or_else(|| panic!("not in {tasks:?}"))
    }

    async fn events(&self) -> Vec<EventType> {
        let response = self
            .api
            .get_workflow_execution_history(api::GetWorkflowExecutionHistoryRequest {
                namespace_id: LOCAL_NS.into(),
                request: Some(frontend::GetWorkflowExecutionHistoryRequest {
                    execution: Some(self.execution.clone()),
                    maximum_page_size: 100,
                    ..Default::default()
                }),
            })
            .await
            .unwrap();
        let events = response.history.unwrap().events;
        events.iter().map(|event| event.event_type()).collect()
    }
}

fn signal(workflow_id: &str) -> Attributes {
    let execution = WorkflowExecution {
        workflow_id: workflow_id.into(),
        run_id: String::new(),
    };
    Attributes::SignalExternalWorkflowExecutionCommandAttributes(
        SignalExternalWorkflowExecutionCommandAttributes {
            execution: Some(execution),
            signal_name: "hello".into(),
            ..Default::default()
        },
    )
}

fn is_signal(kind: &TaskKind) -> bool {
    matches!(kind, TaskKind::SignalExecution { .. })
}

fn is_gone(result: crate::error::Result<()>) -> bool {
    result.is_err_and(|error| TaskError::from(error).is_not_found())
}

#[tokio::test(start_paused = true)]
async fn run_timeout_ends_the_run_once() {
    let run = Run::start(|start| start.workflow_run_timeout = seconds(10)).await;
    let is_timeout = |kind: &TaskKind| matches!(kind, TaskKind::WorkflowRunTimeout { .. });
    let task = run.task(Category::TIMER, is_timeout);
    Box::pin(run.api.time_out_run(&task)).await.unwrap();
    assert_eq!(
        run.events().await.last(),
        Some(&EventType::WorkflowExecutionTimedOut)
    );
    let writes = run.host.store.count("update");
    assert!(is_gone(Box::pin(run.api.time_out_run(&task)).await));
    assert_eq!(run.host.store.count("update"), writes);
}

#[tokio::test(start_paused = true)]
async fn execution_timeout_only_ends_its_own_chain() {
    let run = Run::start(|start| start.workflow_execution_timeout = seconds(10)).await;
    // Only later runs of a chain create this timer. The first one has a run timeout instead.
    let is_timeout = |kind: &TaskKind| matches!(kind, TaskKind::WorkflowRunTimeout { .. });
    let mut task = run.task(Category::TIMER, is_timeout);
    task.workflow_key.run_id.clear();
    task.kind = TaskKind::WorkflowExecutionTimeout {
        first_run_id: run.execution.run_id.clone(),
    };
    let mut other = task.clone();
    other.kind = TaskKind::WorkflowExecutionTimeout {
        first_run_id: "other".into(),
    };
    run.api.time_out_execution(&other).await.unwrap();
    assert_eq!(run.events().await.len(), 2);
    run.api.time_out_execution(&task).await.unwrap();
    assert_eq!(
        run.events().await.last(),
        Some(&EventType::WorkflowExecutionTimedOut)
    );
}

#[tokio::test(start_paused = true)]
async fn activity_timeout_wakes_the_workflow() {
    let run = Run::start(|_| {}).await;
    run.complete_task(Attributes::ScheduleActivityTaskCommandAttributes(
        ScheduleActivityTaskCommandAttributes {
            activity_id: "a".into(),
            activity_type: Some(ActivityType {
                name: "echo".into(),
            }),
            schedule_to_start_timeout: seconds(5),
            schedule_to_close_timeout: seconds(20),
            start_to_close_timeout: seconds(10),
            ..Default::default()
        },
    ))
    .await;
    let task = run.task(Category::TIMER, |kind| {
        matches!(
            kind,
            TaskKind::ActivityTimeout {
                timeout_type: TimeoutType::ScheduleToStart,
                ..
            }
        )
    });
    run.api.process_timer(&task).await.unwrap();
    let events = run.events().await;
    assert_eq!(
        events[events.len() - 2..],
        [
            EventType::ActivityTaskTimedOut,
            EventType::WorkflowTaskScheduled
        ]
    );
    // The timer comes again.
    run.api.process_timer(&task).await.unwrap();
    assert_eq!(run.events().await, events);
}

#[tokio::test(start_paused = true)]
async fn signal_waits_for_an_answer_of_the_target() {
    let run = Run::start(|_| {}).await;
    run.complete_task(signal("target")).await;
    let task = run.task(Category::TRANSFER, is_signal);
    let before = run.events().await;

    let transfer = run.api.prepare_signal_transfer(&task).await.unwrap();
    let transfer = transfer.unwrap();
    assert_eq!(transfer.request.namespace_id, LOCAL_NS);
    let source = transfer.request.external_workflow_execution.as_ref();
    assert_eq!(source, Some(&run.execution));
    let request_id = transfer.forget_request().request_id;
    assert!(!request_id.is_empty());

    let busy = Err(ServiceError::unavailable("busy"));
    let result = run.api.finish_signal(&task, &transfer, busy).await;
    assert!(result.is_err());
    assert_eq!(run.events().await, before);

    // The next attempt uses the same request ID, so that the target sees only one signal.
    let again = run.api.prepare_signal_transfer(&task).await.unwrap();
    let again = again.unwrap();
    assert_eq!(again.forget_request().request_id, request_id);
    let arrived = run.api.finish_signal(&task, &again, Ok(())).await.unwrap();
    assert!(arrived);
    let events = run.events().await;
    assert_eq!(
        events[before.len()..],
        [
            EventType::ExternalWorkflowExecutionSignaled,
            EventType::WorkflowTaskScheduled
        ]
    );
    let done = run.api.prepare_signal_transfer(&task).await.unwrap();
    assert!(done.is_none());
}

#[tokio::test(start_paused = true)]
async fn workflow_cannot_signal_itself() {
    let run = Run::start(|_| {}).await;
    run.complete_task(signal("wf")).await;
    let task = run.task(Category::TRANSFER, is_signal);
    let transfer = run.api.prepare_signal_transfer(&task).await.unwrap();
    assert!(transfer.is_none());
    let events = run.events().await;
    assert_eq!(
        events[events.len() - 2..],
        [
            EventType::SignalExternalWorkflowExecutionFailed,
            EventType::WorkflowTaskScheduled
        ]
    );
}

#[tokio::test(start_paused = true)]
async fn deletion_waits_for_the_close_task() {
    let run = Run::start(|_| {}).await;
    let complete = CompleteWorkflowExecutionCommandAttributes::default();
    run.complete_task(Attributes::CompleteWorkflowExecutionCommandAttributes(
        complete,
    ))
    .await;
    let close = run.task(Category::TRANSFER, |kind| {
        matches!(kind, TaskKind::CloseExecution { .. })
    });
    let mut delete = close.clone();
    delete.kind = TaskKind::DeleteExecution {
        archetype_id: 0,
        stage: Default::default(),
    };
    // The queue has not saved that the close task is done.
    let result = run.api.delete_execution(&delete, true).await;
    assert_eq!(result, Err(TaskError::DependencyNotCompleted));
    assert_eq!(run.host.store.count("delete_mutable_state"), 0);
    run.api.delete_execution(&delete, false).await.unwrap();
    run.task(Category::VISIBILITY, |kind| {
        matches!(
            kind,
            TaskKind::DeleteVisibility {
                is_retention_delete: false,
                ..
            }
        )
    });
}

#[tokio::test(start_paused = true)]
async fn retention_deletes_the_run() {
    let run = Run::start(|_| {}).await;
    let complete = CompleteWorkflowExecutionCommandAttributes::default();
    run.complete_task(Attributes::CompleteWorkflowExecutionCommandAttributes(
        complete,
    ))
    .await;
    let retention = run.task(Category::TIMER, |kind| {
        matches!(kind, TaskKind::DeleteHistoryEvent { .. })
    });
    run.api.delete_after_retention(&retention).await.unwrap();
    run.task(Category::VISIBILITY, |kind| {
        matches!(
            kind,
            TaskKind::DeleteVisibility {
                is_retention_delete: true,
                ..
            }
        )
    });
}

#[tokio::test(start_paused = true)]
async fn a_running_workflow_is_terminated_and_then_deleted() {
    let run = Run::start(|_| {}).await;
    let request = |closed_workflow_only| api::DeleteWorkflowExecutionRequest {
        namespace_id: LOCAL_NS.into(),
        workflow_execution: Some(run.execution.clone()),
        closed_workflow_only,
    };
    let before = run.events().await;
    let delete = run.api.delete_workflow_execution(request(true));
    delete.await.unwrap();
    assert_eq!(run.events().await, before);

    let delete = run.api.delete_workflow_execution(request(false));
    delete.await.unwrap();
    assert_eq!(
        run.events().await.last(),
        Some(&EventType::WorkflowExecutionTerminated)
    );
    run.task(Category::TRANSFER, |kind| {
        matches!(
            kind,
            TaskKind::CloseExecution {
                delete_after_close: true,
                ..
            }
        )
    });

    // Now it is closed, so it gets a task of its own.
    let delete = run.api.delete_workflow_execution(request(false));
    delete.await.unwrap();
    run.task(Category::TRANSFER, |kind| {
        matches!(kind, TaskKind::DeleteExecution { .. })
    });
}

fn session_worker(key: &str) -> frontend::PollWorkflowTaskQueueRequest {
    let admission = Admission::MultiSession(MultiSessionOptions {});
    frontend::PollWorkflowTaskQueueRequest {
        worker_instance_key: key.into(),
        session_options: Some(WorkerSessionOptions {
            admission: Some(admission),
        }),
        ..Default::default()
    }
}

fn session_activity() -> Attributes {
    Attributes::ScheduleActivityTaskCommandAttributes(
        ScheduleActivityTaskCommandAttributes {
            activity_id: "a".into(),
            activity_type: Some(ActivityType {
                name: "echo".into(),
            }),
            start_to_close_timeout: seconds(10),
            session_options: Some(ActivitySessionOptions {
                placement: Some(Placement::WorkflowSession(())),
            }),
            ..Default::default()
        },
    )
}

#[tokio::test(start_paused = true)]
async fn session_activities_follow_the_worker() {
    let run = Run::start(|_| {}).await;
    let task = run.start_task(session_worker("w1")).await.unwrap();
    run.complete_started(task, vec![session_activity()]).await;

    let is_activity = |task: &Task| matches!(task.kind, TaskKind::Activity { .. });
    let last_activity = || {
        let tasks = run.host.store.tasks(Category::TRANSFER);
        tasks.into_iter().rfind(is_activity).unwrap()
    };
    let first = last_activity();
    let request = run.api.prepare_activity_transfer(&first).await.unwrap();
    let request = request.unwrap();
    let sticky = |name: &str| {
        Some(TaskQueue {
            name: name.into(),
            kind: TaskQueueKind::Sticky as i32,
            normal_name: "task-queue".into(),
        })
    };
    assert_eq!(request.task_queue, sticky("w1"));
    let directive = request.session_directive.unwrap();
    assert!(!directive.is_exclusive_worker_assigned);

    // Another queue's worker went away: nothing changes.
    let unbind = async |queue: &str| {
        let execution = Some(run.execution.clone());
        let done = run.api.unbind_from_dead_worker(LOCAL_NS, execution, queue);
        done.await.unwrap();
    };
    unbind("w2").await;
    let again = run.api.prepare_activity_transfer(&first).await.unwrap();
    assert!(again.is_some());

    // Without the worker, the activity waits for a workflow task on another one.
    unbind("w1").await;
    let events = run.events().await;
    assert_eq!(events.last(), Some(&EventType::WorkflowTaskScheduled));
    let waiting = run.api.prepare_activity_transfer(&first).await.unwrap();
    assert!(waiting.is_none());
    let refused = run.start_task(Default::default()).await.unwrap_err();
    assert!(refused.to_string().contains("session activities are waiting"));
    assert_eq!(run.events().await, events);

    run.start_task(session_worker("w2")).await.unwrap();
    let request = run.api.prepare_activity_transfer(&last_activity()).await;
    assert_eq!(request.unwrap().unwrap().task_queue, sticky("w2"));
}

#[tokio::test(start_paused = true)]
async fn session_activities_need_a_bound_worker() {
    let run = Run::start(|_| {}).await;
    let task = run.start_task(Default::default()).await.unwrap();
    let refused = run.try_complete(task, vec![session_activity()]).await;
    let error = refused.unwrap_err().to_string();
    assert!(error.contains("it is not bound now"), "{error}");
}

#[tokio::test(start_paused = true)]
async fn a_single_session_worker_is_named_by_its_identity() {
    let run = Run::start(|_| {}).await;
    let mut worker = session_worker("w1");
    worker.session_options = Some(WorkerSessionOptions {
        admission: Some(Admission::SingleSession(SingleSessionOptions {
            stable_identity: "box".into(),
        })),
    });
    let task = run.start_task(worker).await.unwrap();
    run.complete_started(task, vec![session_activity()]).await;
    let transfer = run.task(Category::TRANSFER, |kind| {
        matches!(kind, TaskKind::Activity { .. })
    });
    let request = run.api.prepare_activity_transfer(&transfer).await.unwrap();
    let request = request.unwrap();
    assert_eq!(request.task_queue.unwrap().name, "box");
    let directive = request.session_directive.unwrap();
    assert!(directive.is_exclusive_worker_assigned);
}
