//! Timers, external requests and deletion on a real shard and a store in memory.
use temporal_proto::temporal::api::command::v1::command::Attributes;
use temporal_proto::temporal::api::command::v1::{
    Command, CompleteWorkflowExecutionCommandAttributes, ScheduleActivityTaskCommandAttributes,
    SignalExternalWorkflowExecutionCommandAttributes,
};
use temporal_proto::temporal::api::common::v1::{ActivityType, WorkflowExecution, WorkflowType};
use temporal_proto::temporal::api::enums::v1::{
    CommandType, EventType, TaskQueueKind, TimeoutType,
};
use temporal_proto::temporal::api::session::v1::activity_session_options::Placement;
use temporal_proto::temporal::api::session::v1::worker_session_options::Admission;
use temporal_proto::temporal::api::session::v1::{
    ActivitySessionOptions, MultiSessionOptions, SingleSessionOptions, WorkerSessionOptions,
};
use temporal_proto::temporal::api::taskqueue::v1::TaskQueue;
use temporal_proto::temporal::api::workflowservice::v1 as frontend;
use temporal_proto::temporal::server::api::historyservice::v1 as api;
use temporal_proto::temporal::server::api::matchingservice::v1::{
    AddWorkflowTaskRequest, AddWorkflowTaskResponse, matching_service_server::MatchingService,
};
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

fn command_type(attributes: &Attributes) -> CommandType {
    match attributes {
        Attributes::ScheduleActivityTaskCommandAttributes(_) => CommandType::ScheduleActivityTask,
        Attributes::SignalExternalWorkflowExecutionCommandAttributes(_) => {
            CommandType::SignalExternalWorkflowExecution
        }
        Attributes::CompleteWorkflowExecutionCommandAttributes(_) => {
            CommandType::CompleteWorkflowExecution
        }
        other => panic!("no type for {other:?}"),
    }
}

impl Run {
    async fn start(change: impl FnOnce(&mut frontend::StartWorkflowExecutionRequest)) -> Self {
        Self::start_with(Host::new().await, Default::default(), change).await
    }

    async fn start_with(
        host: Host,
        settings: crate::workflow::mutable_state::Settings,
        change: impl FnOnce(&mut frontend::StartWorkflowExecutionRequest),
    ) -> Self {
        let shard: Arc<dyn ShardContext> = host.shard().await;
        let client = temporal_dynamicconfig::StaticClient::default();
        let api = WorkflowApi::new(
            &shard,
            Cache::new(SHARD, 8, Duration::HOUR),
            Collection::new(Arc::new(client)),
            move |_| settings.clone(),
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
        let dispatch = api
            .prepare_workflow_transfer(transfers.last().unwrap())
            .await?;
        self.poll(dispatch.unwrap(), worker).await
    }

    async fn poll(
        &self,
        dispatch: AddWorkflowTaskRequest,
        worker: frontend::PollWorkflowTaskQueueRequest,
    ) -> crate::error::Result<api::RecordWorkflowTaskStartedResponse> {
        self.api
            .record_workflow_task_started(api::RecordWorkflowTaskStartedRequest {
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
        let commands = commands.into_iter().map(|attributes| Command {
            command_type: command_type(&attributes) as i32,
            attributes: Some(attributes),
            ..Default::default()
        });
        let request = frontend::RespondWorkflowTaskCompletedRequest {
            commands: commands.collect(),
            ..Default::default()
        };
        self.respond(&task, request).await.map(drop)
    }

    async fn respond(
        &self,
        task: &api::RecordWorkflowTaskStartedResponse,
        request: frontend::RespondWorkflowTaskCompletedRequest,
    ) -> crate::error::Result<api::RespondWorkflowTaskCompletedResponse> {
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
            complete_request: Some(request),
        };
        Box::pin(self.api.respond_workflow_task_completed(token, request)).await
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
            task_queue: Some(super::workflow_tasks::queue()),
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
#[ignore = "requires disposable archival directory"]
async fn archive_task_guards_on_shard() {
    use temporal_config::{ARCHIVAL_ENABLED, ArchivalTarget, ArchiverProvider, FilestoreArchiver};
    use temporal_persistence::archival::HistoryProvider;
    use temporal_proto::temporal::api::enums::v1::ArchivalState;

    let root = std::path::PathBuf::from(std::env::var_os("ARCHIVE_DIR").unwrap());
    for visibility in [false, true] {
        let host = Host::with(FakeStore::new(), |services| {
            services.categories.add(Category::ARCHIVAL);
        })
        .await;
        let output = root.join(format!("shard-{visibility}"));
        let records = root.join("shard-visibility");
        *lock(&host.namespace_store.archival) = Some(pb::NamespaceConfig {
            history_archival_state: ArchivalState::Enabled.into(),
            history_archival_uri: format!("file://{}", output.display()),
            visibility_archival_state: ArchivalState::Enabled.into(),
            visibility_archival_uri: format!("file://{}", records.display()),
            ..Default::default()
        });
        let settings = crate::workflow::mutable_state::Settings {
            history_archival_configured: true,
            visibility_archival_configured: visibility,
            ..Default::default()
        };
        let mut run = Run::start_with(host, settings, |_| {}).await;
        let target = ArchivalTarget {
            state: ARCHIVAL_ENABLED.into(),
            provider: Some(ArchiverProvider {
                filestore: Some(FilestoreArchiver {
                    file_mode: "0600".into(),
                    dir_mode: "0700".into(),
                }),
                ..Default::default()
            }),
            ..Default::default()
        };
        let provider = HistoryProvider::register(&target).unwrap();
        run.api = run.api.with_history_provider(provider);
        let complete = CompleteWorkflowExecutionCommandAttributes::default();
        run.complete_task(Attributes::CompleteWorkflowExecutionCommandAttributes(
            complete,
        ))
        .await;
        let task = run.task(Category::ARCHIVAL, |kind| {
            matches!(kind, TaskKind::ArchiveExecution { .. })
        });
        let retention = || {
            run.host
                .store
                .tasks(Category::TIMER)
                .iter()
                .filter(|task| matches!(task.kind, TaskKind::DeleteHistoryEvent { .. }))
                .count()
        };
        assert_eq!(retention(), 0);
        std::fs::write(&output, b"blocked").unwrap();
        assert!(run.api.archive_execution(&task, None).await.is_err());
        assert_eq!(retention(), 0);
        std::fs::remove_file(&output).unwrap();
        run.host.store.rows().bump_record_on_history_read = !visibility;
        let error = run.api.archive_execution(&task, None).await.unwrap_err();
        assert_eq!(retention(), 0);
        assert_eq!(std::fs::read_dir(&output).unwrap().count(), 1);
        if visibility {
            assert!(error.to_string().contains("visibility archival"));
            let provider =
                temporal_persistence::archival::VisibilityProvider::register(&target).unwrap();
            run.api = run.api.with_visibility_provider(provider);
            std::fs::write(&records, b"blocked").unwrap();
            assert!(run.api.archive_execution(&task, None).await.is_err());
            assert_eq!(retention(), 0);
            std::fs::remove_file(&records).unwrap();
            run.host.store.rows().bump_record_on_history_read = true;
            let error = run.api.archive_execution(&task, None).await.unwrap_err();
            assert!(error.to_string().contains("closed run changed"));
            assert_eq!(retention(), 0);
            run.api.archive_execution(&task, None).await.unwrap();
            assert_eq!(retention(), 1);
            let directory = records.join(&task.workflow_key.namespace_id);
            assert_eq!(std::fs::read_dir(directory).unwrap().count(), 1);
        } else {
            assert!(error.to_string().contains("closed run changed"));
            run.api.archive_execution(&task, None).await.unwrap();
            assert_eq!(retention(), 1);
        }
        assert_eq!(run.host.store.count("delete_mutable_state"), 0);
    }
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
    Attributes::ScheduleActivityTaskCommandAttributes(ScheduleActivityTaskCommandAttributes {
        activity_id: "a".into(),
        activity_type: Some(ActivityType {
            name: "echo".into(),
        }),
        start_to_close_timeout: seconds(10),
        task_queue: Some(super::workflow_tasks::queue()),
        session_options: Some(ActivitySessionOptions {
            placement: Some(Placement::WorkflowSession(())),
        }),
        ..Default::default()
    })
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
    assert!(
        refused
            .to_string()
            .contains("session activities are waiting")
    );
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

/// Hands the workflow tasks to the test. No worker polls the sticky queue any more.
struct Matching(tokio::sync::mpsc::UnboundedSender<AddWorkflowTaskRequest>);

#[async_trait]
impl MatchingService for Matching {
    async fn add_workflow_task(
        &self,
        request: tonic::Request<AddWorkflowTaskRequest>,
    ) -> Result<tonic::Response<AddWorkflowTaskResponse>, tonic::Status> {
        let request = request.into_inner();
        let queue = request.task_queue.as_ref().unwrap();
        let is_sticky = queue.kind() == TaskQueueKind::Sticky;
        self.0.send(request).unwrap();
        if is_sticky {
            return Err(ServiceError::sticky_worker_unavailable().into());
        }
        Ok(tonic::Response::new(AddWorkflowTaskResponse::default()))
    }
}

fn update_request(run: &Run) -> api::UpdateWorkflowExecutionRequest {
    use temporal_proto::temporal::api::update::v1::{Input, Meta, Request};
    api::UpdateWorkflowExecutionRequest {
        namespace_id: LOCAL_NS.into(),
        request: Some(frontend::UpdateWorkflowExecutionRequest {
            workflow_execution: Some(run.execution.clone()),
            request: Some(Request {
                meta: Some(Meta {
                    update_id: "u".into(),
                    identity: "caller".into(),
                }),
                input: Some(Input {
                    name: "handler".into(),
                    ..Default::default()
                }),
                ..Default::default()
            }),
            ..Default::default()
        }),
    }
}

#[tokio::test(start_paused = true)]
async fn a_rejected_update_leaves_no_trace() {
    use temporal_proto::temporal::api::protocol::v1::Message;
    use temporal_proto::temporal::api::taskqueue::v1::StickyExecutionAttributes;
    use temporal_proto::temporal::api::update::v1::{Rejection, outcome::Value};

    let run = Run::start(|_| {}).await;
    let first = run.start_task(Default::default()).await.unwrap();
    let sticky = frontend::RespondWorkflowTaskCompletedRequest {
        sticky_attributes: Some(StickyExecutionAttributes {
            worker_task_queue: Some(TaskQueue {
                name: "sticky".into(),
                ..Default::default()
            }),
            schedule_to_start_timeout: seconds(5),
        }),
        ..Default::default()
    };
    run.respond(&first, sticky).await.unwrap();
    let events = run.events().await;
    let writes = run.host.store.count("update");

    let (sender, mut tasks) = tokio::sync::mpsc::unbounded_channel();
    let matching = Matching(sender);
    let update = update_request(&run);
    let worker = async {
        let refused = tasks.recv().await.unwrap();
        let dispatch = tasks.recv().await.unwrap();
        assert_eq!(refused.task_queue.as_ref().unwrap().name, "sticky");
        assert_eq!(dispatch.task_queue.as_ref().unwrap().name, "task-queue");
        assert_eq!(dispatch.scheduled_event_id, refused.scheduled_event_id);
        let task = run.poll(dispatch, Default::default()).await.unwrap();
        assert_eq!(task.next_event_id, 5);
        assert_eq!(task.started_event_id, 6);
        // The worker sees the events of the task, although nobody wrote them.
        assert_eq!(task.history.as_ref().unwrap().events.len(), 6);
        assert_eq!(task.messages.len(), 1);
        let rejection = Rejection {
            failure: Some(Default::default()),
            ..Default::default()
        };
        let message = Message {
            id: "answer".into(),
            protocol_instance_id: "u".into(),
            body: Some(prost_types::Any {
                type_url: "type.googleapis.com/temporal.api.update.v1.Rejection".into(),
                value: prost::Message::encode_to_vec(&rejection),
            }),
            ..Default::default()
        };
        let request = frontend::RespondWorkflowTaskCompletedRequest {
            messages: vec![message],
            ..Default::default()
        };
        run.respond(&task, request).await.unwrap()
    };
    // Takes `matching` along, so that the worker does not wait for a task after an error.
    let api = &run.api;
    let caller = async move {
        let client = crate::engine::Matching {
            client: &matching,
            deadline: None,
        };
        api.update_workflow_execution(update, client)
            .await
            .unwrap()
    };
    let (updated, answer) = tokio::join!(Box::pin(caller), Box::pin(worker));
    let outcome = updated.response.unwrap().outcome.unwrap();
    assert!(matches!(outcome.value, Some(Value::Failure(_))));
    assert_eq!(answer.reset_history_event_id, first.started_event_id);
    assert_eq!(run.events().await, events);
    assert_eq!(run.host.store.count("update"), writes);
}

#[tokio::test(start_paused = true)]
async fn an_update_leaves_a_dead_session_worker() {
    let run = Run::start(|_| {}).await;
    let first = run.start_task(session_worker("w1")).await.unwrap();
    run.complete_started(first, vec![]).await;
    let events = run.events().await;

    let (sender, mut tasks) = tokio::sync::mpsc::unbounded_channel();
    let matching = Matching(sender);
    let client = crate::engine::Matching {
        client: &matching,
        deadline: None,
    };
    let update = Box::pin(
        run.api
            .update_workflow_execution(update_request(&run), client),
    );
    let worker = async {
        let refused = tasks.recv().await.unwrap();
        assert_eq!(refused.task_queue.as_ref().unwrap().name, "w1");
        assert!(refused.session_directive.is_some());
        let dispatch = tasks.recv().await.unwrap();
        assert_eq!(dispatch.task_queue.as_ref().unwrap().name, "task-queue");
        assert!(dispatch.session_directive.is_none());
        // The end of the binding is written, and the workflow task with it.
        let written = run.events().await;
        assert_eq!(written[..events.len()], events);
        assert_eq!(written[events.len()..], [EventType::WorkflowTaskScheduled]);
        run.poll(dispatch, session_worker("w2")).await.unwrap()
    };
    tokio::select! {
        answer = update => panic!("nobody answered the update: {answer:?}"),
        task = Box::pin(worker) => assert_eq!(task.messages.len(), 1),
    }
}

#[tokio::test(start_paused = true)]
async fn auto_reset_without_a_bad_binary_leaves_the_current_run_alone() {
    let run = Run::start(|_| {}).await;
    let mut task = run.task(Category::TRANSFER, |kind| {
        matches!(kind, TaskKind::Workflow { .. })
    });
    // A local namespace ignores the version on the transfer.
    task.kind = TaskKind::ResetWorkflow { version: 37 };
    let before = run.events().await;
    run.api.auto_reset(&task).await.unwrap();
    assert_eq!(run.events().await, before);

    let complete = CompleteWorkflowExecutionCommandAttributes::default();
    run.complete_task(Attributes::CompleteWorkflowExecutionCommandAttributes(
        complete,
    ))
    .await;
    let closed = run.events().await;
    run.api.auto_reset(&task).await.unwrap();
    assert_eq!(run.events().await, closed);
}

#[tokio::test(start_paused = true)]
async fn activity_slots_survive_duplicate_start_and_release_retry() {
    use temporal_proto::temporal::server::api::enums::v1::LimiterType;
    use temporal_proto::temporal::server::api::taskqueue::v1::LimiterRef;

    let run = Run::start(|_| {}).await;
    run.complete_task(Attributes::ScheduleActivityTaskCommandAttributes(
        ScheduleActivityTaskCommandAttributes {
            activity_id: "a".into(),
            task_queue: Some(super::workflow_tasks::queue()),
            activity_type: Some(ActivityType {
                name: "echo".into(),
            }),
            schedule_to_close_timeout: seconds(20),
            start_to_close_timeout: seconds(10),
            ..Default::default()
        },
    ))
    .await;
    let task = run.task(Category::TRANSFER, |kind| {
        matches!(kind, TaskKind::Activity { .. })
    });
    let dispatch = run
        .api
        .prepare_activity_transfer(&task)
        .await
        .unwrap()
        .unwrap();
    let limiter = LimiterRef {
        limiter_type: LimiterType::Concurrency as i32,
        key: "capacity".into(),
        slot_id: "original".into(),
    };
    let mut start = api::RecordActivityTaskStartedRequest {
        namespace_id: LOCAL_NS.into(),
        workflow_execution: Some(run.execution.clone()),
        scheduled_event_id: dispatch.scheduled_event_id,
        stamp: dispatch.stamp,
        request_id: "poll".into(),
        poll_request: Some(frontend::PollActivityTaskQueueRequest {
            task_queue: dispatch.task_queue,
            identity: "worker".into(),
            ..Default::default()
        }),
        limiters: vec![limiter.clone()],
        ..Default::default()
    };
    run.api
        .record_activity_task_started(start.clone())
        .await
        .unwrap();
    start.limiters[0].slot_id = "duplicate".into();
    run.api.record_activity_task_started(start).await.unwrap();
    run.api
        .delete_workflow_execution(api::DeleteWorkflowExecutionRequest {
            namespace_id: LOCAL_NS.into(),
            workflow_execution: Some(run.execution.clone()),
            closed_workflow_only: false,
        })
        .await
        .unwrap();

    let releases: Vec<_> = run
        .host
        .store
        .tasks(Category::TRANSFER)
        .into_iter()
        .filter_map(|task| {
            if let TaskKind::ReleaseLimiter { limiters } = task.kind {
                Some(limiters)
            } else {
                None
            }
        })
        .collect();
    assert_eq!(releases, [vec![limiter]]);
    let requests = Mutex::new(Vec::new());
    let attempt = || {
        crate::queues::release_limiters(LOCAL_NS, &releases[0], |request| {
            let mut calls = lock(&requests);
            calls.push(request);
            std::future::ready(if calls.len() == 1 {
                Err(ServiceError::unavailable("lost reply"))
            } else {
                Ok(())
            })
        })
    };
    let error = attempt().await.unwrap_err();
    assert!(!error.ends_task() && !error.is_terminal());
    attempt().await.unwrap();
    let calls = lock(&requests);
    assert_eq!(calls.len(), 2);
    assert_eq!(calls[0], calls[1]);
    assert_eq!(calls[1].release_slots, ["original"]);
}
