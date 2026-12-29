use std::sync::Arc;

use async_trait::async_trait;
use prost::Message;
use temporal_common::metrics::Handler;
use temporal_dynamicconfig::Collection;
use temporal_proto::temporal::api::{
    command::v1::command::Attributes as Command,
    common::v1::{WorkflowExecution, WorkflowType},
    enums::v1::{EventType, RetryState},
    failure::v1::{ApplicationFailureInfo, Failure, failure::FailureInfo},
    history::v1::{history_event::Attributes as Event, *},
    taskqueue::v1::TaskQueue,
    workflowservice::v1::{PollWorkflowTaskQueueResponse, RespondWorkflowTaskCompletedRequest},
};
use temporal_proto::temporal::server::api::historyservice::v1::history_service_server::HistoryService;
use temporal_rpc::client::{Connection, Options, Target};
use temporal_worker::scanner::family::{BuildIdInput, Scan};
use temporal_worker::{
    dlq::Dlq,
    global::{Global, Scanner},
    parent_close::Forwarding,
};
use temporal_workflow::{
    Completion, Heartbeat, HistoryPages, Responder, Run, WorkflowTask, replay,
};

struct Offline;

#[async_trait]
impl HistoryPages for Offline {
    fn has_next(&self) -> bool {
        false
    }
    async fn next(&mut self) -> Result<Vec<HistoryEvent>, String> {
        panic!("no pages")
    }
    async fn restart(&mut self) -> Result<(), String> {
        panic!("no restart")
    }
}

#[async_trait]
impl Responder for Offline {
    async fn heartbeat(&self, _: RespondWorkflowTaskCompletedRequest) -> Result<Heartbeat, String> {
        panic!("no server")
    }
}

fn append(history: &mut History, kind: EventType, attributes: Event) {
    history.events.push(HistoryEvent {
        event_id: history.events.len() as i64 + 1,
        event_type: kind as i32,
        event_time: Some(prost_types::Timestamp::from(std::time::SystemTime::now())),
        attributes: Some(attributes),
        ..Default::default()
    });
}

fn first_task(scan: Scan, custom: bool) -> (WorkflowTask, History, WorkflowExecution) {
    let workflow_type = WorkflowType {
        name: scan.workflow.into(),
    };
    let execution = WorkflowExecution {
        workflow_id: "fixture".into(),
        run_id: "run".into(),
    };
    let mut history = History::default();
    append(
        &mut history,
        EventType::WorkflowExecutionStarted,
        Event::WorkflowExecutionStartedEventAttributes(WorkflowExecutionStartedEventAttributes {
            workflow_type: Some(workflow_type.clone()),
            task_queue: Some(TaskQueue {
                name: scan.queue.into(),
                ..Default::default()
            }),
            workflow_task_timeout: Some(prost_types::Duration {
                seconds: 10,
                nanos: 0,
            }),
            original_execution_run_id: "run".into(),
            input: custom.then(|| {
                temporal_workflow::value::single(temporal_workflow::value::json(&BuildIdInput {
                    namespace_list_page_size: 7,
                    task_queue_list_page_size: 13,
                    ignore_retention_time: true,
                }))
            }),
            ..Default::default()
        }),
    );
    append(
        &mut history,
        EventType::WorkflowTaskScheduled,
        Event::WorkflowTaskScheduledEventAttributes(Default::default()),
    );
    append(
        &mut history,
        EventType::WorkflowTaskStarted,
        Event::WorkflowTaskStartedEventAttributes(WorkflowTaskStartedEventAttributes {
            scheduled_event_id: 2,
            ..Default::default()
        }),
    );
    let task = WorkflowTask {
        response: PollWorkflowTaskQueueResponse {
            workflow_type: Some(workflow_type),
            workflow_execution: Some(execution.clone()),
            started_event_id: 3,
            attempt: 1,
            history: Some(history.clone()),
            ..Default::default()
        },
        pages: Box::new(Offline),
    };
    (task, history, execution)
}

#[tokio::test]
async fn mocked_scavenger() {
    for (kind, custom) in KINDS
        .map(|kind| (kind, false))
        .into_iter()
        .chain([(Scanner::BuildId, true)])
    {
        let scan = kind.spec();
        let invariant = !matches!(kind, Scanner::Executions | Scanner::BuildId);
        let mut global = isolated("evals-scanner-replay").unwrap();
        global
            .bind_scanner(kind, |_, _| async {
                panic!("replay must never run an activity")
            })
            .unwrap();
        let (queue, registry) = global.bound_scanners().next().unwrap();
        assert_eq!(queue, scan.queue);
        let registry = Arc::new(registry);
        for name in ["success", "failure"] {
            let (mut task, mut h, execution) = first_task(scan, custom);
            let mut run = Run::new(registry.clone(), Default::default());
            let Some(Completion::Task(mut request)) =
                run.process(&mut task, &Offline).await.unwrap()
            else {
                panic!("missing schedule");
            };
            assert_eq!(request.commands.len(), 1);
            let Some(Command::ScheduleActivityTaskCommandAttributes(a)) =
                request.commands.pop().unwrap().attributes
            else {
                panic!("expected activity");
            };
            assert_eq!(a.activity_type.as_ref().unwrap().name, scan.activity);
            append(
                &mut h,
                EventType::WorkflowTaskCompleted,
                Event::WorkflowTaskCompletedEventAttributes(WorkflowTaskCompletedEventAttributes {
                    scheduled_event_id: 2,
                    started_event_id: 3,
                    ..Default::default()
                }),
            );
            append(
                &mut h,
                EventType::ActivityTaskScheduled,
                Event::ActivityTaskScheduledEventAttributes(ActivityTaskScheduledEventAttributes {
                    activity_id: a.activity_id,
                    activity_type: a.activity_type,
                    task_queue: a.task_queue,
                    input: a.input,
                    schedule_to_start_timeout: a.schedule_to_start_timeout,
                    schedule_to_close_timeout: a.schedule_to_close_timeout,
                    start_to_close_timeout: a.start_to_close_timeout,
                    heartbeat_timeout: a.heartbeat_timeout,
                    retry_policy: a.retry_policy,
                    workflow_task_completed_event_id: 4,
                    ..Default::default()
                }),
            );
            append(
                &mut h,
                EventType::ActivityTaskStarted,
                Event::ActivityTaskStartedEventAttributes(ActivityTaskStartedEventAttributes {
                    scheduled_event_id: 5,
                    attempt: 1,
                    ..Default::default()
                }),
            );
            if name == "success" {
                append(
                    &mut h,
                    EventType::ActivityTaskCompleted,
                    Event::ActivityTaskCompletedEventAttributes(
                        ActivityTaskCompletedEventAttributes {
                            scheduled_event_id: 5,
                            started_event_id: 6,
                            ..Default::default()
                        },
                    ),
                );
            } else {
                append(
                    &mut h,
                    EventType::ActivityTaskFailed,
                    Event::ActivityTaskFailedEventAttributes(ActivityTaskFailedEventAttributes {
                        scheduled_event_id: 5,
                        started_event_id: 6,
                        retry_state: RetryState::NonRetryableFailure as i32,
                        failure: Some(Failure {
                            message: "mock failure".into(),
                            failure_info: Some(FailureInfo::ApplicationFailureInfo(
                                ApplicationFailureInfo {
                                    r#type: "Mock".into(),
                                    non_retryable: true,
                                    ..Default::default()
                                },
                            )),
                            ..Default::default()
                        }),
                        ..Default::default()
                    }),
                );
            }
            append(
                &mut h,
                EventType::WorkflowTaskScheduled,
                Event::WorkflowTaskScheduledEventAttributes(Default::default()),
            );
            append(
                &mut h,
                EventType::WorkflowTaskStarted,
                Event::WorkflowTaskStartedEventAttributes(WorkflowTaskStartedEventAttributes {
                    scheduled_event_id: 8,
                    ..Default::default()
                }),
            );
            task.response.started_event_id = 9;
            task.response.previous_started_event_id = 3;
            task.response.history = Some(h.clone());
            let mut cold = Run::new(registry.clone(), Default::default());
            let Some(Completion::Task(mut reply)) =
                cold.process(&mut task, &Offline).await.unwrap()
            else {
                panic!("missing terminal command");
            };
            assert_eq!(reply.commands.len(), 1);
            append(
                &mut h,
                EventType::WorkflowTaskCompleted,
                Event::WorkflowTaskCompletedEventAttributes(WorkflowTaskCompletedEventAttributes {
                    scheduled_event_id: 8,
                    started_event_id: 9,
                    ..Default::default()
                }),
            );
            match reply.commands.pop().unwrap().attributes.unwrap() {
                Command::CompleteWorkflowExecutionCommandAttributes(done)
                    if !invariant && name == "success" =>
                {
                    assert!(done.result.is_none());
                    append(
                        &mut h,
                        EventType::WorkflowExecutionCompleted,
                        Event::WorkflowExecutionCompletedEventAttributes(
                            WorkflowExecutionCompletedEventAttributes {
                                workflow_task_completed_event_id: 10,
                                ..Default::default()
                            },
                        ),
                    );
                }
                Command::FailWorkflowExecutionCommandAttributes(failed)
                    if !invariant && name == "failure" =>
                {
                    assert!(failed.failure.is_some());
                    append(
                        &mut h,
                        EventType::WorkflowExecutionFailed,
                        Event::WorkflowExecutionFailedEventAttributes(
                            WorkflowExecutionFailedEventAttributes {
                                failure: failed.failure,
                                workflow_task_completed_event_id: 10,
                                ..Default::default()
                            },
                        ),
                    );
                }
                Command::ContinueAsNewWorkflowExecutionCommandAttributes(next) if invariant => {
                    assert_eq!(next.workflow_type.as_ref().unwrap().name, scan.workflow);
                    assert_eq!(next.task_queue.as_ref().unwrap().name, scan.queue);
                    assert!(next.input.is_none());
                    append(
                        &mut h,
                        EventType::WorkflowExecutionContinuedAsNew,
                        Event::WorkflowExecutionContinuedAsNewEventAttributes(
                            WorkflowExecutionContinuedAsNewEventAttributes {
                                workflow_type: next.workflow_type,
                                task_queue: next.task_queue,
                                workflow_task_completed_event_id: 10,
                                new_execution_run_id: "next".into(),
                                ..Default::default()
                            },
                        ),
                    );
                }
                other => panic!("unexpected {other:?}"),
            }
            replay(registry.clone(), "fixture", execution, h.clone())
                .await
                .unwrap();
            if let Some(dir) = std::env::var_os("SCANNER_DIR") {
                std::fs::write(
                    std::path::PathBuf::from(dir)
                        .join(format!("{}-{custom}-{name}.pb", scan.workflow)),
                    h.encode_to_vec(),
                )
                .unwrap();
            }
        }
    }
}

const KINDS: [Scanner; 5] = [
    Scanner::Executions,
    Scanner::BuildId,
    Scanner::OverdueNextAction,
    Scanner::StuckOpen,
    Scanner::UnknownState,
];

#[tonic::async_trait]
impl HistoryService for Offline {}

fn isolated(namespace: &str) -> Result<Global, String> {
    let config = Collection::noop();
    let frontend = temporal_workflow::worker::Frontend::new(
        Connection::new(Target::Host("127.0.0.1:1".into()), Options::default()).unwrap(),
    );
    Global::isolated(
        namespace.into(),
        "127.0.0.1:7239",
        frontend,
        config.clone(),
        Handler::noop(),
        Arc::new(Dlq {
            history: Arc::new(Offline),
            admin: Arc::new(|_| panic!("no admin")),
        }),
        Forwarding::new("fixture".into(), config, |_| panic!("no forwarding")),
    )
}

// Exercise the registered closures through the local dispatcher. No poller,
// real activity or backend is started. Workflow replay uses remote commands above.
#[tokio::test]
async fn paired_bindings() {
    assert!(isolated("temporal-system").is_err());
    let mut global = isolated("evals-scanner-bindings").unwrap();
    assert_eq!(global.bound_scanners().count(), 0);
    let calls = Arc::new(std::sync::Mutex::new(Vec::new()));
    for (i, kind) in KINDS.into_iter().enumerate() {
        let observed = calls.clone();
        global
            .bind_scanner(kind, move |ctx, input| {
                let observed = observed.clone();
                async move {
                    assert_eq!(ctx.info.activity_type, kind.spec().activity);
                    if kind == Scanner::BuildId {
                        let input = input.unwrap();
                        assert_eq!(
                            (
                                input.namespace_list_page_size,
                                input.task_queue_list_page_size,
                                input.ignore_retention_time
                            ),
                            (7, 13, true)
                        );
                    } else {
                        assert!(input.is_none());
                    }
                    observed.lock().unwrap().push(kind);
                    Ok(())
                }
            })
            .unwrap();
        assert!(
            global
                .bind_scanner(kind, |_, _| async { panic!("duplicate") })
                .is_err()
        );
        assert_eq!(global.bound_scanners().count(), i + 1);
    }
    for (queue, registry) in global.bound_scanners() {
        let kind = KINDS.into_iter().find(|k| k.spec().queue == queue).unwrap();
        for valid in [true, false] {
            let mut probe = registry.clone();
            probe.workflow("binding-probe", move |ctx, input| async move {
                let options = temporal_workflow::LocalActivityOptions {
                    start_to_close: temporal_workflow::Duration::from_secs(5),
                    ..Default::default()
                };
                ctx.execute_local_activity(
                    options,
                    kind.spec().activity,
                    input.unwrap_or_default().payloads,
                )
                .get()
                .await?;
                Ok(None)
            });
            let (mut task, _, _) = first_task(
                Scan {
                    workflow: "binding-probe",
                    ..kind.spec()
                },
                (kind == Scanner::BuildId) == valid,
            );
            let mut run = Run::new(Arc::new(probe), Default::default());
            let Some(Completion::Task(reply)) = run.process(&mut task, &Offline).await.unwrap()
            else {
                panic!("probe failed")
            };
            assert_eq!(reply.commands.len(), 2);
            assert!(matches!(
                reply.commands[0].attributes,
                Some(Command::RecordMarkerCommandAttributes(_))
            ));
            match &reply.commands[1].attributes {
                Some(Command::CompleteWorkflowExecutionCommandAttributes(_)) if valid => (),
                Some(Command::FailWorkflowExecutionCommandAttributes(_)) if !valid => (),
                other => panic!("unexpected binding result {other:?}"),
            }
            assert_eq!(
                calls.lock().unwrap().pop(),
                if valid { Some(kind) } else { None }
            );
            assert!(calls.lock().unwrap().is_empty());
        }
    }
}
