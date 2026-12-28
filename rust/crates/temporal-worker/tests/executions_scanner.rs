use std::sync::Arc;

use async_trait::async_trait;
use prost::Message;
use temporal_proto::temporal::api::{
    command::v1::command::Attributes as Command,
    common::v1::{WorkflowExecution, WorkflowType},
    enums::v1::{EventType, RetryState},
    failure::v1::{ApplicationFailureInfo, Failure, failure::FailureInfo},
    history::v1::{history_event::Attributes as Event, *},
    taskqueue::v1::TaskQueue,
    workflowservice::v1::{PollWorkflowTaskQueueResponse, RespondWorkflowTaskCompletedRequest},
};
use temporal_worker::scanner::executions::{
    ACTIVITY, TASK_QUEUE, WORKFLOW_TYPE, register_workflow,
};
use temporal_workflow::{
    Completion, Heartbeat, HistoryPages, Registry, Responder, Run, WorkflowTask, replay,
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

fn first_task() -> (WorkflowTask, History, WorkflowExecution) {
    let workflow_type = WorkflowType {
        name: WORKFLOW_TYPE.into(),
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
                name: TASK_QUEUE.into(),
                ..Default::default()
            }),
            workflow_task_timeout: Some(prost_types::Duration {
                seconds: 10,
                nanos: 0,
            }),
            original_execution_run_id: "run".into(),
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
    let mut registry = Registry::new();
    register_workflow(&mut registry);
    let registry = Arc::new(registry);
    for name in ["success", "failure"] {
        let (mut task, mut h, execution) = first_task();
        let mut run = Run::new(registry.clone(), Default::default());
        let Some(Completion::Task(mut request)) = run.process(&mut task, &Offline).await.unwrap()
        else {
            panic!("missing schedule");
        };
        assert_eq!(request.commands.len(), 1);
        let Some(Command::ScheduleActivityTaskCommandAttributes(a)) =
            request.commands.pop().unwrap().attributes
        else {
            panic!("expected activity");
        };
        assert_eq!(a.activity_type.as_ref().unwrap().name, ACTIVITY);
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
                Event::ActivityTaskCompletedEventAttributes(ActivityTaskCompletedEventAttributes {
                    scheduled_event_id: 5,
                    started_event_id: 6,
                    ..Default::default()
                }),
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
        let Some(Completion::Task(mut reply)) = cold.process(&mut task, &Offline).await.unwrap()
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
            Command::CompleteWorkflowExecutionCommandAttributes(done) if name == "success" => {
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
            Command::FailWorkflowExecutionCommandAttributes(failed) if name == "failure" => {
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
            other => panic!("unexpected {other:?}"),
        }
        replay(registry.clone(), "fixture", execution, h.clone())
            .await
            .unwrap();
        if let Some(dir) = std::env::var_os("SCANNER_DIR") {
            std::fs::write(
                std::path::PathBuf::from(dir).join(format!("{name}.pb")),
                h.encode_to_vec(),
            )
            .unwrap();
        }
    }
}
