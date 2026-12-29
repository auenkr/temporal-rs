use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use prost::Message;
use temporal_common::error::ServiceError;
use temporal_persistence::Stored;
use temporal_persistence::manager::metadata::Namespace;
use temporal_proto::temporal::api::{
    command::v1::command::Attributes as Command,
    common::v1::{WorkflowExecution, WorkflowType},
    enums::v1::EventType,
    history::v1::{history_event::Attributes as Event, *},
    taskqueue::v1::TaskQueue,
    workflowservice::v1::{PollWorkflowTaskQueueResponse, RespondWorkflowTaskCompletedRequest},
};
use temporal_proto::temporal::server::api::persistence::v1::{NamespaceDetail, NamespaceInfo};
use temporal_worker::delete_namespace::{workflow::mark_and_rename, *};
use temporal_workflow::{
    Completion, Error, Heartbeat, HistoryPages, Registry, Responder, Run, WorkflowTask, replay,
    value,
};

struct Fixture {
    case: &'static str,
    trace: Mutex<Vec<Vec<String>>>,
}

impl Fixture {
    fn record(&self, fields: &[&str]) {
        self.trace
            .lock()
            .unwrap()
            .push(fields.iter().map(|s| s.to_string()).collect());
    }

    fn fail_at(&self, step: &str) -> Result<(), ServiceError> {
        if self.case == step {
            return Err(ServiceError::unavailable(step));
        }
        Ok(())
    }
}

#[async_trait]
impl DeletionMetadata for Fixture {
    async fn table_version(&self) -> Result<i64, ServiceError> {
        Ok(91)
    }

    async fn read_namespace(&self, name: &str) -> Result<Namespace, ServiceError> {
        self.record(&["lookup", name]);
        Ok(Namespace {
            detail: Stored::new(NamespaceDetail {
                info: Some(NamespaceInfo {
                    name: name.into(),
                    id: "abcde123".into(),
                    ..Default::default()
                }),
                ..Default::default()
            }),
            is_global: false,
            notification_version: 7,
        })
    }

    async fn write_namespace(&self, row: &Namespace) -> Result<(), ServiceError> {
        self.record(&["update", &row.detail.info.as_ref().unwrap().name]);
        self.fail_at("mark")
    }
}

#[async_trait]
impl NameLookup for Fixture {
    async fn lookup(&self, name: &str) -> Result<(), ServiceError> {
        self.record(&["lookup", name]);
        self.fail_at("name")?;
        if self.case == "collision" && name == "test-deleted-abcde" {
            return Ok(());
        }
        Err(ServiceError::namespace_not_found(name))
    }
}

#[async_trait]
impl NamespaceRenamer for Fixture {
    async fn rename(&self, previous: &str, new: &str) -> Result<(), ServiceError> {
        self.record(&["write", previous, new]);
        self.fail_at("rename")
    }
}

fn registry(fixture: Option<Arc<Fixture>>) -> Arc<Registry> {
    let mut registry = Registry::new();
    registry.workflow("ValidatedSequence", |ctx, _| async move {
        let result = mark_and_rename(&ctx, "abcde123", "test").await?;
        Ok(Some(value::single(value::json(&result))))
    });
    if let Some(fixture) = fixture {
        for (activity, label) in [
            (MARK_NAMESPACE_DELETED, "mark"),
            (GENERATE_DELETED_NAMESPACE_NAME, "name"),
            (RENAME_NAMESPACE, "rename"),
        ] {
            let f = fixture.clone();
            registry.activity(activity, move |_, input| {
                let f = f.clone();
                async move {
                    let args: Vec<String> = input
                        .unwrap()
                        .payloads
                        .iter()
                        .map(|p| value::from_json(Some(p)).unwrap())
                        .collect();
                    let mut call = vec![label];
                    call.extend(args.iter().map(String::as_str));
                    f.record(&call);
                    let terminal =
                        |e: ServiceError| Error::application(e.to_string(), "fixture", true);
                    match label {
                        "mark" => mark_namespace_deleted(&*f, &args[0])
                            .await
                            .map_err(terminal)?,
                        "name" => {
                            let new = generate_deleted_namespace_name(&*f, &args[0], &args[1])
                                .await
                                .map_err(|e| Error::application(e.to_string(), "fixture", true))?;
                            return Ok(Some(value::single(value::json(&new))));
                        }
                        _ => rename_namespace(&*f, None, &args[0], &args[1], &args[2])
                            .await
                            .map_err(terminal)?,
                    }
                    Ok(None)
                }
            });
        }
    }
    Arc::new(registry)
}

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
        name: "ValidatedSequence".into(),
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
                name: "fixture".into(),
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
async fn compare_and_replay() {
    let directory = std::env::var_os("SEQUENCE_DIR").map(std::path::PathBuf::from);
    for case in ["ok", "collision", "mark", "name", "rename"] {
        let fixture = Arc::new(Fixture {
            case,
            trace: Mutex::default(),
        });
        let (mut task, mut history, execution) = first_task();
        let mut run = Run::new(registry(Some(fixture.clone())), Default::default());
        let Some(Completion::Task(request)) = run.process(&mut task, &Offline).await.unwrap()
        else {
            panic!("missing workflow task completion");
        };
        append(
            &mut history,
            EventType::WorkflowTaskCompleted,
            Event::WorkflowTaskCompletedEventAttributes(WorkflowTaskCompletedEventAttributes {
                scheduled_event_id: 2,
                started_event_id: 3,
                ..Default::default()
            }),
        );
        let success = matches!(case, "ok" | "collision");
        let expected = match case {
            "mark" => 1,
            "name" => 2,
            _ => 3,
        };
        assert_eq!(request.commands.len(), expected + 1);
        for command in request.commands {
            match command.attributes.unwrap() {
                Command::RecordMarkerCommandAttributes(marker) => append(
                    &mut history,
                    EventType::MarkerRecorded,
                    Event::MarkerRecordedEventAttributes(MarkerRecordedEventAttributes {
                        marker_name: marker.marker_name,
                        details: marker.details,
                        failure: marker.failure,
                        workflow_task_completed_event_id: 4,
                        ..Default::default()
                    }),
                ),
                Command::CompleteWorkflowExecutionCommandAttributes(done) if success => {
                    let result: workflow::DeleteNamespaceResult =
                        value::from_json(value::first(done.result.as_ref())).unwrap();
                    fixture.record(&[
                        "result",
                        &result.deleted_namespace_id,
                        &result.deleted_namespace,
                    ]);
                    append(
                        &mut history,
                        EventType::WorkflowExecutionCompleted,
                        Event::WorkflowExecutionCompletedEventAttributes(
                            WorkflowExecutionCompletedEventAttributes {
                                result: done.result,
                                workflow_task_completed_event_id: 4,
                                ..Default::default()
                            },
                        ),
                    );
                }
                Command::FailWorkflowExecutionCommandAttributes(failed) if !success => {
                    fixture.record(&["failed"]);
                    append(
                        &mut history,
                        EventType::WorkflowExecutionFailed,
                        Event::WorkflowExecutionFailedEventAttributes(
                            WorkflowExecutionFailedEventAttributes {
                                failure: failed.failure,
                                workflow_task_completed_event_id: 4,
                                ..Default::default()
                            },
                        ),
                    );
                }
                other => panic!("unexpected command {other:?}"),
            }
        }
        let calls = fixture.trace.lock().unwrap().clone();
        let activities: Vec<_> = calls
            .iter()
            .map(|row| row[0].as_str())
            .filter(|label| matches!(*label, "mark" | "name" | "rename"))
            .collect();
        assert_eq!(activities, &["mark", "name", "rename"][..expected]);
        let last = calls.last().unwrap();
        if success {
            let name = if case == "collision" {
                "test-deleted-abcde1"
            } else {
                "test-deleted-abcde"
            };
            assert_eq!(last, &["result", "abcde123", name]);
        } else {
            assert_eq!(last, &["failed"]);
        }
        let trace = serde_json::to_vec(&calls).unwrap();
        println!("{case} {}", String::from_utf8_lossy(&trace));
        if let Some(dir) = &directory {
            assert_eq!(
                trace,
                std::fs::read(dir.join(format!("{case}.json"))).unwrap()
            );
            std::fs::write(dir.join(format!("{case}.pb")), history.encode_to_vec()).unwrap();
        }
        // No activity implementations on replay. All outcomes must come from markers.
        replay(registry(None), "fixture", execution, history)
            .await
            .unwrap();
    }
}

#[path = "delete_namespace_sequence/visibility.rs"]
mod visibility;

#[path = "delete_namespace_sequence/interval.rs"]
mod interval;

#[path = "delete_namespace_sequence/validation.rs"]
mod validation_cases;

#[path = "delete_namespace_sequence/protected.rs"]
mod protected;

#[path = "delete_namespace_sequence/nexus.rs"]
mod nexus;

#[path = "delete_namespace_sequence/sql_lookup.rs"]
mod sql_lookup;

#[path = "delete_namespace_sequence/parent.rs"]
mod parent_cases;
