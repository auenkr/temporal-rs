use super::*;
use temporal_proto::temporal::api::{command::v1::Command as RawCommand, common::v1::Payloads};
use temporal_worker::delete_namespace::{executions, guarded::*};

fn task(name: &str, id: &str, input: Option<Payloads>) -> WorkflowTask {
    let (mut task, _, _) = first_task(&Value::Null);
    let response = &mut task.response;
    response.workflow_execution.as_mut().unwrap().workflow_id = id.into();
    response.workflow_type.as_mut().unwrap().name = name.into();
    let first = &mut response.history.as_mut().unwrap().events[0];
    let Some(Event::WorkflowExecutionStartedEventAttributes(start)) = &mut first.attributes else {
        panic!()
    };
    start.workflow_type = response.workflow_type.clone();
    start.input = input;
    task
}

async fn turn(run: &mut Run, task: &mut WorkflowTask) -> Vec<RawCommand> {
    let Some(Completion::Task(response)) = run.process(task, &Offline).await.unwrap() else {
        panic!("missing response")
    };
    response.commands
}

fn dispatch(commands: Vec<RawCommand>, expected: &str) -> WorkflowTask {
    let mut child = None;
    for cmd in commands {
        match cmd.attributes.unwrap() {
            Command::RecordMarkerCommandAttributes(_)
            | Command::UpsertWorkflowSearchAttributesCommandAttributes(_) => {}
            Command::StartChildWorkflowExecutionCommandAttributes(c) => {
                assert!(child.is_none());
                // The pinned Go-compatible runtime populates the legacy namespace field.
                #[allow(deprecated)]
                let target = c.namespace;
                assert_eq!(target, EVAL_NAMESPACE);
                let name = c.workflow_type.unwrap().name;
                assert_eq!(name, expected);
                assert_eq!(c.workflow_id, format!("{name}/fixture-deleted-abcde"));
                child = Some(task(&name, &c.workflow_id, c.input));
            }
            other => panic!("unexpected command: {other:?}"),
        }
    }
    child.unwrap()
}

fn fire_timer(task: &mut WorkflowTask, commands: Vec<RawCommand>) {
    let mut history = History::default();
    event!(&mut history,WorkflowTaskCompleted,WorkflowTaskCompletedEventAttributes,scheduled_event_id:2,started_event_id:3);
    let mut fired = false;
    for cmd in commands {
        match cmd.attributes.unwrap() {
            Command::RecordMarkerCommandAttributes(m) => {
                event!(&mut history,MarkerRecorded,MarkerRecordedEventAttributes,marker_name:m.marker_name,details:m.details,failure:m.failure,workflow_task_completed_event_id:4)
            }
            Command::UpsertWorkflowSearchAttributesCommandAttributes(a) => {
                full_event!(&mut history,UpsertWorkflowSearchAttributes,UpsertWorkflowSearchAttributesEventAttributes,search_attributes:a.search_attributes,workflow_task_completed_event_id:4)
            }
            Command::StartTimerCommandAttributes(a) => {
                assert!(!fired);
                assert_eq!(a.start_to_fire_timeout.unwrap().seconds, 5);
                let id = history.events.len() as i64 + 4;
                full_event!(&mut history,TimerStarted,TimerStartedEventAttributes,timer_id:a.timer_id.clone(),start_to_fire_timeout:a.start_to_fire_timeout,workflow_task_completed_event_id:4);
                full_event!(&mut history,TimerFired,TimerFiredEventAttributes,timer_id:a.timer_id,started_event_id:id);
                fired = true;
            }
            other => panic!("unexpected command: {other:?}"),
        }
    }
    assert!(fired);
    let scheduled = history.events.len() as i64 + 4;
    event!(
        &mut history,
        WorkflowTaskScheduled,
        WorkflowTaskScheduledEventAttributes,
    );
    event!(&mut history,WorkflowTaskStarted,WorkflowTaskStartedEventAttributes,scheduled_event_id:scheduled);
    for e in &mut history.events {
        e.event_id += 3;
    }
    task.response.history = Some(history);
    task.response.previous_started_event_id = 3;
    task.response.started_event_id = scheduled + 1;
}

#[tokio::test]
async fn guarded_family() {
    let calls = Arc::new(Mutex::new(Vec::new()));
    let mocks = || MockProviders {
        execution_count: 5,
        calls: calls.clone(),
    };
    for namespace in ["", "default", "temporal-system", "other"] {
        assert!(OfflineFamily::register(namespace, Some(mocks())).is_err());
    }
    assert!(OfflineFamily::register(EVAL_NAMESPACE, None).is_err());
    let family = OfflineFamily::register(EVAL_NAMESPACE, Some(mocks())).unwrap();
    assert!(calls.lock().unwrap().is_empty());
    if let Some(path) = std::env::var_os("FAMILY_REFERENCE") {
        let reference: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
        let mut locals = LOCAL_ACTIVITIES;
        locals.sort();
        assert_eq!(reference, json!([WORKFLOWS, locals]));
    }
    for name in WORKFLOWS {
        let input = value::single(value::json(
            &json!({"Namespace":"other","NamespaceID":"other"}),
        ));
        let commands = turn(&mut family.new_run(), &mut task(name, "bad", Some(input))).await;
        assert_eq!(commands.len(), 1);
        assert!(matches!(
            commands[0].attributes,
            Some(Command::FailWorkflowExecutionCommandAttributes(_))
        ));
    }
    assert!(calls.lock().unwrap().is_empty());
    let input = value::single(value::json(&json!({"Namespace":"fixture"})));
    let mut parent = task(PARENT, "parent", Some(input));
    let mut reclaim_task = dispatch(
        turn(&mut family.new_run(), &mut parent).await,
        RECLAIM_WORKFLOW,
    );
    let mut reclaim_run = family.new_run();
    let initial = turn(&mut reclaim_run, &mut reclaim_task).await;
    fire_timer(&mut reclaim_task, initial);
    let mut executions_task = dispatch(
        turn(&mut reclaim_run, &mut reclaim_task).await,
        reclaim::DELETE_EXECUTIONS,
    );
    let commands = turn(&mut family.new_run(), &mut executions_task).await;
    let mut scheduled = 0;
    for command in commands {
        match command.attributes.unwrap() {
            Command::ScheduleActivityTaskCommandAttributes(a) => {
                assert_eq!(a.activity_type.unwrap().name, executions::DELETE_PAGE);
                assert_eq!(
                    a.task_queue.unwrap().name,
                    "temporal-sys-delete-namespace-activity-tq"
                );
                let input: Value = value::from_json(value::first(a.input.as_ref())).unwrap();
                assert_eq!(input["NamespaceID"], "abcde123");
                assert_eq!(input["Namespace"], "fixture-deleted-abcde");
                assert_eq!(input["ListPageSize"], 1000);
                scheduled += 1;
            }
            Command::RecordMarkerCommandAttributes(_) => {}
            other => panic!("unexpected command: {other:?}"),
        }
    }
    assert_eq!(scheduled, 1);
    let mut expected = LOCAL_ACTIVITIES[..7].to_vec();
    expected.extend([
        "CountExecutionsAdvVisibilityActivity",
        executions::NEXT_PAGE,
    ]);
    assert_eq!(*calls.lock().unwrap(), expected);
    println!("offline family {WORKFLOWS:?} mock calls {expected:?}, one unsent page command");
}
