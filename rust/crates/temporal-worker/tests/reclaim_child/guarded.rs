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
    let capture = std::env::var_os("FAMILY_TASKS").map(std::path::PathBuf::from);
    let request = task.response.clone();
    let Some(Completion::Task(response)) = run.process(task, &Offline).await.unwrap() else {
        panic!("missing response")
    };
    if let Some(dir) = capture {
        use std::sync::atomic::{AtomicUsize, Ordering};
        static TURN: AtomicUsize = AtomicUsize::new(0);
        let index = TURN.fetch_add(1, Ordering::Relaxed);
        std::fs::write(dir.join(format!("{index}.task")), request.encode_to_vec()).unwrap();
        std::fs::write(dir.join(format!("{index}.reply")), response.encode_to_vec()).unwrap();
    }
    response.commands
}

fn dispatch(commands: &[RawCommand], expected: &str) -> WorkflowTask {
    let mut child = None;
    for cmd in commands {
        match cmd.attributes.clone().unwrap() {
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
    let mut traces = Vec::new();
    for (errors, blocked) in [(0, false), (1, false), (1, true)] {
        calls.lock().unwrap().clear();
        traces.push(terminal(&family, errors, blocked).await);
        let mut expected = LOCAL_ACTIVITIES[..7].to_vec();
        expected.push("CountExecutionsAdvVisibilityActivity");
        expected.push(executions::NEXT_PAGE);
        if !blocked {
            expected.push("DeleteNamespaceActivity");
        }
        assert_eq!(*calls.lock().unwrap(), expected);
    }
    println!("offline terminal traces {traces:?}");
    if let Some(path) = std::env::var_os("FAMILY_TERMINAL") {
        std::fs::write(path, serde_json::to_vec(&traces).unwrap()).unwrap();
    }
}

fn decoded(input: &Option<Payloads>) -> Value {
    value::from_json(value::first(input.as_ref())).unwrap()
}

fn started_input(task: &WorkflowTask) -> Value {
    let event = &task.response.history.as_ref().unwrap().events[0];
    let Some(Event::WorkflowExecutionStartedEventAttributes(start)) = &event.attributes else {
        panic!()
    };
    decoded(&start.input)
}

fn result(commands: Vec<RawCommand>) -> Option<Payloads> {
    let mut result = None;
    for command in commands {
        match command.attributes.unwrap() {
            Command::RecordMarkerCommandAttributes(m) => assert!(m.failure.is_none()),
            Command::CompleteWorkflowExecutionCommandAttributes(c) => {
                assert!(result.is_none());
                result = Some(c.result.unwrap());
            }
            other => panic!("unexpected terminal command {other:?}"),
        }
    }
    Some(result.unwrap())
}

enum Reply<'a> {
    ChildStarted(&'a WorkflowTask),
    ChildCompleted(&'a WorkflowTask, Option<Payloads>),
    Activity(Result<Option<Payloads>, temporal_workflow::Error>),
}

// Server-free events for the actual commands emitted by the previous turn.
fn advance(task: &mut WorkflowTask, commands: Vec<RawCommand>, reply: Reply<'_>) {
    let previous = task.response.started_event_id;
    let completed = previous + 1;
    let mut history = History::default();
    event!(&mut history,WorkflowTaskCompleted,WorkflowTaskCompletedEventAttributes,scheduled_event_id:previous-1,started_event_id:previous);
    let mut pending = None;
    for command in commands {
        let id = completed + history.events.len() as i64;
        match command.attributes.unwrap() {
            Command::RecordMarkerCommandAttributes(m) => {
                assert!(m.failure.is_none());
                event!(&mut history,MarkerRecorded,MarkerRecordedEventAttributes,marker_name:m.marker_name,details:m.details,workflow_task_completed_event_id:completed);
            }
            Command::UpsertWorkflowSearchAttributesCommandAttributes(a) => {
                full_event!(&mut history,UpsertWorkflowSearchAttributes,UpsertWorkflowSearchAttributesEventAttributes,search_attributes:a.search_attributes,workflow_task_completed_event_id:completed)
            }
            Command::StartChildWorkflowExecutionCommandAttributes(c) => {
                assert!(pending.replace(id).is_none());
                assert!(!matches!(reply, Reply::Activity(_)));
                event!(&mut history,StartChildWorkflowExecutionInitiated,StartChildWorkflowExecutionInitiatedEventAttributes,workflow_id:c.workflow_id,workflow_type:c.workflow_type,input:c.input,task_queue:c.task_queue,retry_policy:c.retry_policy,parent_close_policy:c.parent_close_policy,workflow_task_completed_event_id:completed);
            }
            Command::ScheduleActivityTaskCommandAttributes(a) => {
                assert!(pending.replace(id).is_none());
                assert!(matches!(reply, Reply::Activity(_)));
                event!(&mut history,ActivityTaskScheduled,ActivityTaskScheduledEventAttributes,activity_id:a.activity_id,activity_type:a.activity_type,input:a.input,task_queue:a.task_queue,retry_policy:a.retry_policy,workflow_task_completed_event_id:completed);
            }
            other => panic!("unexpected command {other:?}"),
        }
    }
    let id = pending.unwrap();
    let started = completed + history.events.len() as i64;
    match reply {
        Reply::Activity(outcome) => {
            event!(&mut history,ActivityTaskStarted,ActivityTaskStartedEventAttributes,scheduled_event_id:id);
            match outcome {
                Ok(payload) => {
                    event!(&mut history,ActivityTaskCompleted,ActivityTaskCompletedEventAttributes,scheduled_event_id:id,started_event_id:started,result:payload);
                }
                Err(error) => {
                    event!(&mut history,ActivityTaskFailed,ActivityTaskFailedEventAttributes,scheduled_event_id:id,started_event_id:started,failure:Some(error.into()));
                }
            }
        }
        Reply::ChildStarted(child) | Reply::ChildCompleted(child, _) => {
            let execution = child.response.workflow_execution.clone();
            let kind = child.response.workflow_type.clone();
            event!(&mut history,ChildWorkflowExecutionStarted,ChildWorkflowExecutionStartedEventAttributes,initiated_event_id:id,workflow_execution:execution.clone(),workflow_type:kind.clone());
            if let Reply::ChildCompleted(_, payload) = reply {
                event!(&mut history,ChildWorkflowExecutionCompleted,ChildWorkflowExecutionCompletedEventAttributes,initiated_event_id:id,started_event_id:started,workflow_execution:execution,workflow_type:kind,result:payload);
            }
        }
    }
    let scheduled = completed + history.events.len() as i64;
    event!(
        &mut history,
        WorkflowTaskScheduled,
        WorkflowTaskScheduledEventAttributes,
    );
    event!(&mut history,WorkflowTaskStarted,WorkflowTaskStartedEventAttributes,scheduled_event_id:scheduled);
    for e in &mut history.events {
        e.event_id += previous;
    }
    task.response.history = Some(history);
    task.response.previous_started_event_id = previous;
    task.response.started_event_id = scheduled + 1;
}

async fn terminal(family: &OfflineFamily, errors: i64, blocked: bool) -> Value {
    let input = value::single(value::json(&json!({"Namespace":"fixture"})));
    let mut parent = task(PARENT, "parent", Some(input));
    let mut parent_run = family.new_run();
    let start = turn(&mut parent_run, &mut parent).await;
    let mut reclaim_task = dispatch(&start, RECLAIM_WORKFLOW);
    let reclaim_input = started_input(&reclaim_task);
    advance(&mut parent, start, Reply::ChildStarted(&reclaim_task));
    let parent_result = decoded(&result(turn(&mut parent_run, &mut parent).await));
    assert_eq!(
        parent_result,
        json!({"DeletedNamespaceID":"abcde123","DeletedNamespace":"fixture-deleted-abcde"})
    );
    let mut reclaim_run = family.new_run();
    let initial = turn(&mut reclaim_run, &mut reclaim_task).await;
    fire_timer(&mut reclaim_task, initial);
    let start = turn(&mut reclaim_run, &mut reclaim_task).await;
    let mut executions_task = dispatch(&start, reclaim::DELETE_EXECUTIONS);
    let executions_input = started_input(&executions_task);
    let mut executions_run = family.new_run();
    let commands = turn(&mut executions_run, &mut executions_task).await;
    let mut page = Value::Null;
    let mut scheduled = 0;
    for command in &commands {
        match command.attributes.clone().unwrap() {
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
                assert_eq!(input["RPS"], 100);
                assert!(input["NextPageToken"].is_null());
                page = input;
                scheduled += 1;
            }
            Command::RecordMarkerCommandAttributes(_) => {}
            other => panic!("unexpected command: {other:?}"),
        }
    }
    assert_eq!(scheduled, 1);
    let page_result = json!({"SuccessCount":5-errors,"ErrorCount":errors});
    advance(
        &mut executions_task,
        commands,
        Reply::Activity(Ok(Some(value::single(value::json(&page_result))))),
    );
    let child = result(turn(&mut executions_run, &mut executions_task).await);
    let child_result = decoded(&child);
    assert_eq!(child_result, page_result);
    advance(
        &mut reclaim_task,
        start,
        Reply::ChildCompleted(&executions_task, child),
    );
    let ensure = turn(&mut reclaim_run, &mut reclaim_task).await;
    assert_eq!(ensure.len(), 1);
    let Some(Command::ScheduleActivityTaskCommandAttributes(a)) = &ensure[0].attributes else {
        panic!()
    };
    assert_eq!(
        a.activity_type.as_ref().unwrap().name,
        "EnsureNoExecutionsAdvVisibilityActivity"
    );
    assert_eq!(
        a.task_queue.as_ref().unwrap().name,
        "temporal-sys-delete-namespace-activity-tq"
    );
    let args: Vec<Value> = a
        .input
        .as_ref()
        .unwrap()
        .payloads
        .iter()
        .map(|p| value::from_json(Some(p)).unwrap())
        .collect();
    assert_eq!(
        json!(args),
        json!(["abcde123", "fixture-deleted-abcde", errors])
    );
    let visibility = if blocked {
        let error = temporal_workflow::Error::application("blocked", "NoProgress", true);
        Err(error.with_details(value::single(value::json(&errors))))
    } else {
        Ok(None)
    };
    advance(&mut reclaim_task, ensure, Reply::Activity(visibility));
    let commands = turn(&mut reclaim_run, &mut reclaim_task).await;
    let mut trace = json!({
        "parent":parent_result,"reclaimInput":reclaim_input,"executionsInput":executions_input,
        "page":page,"pageResult":page_result,"child":child_result,"ensure":args
    });
    if blocked {
        assert_eq!(commands.len(), 1);
        let Some(Command::FailWorkflowExecutionCommandAttributes(end)) = &commands[0].attributes
        else {
            panic!("expected failed reclamation")
        };
        let failure = end.failure.as_ref().unwrap();
        let Some(FailureInfo::ApplicationFailureInfo(app)) = &failure.failure_info else {
            panic!("missing application failure")
        };
        let count = decoded(&app.details);
        assert_eq!(count, errors);
        assert_eq!(app.r#type, "NoProgress");
        assert!(!app.non_retryable);
        trace["failure"] = json!([app.r#type, failure.message, app.non_retryable, count]);
    } else {
        trace["reclaim"] = decoded(&result(commands));
        assert_eq!(
            trace["reclaim"],
            json!({"DeleteSuccessCount":5-errors,"DeleteErrorCount":errors,"NamespaceDeleted":true})
        );
    }
    trace
}
