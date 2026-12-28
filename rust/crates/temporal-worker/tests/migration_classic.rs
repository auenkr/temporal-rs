use async_trait::async_trait;
use prost::Message;
use serde_json::Value;
use std::{
    path::Path,
    sync::{Arc, Mutex},
};

use temporal_proto::temporal::api::{
    command::v1::command::Attributes as Command,
    common::v1::Payloads,
    history::v1::{History, HistoryEvent},
    workflowservice::v1::{PollWorkflowTaskQueueResponse, RespondWorkflowTaskCompletedRequest},
};
use temporal_worker::migration::classic;
use temporal_workflow::{
    Completion, Heartbeat, HistoryPages, Registry, Responder, Run, WorkerOptions, WorkflowTask,
    replay, value,
};

fn json(data: Option<&Payloads>) -> Value {
    value::from_json(value::first(data)).unwrap()
}

type Calls = Arc<Mutex<Vec<(&'static str, Payloads)>>>;
fn v2() -> bool {
    std::env::var("MIGRATION_VERSION").as_deref() == Ok("v2")
}
fn registry(mock: bool, calls: Calls) -> Arc<Registry> {
    let mut r = Registry::new();
    if v2() {
        classic::register_v2(&mut r);
    } else {
        classic::register(&mut r);
    }
    if mock {
        if v2() {
            for (name, kind) in [
                ("GenerateReplicationTasks", "generate"),
                ("VerifyReplicationTasks", "verify"),
            ] {
                let trace = calls.clone();
                r.activity(name, move |ctx, input| {
                    let trace = trace.clone();
                    async move {
                        assert!(ctx.info.is_local);
                        assert_eq!(ctx.info.attempt, 1);
                        trace.lock().unwrap().push((kind, input.unwrap()));
                        if kind == "verify" {
                            return Ok(Some(value::single(value::json(
                                &serde_json::json!({"VerifiedWorkflowCount":1}),
                            ))));
                        }
                        if ctx.info.workflow_execution.workflow_id == "failed" {
                            return Err(temporal_workflow::Error::application(
                                "denied", "Fixture", true,
                            ));
                        }
                        Ok(None)
                    }
                });
            }
        }
        r.activity("GetMetadata", |ctx, input| async move {
            assert!(ctx.info.is_local);
            assert_eq!(
                json(input.as_ref()),
                serde_json::json!({"Namespace":"tenant"})
            );
            Ok(Some(value::single(value::json(
                &serde_json::json!({"ShardCount":4,"NamespaceID":"ns-id"}),
            ))))
        });
    }
    Arc::new(r)
}
fn compare_input(a: Option<Payloads>, b: Option<Payloads>) {
    let a = a.unwrap();
    let b = b.unwrap();
    assert_eq!(a.payloads.len(), 1);
    assert_eq!(b.payloads.len(), 1);
    assert_eq!(a.payloads[0].metadata, b.payloads[0].metadata);
    let parse = |p: &Payloads| serde_json::from_slice::<Value>(&p.payloads[0].data).unwrap();
    assert_eq!(parse(&a), parse(&b));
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

fn load<T: Message + Default>(path: &Path, name: &str) -> T {
    T::decode(std::fs::read(path.join(name)).unwrap().as_slice()).unwrap()
}

fn compare(actual: Command, expected: Command) {
    match (actual, expected) {
        (
            Command::UpsertWorkflowSearchAttributesCommandAttributes(a),
            Command::UpsertWorkflowSearchAttributesCommandAttributes(b),
        ) => assert_eq!(a, b),
        (Command::RecordMarkerCommandAttributes(a), Command::RecordMarkerCommandAttributes(b))
            if a.marker_name == "Version" =>
        {
            assert_eq!(a, b)
        }
        (
            Command::StartChildWorkflowExecutionCommandAttributes(mut a),
            Command::StartChildWorkflowExecutionCommandAttributes(mut b),
        ) => {
            compare_input(a.input.take(), b.input.take());
            assert_eq!(a, b);
        }
        (
            Command::ScheduleActivityTaskCommandAttributes(mut a),
            Command::ScheduleActivityTaskCommandAttributes(mut b),
        ) => {
            compare_input(a.input.take(), b.input.take());
            assert_eq!(a, b);
        }
        (Command::RecordMarkerCommandAttributes(a), Command::RecordMarkerCommandAttributes(b)) => {
            assert_eq!(a.marker_name, b.marker_name);
            assert_eq!(
                a.failure.as_ref().map(|f| (&f.message, &f.failure_info)),
                b.failure.as_ref().map(|f| (&f.message, &f.failure_info))
            );
            assert_eq!(json(a.details.get("result")), json(b.details.get("result")));
            let mut x = json(a.details.get("data"));
            let mut y = json(b.details.get("data"));
            for data in [&mut x, &mut y] {
                data.as_object_mut().unwrap().remove("ReplayTime");
            }
            assert_eq!(x, y);
        }
        (
            Command::CompleteWorkflowExecutionCommandAttributes(a),
            Command::CompleteWorkflowExecutionCommandAttributes(b),
        ) => {
            assert_eq!(json(a.result.as_ref()), json(b.result.as_ref()));
        }
        (
            Command::ContinueAsNewWorkflowExecutionCommandAttributes(mut a),
            Command::ContinueAsNewWorkflowExecutionCommandAttributes(mut b),
        ) => {
            compare_input(a.input.take(), b.input.take());
            assert_eq!(a, b);
        }
        (
            Command::FailWorkflowExecutionCommandAttributes(a),
            Command::FailWorkflowExecutionCommandAttributes(b),
        ) => {
            let a = a.failure.unwrap();
            let b = b.failure.unwrap();
            assert_eq!(a.message, b.message);
            assert_eq!(a.failure_info, b.failure_info);
            assert_eq!(
                a.cause.as_ref().map(|f| &f.message),
                b.cause.as_ref().map(|f| &f.message)
            );
        }
        other => panic!("unexpected command {other:?}"),
    }
}

macro_rules! scenario {
    ($test:ident,$case:literal) => {
        #[tokio::test]
        #[ignore = "pinned Go offline command fixtures"]
        async fn $test() {
            let root = std::env::var_os("RESULTS").unwrap();
            let dir = Path::new(&root);
            let case = $case;
            let first: PollWorkflowTaskQueueResponse = load(dir, &format!("{case}-0.task"));
            let hist: History = load(dir, &format!("{case}.pb"));
            let tasks = hist
                .events
                .iter()
                .filter(|e| {
                    e.event_type()
                        == temporal_proto::temporal::api::enums::v1::EventType::WorkflowTaskStarted
                })
                .count();
            replay(
                registry(false, Calls::default()),
                "fixture",
                first.workflow_execution.unwrap(),
                hist,
            )
            .await
            .unwrap();
            println!("Rust replay {case}");
            compare_tasks(dir, case, tasks).await;
        }
    };
}
scenario!(namespace, "namespace");
scenario!(target, "target");
scenario!(fresh, "fresh");
scenario!(pages, "pages");
scenario!(continuation, "continue");
scenario!(failed, "failed");
scenario!(late, "late");
async fn compare_tasks(dir: &Path, case: &str, limit: usize) {
    let mut turns = 0;
    let calls = Calls::default();
    for turn in 0..14 {
        let key = format!("{case}-{turn}");
        if !dir.join(format!("{key}.task")).exists() {
            break;
        }
        let response: PollWorkflowTaskQueueResponse = load(dir, &format!("{key}.task"));
        let expected: RespondWorkflowTaskCompletedRequest = load(dir, &format!("{key}.go"));
        let mut task = WorkflowTask {
            response,
            pages: Box::new(Offline),
        };
        let mut options = WorkerOptions::default();
        options.supports_sdk_metadata = true;
        options.namespace = "fixture".into();
        let mut run = Run::new(registry(true, calls.clone()), Arc::new(options));
        let Some(Completion::Task(reply)) = run.process(&mut task, &Offline).await.unwrap() else {
            panic!("no completion")
        };
        println!("{key}: {} commands", reply.commands.len());
        if case == "pages" && turn == 1 {
            let actual = json(reply.query_results["status"].answer.as_ref());
            let want = json(expected.query_results["status"].answer.as_ref());
            assert_eq!(actual["PageTokenForRestart"], "CQE=");
            assert_eq!(actual, want);
        }
        assert_eq!(reply.commands.len(), expected.commands.len());
        for (a, b) in reply.commands.into_iter().zip(expected.commands) {
            compare(a.attributes.unwrap(), b.attributes.unwrap());
            println!("paired command {key}");
        }
        turns += 1;
    }
    assert_eq!(turns, limit);
    if v2() {
        let calls = calls.lock().unwrap();
        let count = match case {
            "namespace" | "target" => 0,
            "pages" => 4,
            "failed" | "late" => 1,
            _ => 2,
        };
        assert_eq!(calls.len(), count);
        for (i, (kind, actual)) in calls.iter().enumerate() {
            let expected = load(dir, &format!("{case}-local-{i}-{kind}.args"));
            compare_input(Some(actual.clone()), Some(expected));
            println!("paired local {case} {i} {kind}");
        }
    }
}
