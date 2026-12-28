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

type Calls = Arc<Mutex<Vec<(String, &'static str, Payloads)>>>;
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
                        trace.lock().unwrap().push((
                            ctx.info.activity_id.clone(),
                            kind,
                            input.unwrap(),
                        ));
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

// The verification marker is the workflow clock for this continuation.
// Validate both clocks and rates before comparing the remaining fields.
fn check_clock(commands: &mut [temporal_proto::temporal::api::command::v1::Command]) {
    let time = commands
        .iter()
        .find_map(|cmd| {
            let Command::RecordMarkerCommandAttributes(m) = cmd.attributes.as_ref()? else {
                return None;
            };
            let data = json(m.details.get("data"));
            (data["ActivityType"] == "VerifyReplicationTasks")
                .then(|| data["ReplayTime"].as_str().unwrap().to_owned())
        })
        .unwrap();
    let Command::ContinueAsNewWorkflowExecutionCommandAttributes(next) =
        commands.last_mut().unwrap().attributes.as_mut().unwrap()
    else {
        panic!("missing V2 continuation")
    };
    let mut input = json(next.input.as_ref());
    let samples = input["QPSQueue"]["Data"].as_array().unwrap();
    assert_eq!(samples.len(), 2);
    assert_eq!(samples[0]["Count"], 7);
    assert_eq!(samples[1]["Count"], 8);
    let parse = |s: &str| chrono::DateTime::parse_from_rfc3339(s).unwrap();
    let timestamp = parse(samples[1]["Timestamp"].as_str().unwrap());
    assert_eq!(timestamp, parse(&time));
    let interval = timestamp - parse(samples[0]["Timestamp"].as_str().unwrap());
    let seconds = interval.num_nanoseconds().unwrap() as f64 / 1e9;
    assert!(seconds >= 2.0);
    let rate = input["ReplicatedWorkflowCountPerSecond"].as_f64().unwrap();
    assert!((rate - 1.0 / seconds).abs() < 1e-12);
    input["QPSQueue"]["Data"][1]["Timestamp"] = Value::Null;
    input["ReplicatedWorkflowCountPerSecond"] = Value::Null;
    next.input.as_mut().unwrap().payloads[0].data = serde_json::to_vec(&input).unwrap().into();
}

// The second list result unblocks generation of page two and verification
// of page one. Their completion markers can interleave within this task.
fn concurrent_markers(commands: &mut [temporal_proto::temporal::api::command::v1::Command]) {
    assert_eq!(commands.len(), 4);
    assert!(matches!(
        commands[3].attributes,
        Some(Command::ScheduleActivityTaskCommandAttributes(_))
    ));
    let id = |cmd: &temporal_proto::temporal::api::command::v1::Command| {
        let Some(Command::RecordMarkerCommandAttributes(m)) = &cmd.attributes else {
            panic!("expected marker")
        };
        assert_eq!(m.marker_name, "LocalActivity");
        json(m.details.get("data"))["ActivityID"]
            .as_str()
            .unwrap()
            .parse::<usize>()
            .unwrap()
    };
    let ids: Vec<_> = commands[..3].iter().map(id).collect();
    println!("concurrent marker order {ids:?}");
    assert!(ids.iter().position(|v| *v == 3).unwrap() < ids.iter().position(|v| *v == 5).unwrap());
    commands[..3].sort_by_key(id);
    assert_eq!(commands[..3].iter().map(id).collect::<Vec<_>>(), [3, 4, 5]);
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
        let mut expected: RespondWorkflowTaskCompletedRequest = load(dir, &format!("{key}.go"));
        let mut task = WorkflowTask {
            response,
            pages: Box::new(Offline),
        };
        let mut options = WorkerOptions::default();
        options.supports_sdk_metadata = true;
        options.namespace = "fixture".into();
        let mut run = Run::new(registry(true, calls.clone()), Arc::new(options));
        let Some(Completion::Task(mut reply)) = run.process(&mut task, &Offline).await.unwrap()
        else {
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
        if v2() && key == "continue-1" {
            check_clock(&mut reply.commands);
            check_clock(&mut expected.commands);
        }
        if v2() && key == "pages-2" {
            concurrent_markers(&mut reply.commands);
            concurrent_markers(&mut expected.commands);
        }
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
        let mut seen = std::collections::BTreeSet::new();
        for (i, kind, actual) in calls.iter() {
            assert!(seen.insert(i));
            let expected = load(dir, &format!("{case}-local-{i}-{kind}.args"));
            compare_input(Some(actual.clone()), Some(expected));
            println!("paired local {case} {i} {kind}");
        }
    }
}
