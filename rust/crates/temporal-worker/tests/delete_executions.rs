use async_trait::async_trait;
use prost::Message;
use serde_json::Value;
use std::{path::Path, sync::Arc};
use temporal_common::payload;
use temporal_proto::temporal::api::{
    command::v1::command::Attributes as Command,
    common::v1::{Payloads, WorkflowExecution},
    history::v1::{History, HistoryEvent},
    workflowservice::v1::{PollWorkflowTaskQueueResponse, RespondWorkflowTaskCompletedRequest},
};
use temporal_worker::delete_namespace::{executions, reclaim::DELETE_EXECUTIONS};
use temporal_workflow::{
    Completion, Heartbeat, HistoryPages, Registry, Responder, Run, WorkerOptions, WorkflowTask,
    replay, value,
};

fn json(data: Option<&Payloads>) -> Value {
    value::from_json(value::first(data)).unwrap()
}

fn registry(mock: Option<u8>) -> Arc<Registry> {
    let mut registry = Registry::new();
    registry.workflow(DELETE_EXECUTIONS, |ctx, input| async move {
        let params = value::from_json(value::first(input.as_ref())).unwrap();
        executions::run(&ctx, params).await
    });
    if let Some(limit) = mock {
        registry.activity(executions::NEXT_PAGE, move |_, args| async move {
            let p = json(args.as_ref());
            assert_eq!(p["Namespace"], "retired");
            assert_eq!(p["NamespaceID"], "fixture-id");
            assert_eq!(p["PageSize"], 1000);
            let n = match p["NextPageToken"].as_str() {
                None => 1,
                Some("AQD/") => 2,
                Some("AgD/") => 3,
                Some("AwD/") => 4,
                other => panic!("{other:?}"),
            };
            let token = if n >= limit {
                payload::from_bytes([])
            } else {
                payload::from_bytes([n, 0, 255])
            };
            Ok(Some(value::single(token)))
        });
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

fn load<T: Message + Default>(path: &Path, name: &str) -> T {
    T::decode(std::fs::read(path.join(name)).unwrap().as_slice()).unwrap()
}

fn compare(actual: Command, expected: Command) {
    match (actual, expected) {
        (
            Command::ScheduleActivityTaskCommandAttributes(mut a),
            Command::ScheduleActivityTaskCommandAttributes(mut b),
        ) => {
            assert_eq!(json(a.input.take().as_ref()), json(b.input.take().as_ref()));
            assert_eq!(a, b);
        }
        (Command::RecordMarkerCommandAttributes(a), Command::RecordMarkerCommandAttributes(b)) => {
            assert_eq!(a.marker_name, b.marker_name);
            assert_eq!(a.details.get("result"), b.details.get("result"));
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
            assert_eq!(json(a.input.take().as_ref()), json(b.input.take().as_ref()));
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
            assert_eq!(a.cause, b.cause);
        }
        other => panic!("unexpected command {other:?}"),
    }
}

macro_rules! scenario {
    ($case:ident, $limit:expr) => {
        #[tokio::test]
        #[ignore = "requires pinned Go execution traces from delete-executions.yml"]
        async fn $case() {
            let root = std::env::var_os("EXECUTIONS_DIR").unwrap();
            let dir = Path::new(&root);
            let case = stringify!($case);
            let hist: History = load(dir, &format!("{case}.pb"));
            let exec = WorkflowExecution {
                workflow_id: "execution-fixture".into(),
                run_id: "11111111-2222-4333-8444-555555555555".into(),
            };
            replay(registry(None), "fixture", exec, hist).await.unwrap();
            println!("replayed {case}");
            compare_tasks(dir, case, $limit).await;
        }
    };
}

scenario!(single, 1);
scenario!(parallel, 3);
scenario!(continue_run, 4);
scenario!(resumed, 4);
scenario!(failed, 1);
scenario!(invalid, 1);

async fn compare_tasks(dir: &Path, case: &str, limit: u8) {
    let mut turns = 0;
    for turn in 0..7 {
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
        let mut run = Run::new(registry(Some(limit)), Arc::new(options));
        let Some(Completion::Task(reply)) = run.process(&mut task, &Offline).await.unwrap() else {
            panic!("no completion")
        };
        println!("{key}: {} commands", reply.commands.len());
        if case == "resumed" && turn == 1 {
            let actual = json(reply.query_results["progress"].answer.as_ref());
            let want = json(expected.query_results["progress"].answer.as_ref());
            assert!(actual["SuccessCount"].is_number());
            assert_eq!(actual, want);
        }
        assert_eq!(reply.commands.len(), expected.commands.len());
        for (a, b) in reply.commands.into_iter().zip(expected.commands) {
            compare(a.attributes.unwrap(), b.attributes.unwrap());
        }
        turns += 1;
    }
    assert!(turns > 0);
}
