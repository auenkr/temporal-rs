mod migration_support;
use async_trait::async_trait;
use prost::Message;
use std::{fs, path::PathBuf, sync::Arc};
use temporal_proto::temporal::api::{
    command::v1::command::Attributes as Command,
    history::v1::{History, HistoryEvent},
    workflowservice::v1::{PollWorkflowTaskQueueResponse, RespondWorkflowTaskCompletedRequest},
};
use temporal_workflow::{
    Completion, Heartbeat, HistoryPages, Registry, Responder, Run, WorkerOptions, WorkflowTask,
    replay,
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

fn registry() -> Arc<Registry> {
    migration_support::registry(false, false, Default::default())
}

fn compare(a: Command, b: Command) {
    match (a, b) {
        (
            Command::ScheduleActivityTaskCommandAttributes(mut rust),
            Command::ScheduleActivityTaskCommandAttributes(mut go),
        ) => {
            match (rust.input.take(), go.input.take()) {
                (Some(actual), Some(expected)) => {
                    assert_eq!(actual.payloads.len(), 1);
                    assert_eq!(expected.payloads.len(), 1);
                    assert_eq!(actual.payloads[0].metadata, expected.payloads[0].metadata);
                    let parse =
                        |data: &[u8]| serde_json::from_slice::<serde_json::Value>(data).unwrap();
                    assert_eq!(
                        parse(&actual.payloads[0].data),
                        parse(&expected.payloads[0].data)
                    );
                }
                (None, None) => {}
                other => panic!("activity input mismatch {other:?}"),
            }
            assert_eq!(rust, go);
        }
        (
            Command::UpsertWorkflowSearchAttributesCommandAttributes(mut rust),
            Command::UpsertWorkflowSearchAttributesCommandAttributes(mut go),
        ) => {
            // The newest change is first. Earlier versions come from a Go map.
            for upsert in [&mut rust, &mut go] {
                let field = upsert
                    .search_attributes
                    .as_mut()
                    .unwrap()
                    .indexed_fields
                    .get_mut("TemporalChangeVersion")
                    .unwrap();
                let mut versions: Vec<String> = serde_json::from_slice(&field.data).unwrap();
                versions[1..].sort();
                field.data = serde_json::to_vec(&versions).unwrap().into();
            }
            assert_eq!(rust, go);
        }
        (
            Command::FailWorkflowExecutionCommandAttributes(rust),
            Command::FailWorkflowExecutionCommandAttributes(go),
        ) => {
            let rust = rust.failure.unwrap();
            let go = go.failure.unwrap();
            assert_eq!(rust.message, go.message);
            assert_eq!(rust.failure_info, go.failure_info);
            assert_eq!(
                rust.cause.as_ref().map(|e| (&e.message, &e.failure_info)),
                go.cause.as_ref().map(|e| (&e.message, &e.failure_info))
            );
        }
        (actual, expected) => assert_eq!(actual, expected),
    }
}

async fn pair(mode: &str) {
    let dir = PathBuf::from(std::env::var_os("RESULTS").unwrap());
    for version in ["v1", "v2"] {
        let key = format!("{version}-{mode}");
        let history =
            History::decode(fs::read(dir.join(format!("{key}.pb"))).unwrap().as_slice()).unwrap();
        let tasks = history
            .events
            .iter()
            .filter(|e| {
                e.event_type()
                    == temporal_proto::temporal::api::enums::v1::EventType::WorkflowTaskStarted
            })
            .count();
        let mut execution = None;
        for stage in 0..tasks {
            let name = format!("{key}-{stage}");
            let read = |ext: &str| fs::read(dir.join(format!("{name}.{ext}"))).unwrap();
            let response = PollWorkflowTaskQueueResponse::decode(read("task").as_slice()).unwrap();
            execution = response.workflow_execution.clone();
            let mut task = WorkflowTask {
                response,
                pages: Box::new(Offline),
            };
            let mut options = WorkerOptions::default();
            options.namespace = migration_support::NS.into();
            options.supports_sdk_metadata = true;
            let mut run = Run::new(registry(), Arc::new(options));
            let Some(Completion::Task(actual)) = run.process(&mut task, &Offline).await.unwrap()
            else {
                panic!("missing response {name}")
            };
            fs::write(dir.join(format!("{name}.rust")), actual.encode_to_vec()).unwrap();
            let expected =
                RespondWorkflowTaskCompletedRequest::decode(read("go").as_slice()).unwrap();
            assert_eq!(
                actual.commands.len(),
                expected.commands.len(),
                "{name}: {:?}",
                actual.commands
            );
            for (a, b) in actual.commands.into_iter().zip(expected.commands) {
                compare(a.attributes.unwrap(), b.attributes.unwrap());
                println!("paired command {name}");
            }
        }
        replay(
            registry(),
            migration_support::NS,
            execution.unwrap(),
            history,
        )
        .await
        .unwrap();
        println!("Rust replay {key} tasks={tasks}");
    }
}
macro_rules! scenarios {
($($name:ident),*)=>{$(
#[tokio::test]
#[ignore="requires pinned Go handover fixtures"]
async fn $name(){pair(stringify!($name)).await;}
)*}
}
scenarios!(
    namespace, remote, timeout, low, high, lag, write, double, active, reset, cancel, telemetry
);
