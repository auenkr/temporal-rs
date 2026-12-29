use async_trait::async_trait;
use prost::Message;
use std::{path::Path, sync::Arc};
use temporal_proto::temporal::api::{
    command::v1::command::Attributes as Command,
    common::v1::WorkflowExecution,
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

fn load<T: Message + Default>(path: &Path, name: &str) -> T {
    T::decode(std::fs::read(path.join(name)).unwrap().as_slice()).unwrap()
}
fn registry() -> Arc<Registry> {
    let mut r = Registry::new();
    temporal_worker::restore_namespace::register_workflow(&mut r);
    Arc::new(r)
}

#[tokio::test]
#[ignore = "requires mock histories from restore-commands.yml"]
async fn pinned_commands() {
    let root = std::env::var_os("RESTORE_DIR").unwrap();
    let dir = Path::new(&root);
    for case in [
        "success",
        "refresh_failed",
        "complete_failed",
        "empty_stats",
        "retried",
    ] {
        let hist: History = load(dir, &format!("{case}.pb"));
        let exec = WorkflowExecution {
            workflow_id: "execution-fixture".into(),
            run_id: "11111111-2222-4333-8444-555555555555".into(),
        };
        replay(registry(), "fixture", exec, hist).await.unwrap();
        println!("replayed {case}");
        let turns = if case == "refresh_failed" { 2 } else { 3 };
        for turn in 0..turns {
            let key = format!("{case}-{turn}");
            let response: PollWorkflowTaskQueueResponse = load(dir, &format!("{key}.task"));
            let expected: RespondWorkflowTaskCompletedRequest = load(dir, &format!("{key}.go"));
            let mut task = WorkflowTask {
                response,
                pages: Box::new(Offline),
            };
            let mut options = WorkerOptions::default();
            options.supports_sdk_metadata = true;
            options.namespace = "fixture".into();
            let mut run = Run::new(registry(), Arc::new(options));
            let Some(Completion::Task(mut reply)) = run.process(&mut task, &Offline).await.unwrap()
            else {
                panic!("no completion")
            };
            // Match the Go workflow-only worker at the outbound RPC boundary.
            let slots =
                temporal_workflow::worker::eager::reserve(&mut reply.commands, "fixture", None);
            assert!(slots.is_empty());
            println!("{key}: {} commands", reply.commands.len());
            std::fs::write(dir.join(format!("{key}.rust")), reply.encode_to_vec()).unwrap();
            assert_eq!(reply.commands.len(), expected.commands.len());
            for (a, b) in reply.commands.into_iter().zip(expected.commands) {
                assert_eq!(a.command_type, b.command_type);
                match (a.attributes.unwrap(), b.attributes.unwrap()) {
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
                    (a, b) => assert_eq!(a, b, "{key}"),
                }
            }
        }
    }
}
