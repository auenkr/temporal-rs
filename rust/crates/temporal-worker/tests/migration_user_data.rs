use async_trait::async_trait;
use prost::Message;
use std::{fs, path::PathBuf, sync::Arc};
use temporal_proto::temporal::api::{
    command::v1::command::Attributes as Command,
    history::v1::{History, HistoryEvent},
    workflowservice::v1::{PollWorkflowTaskQueueResponse, RespondWorkflowTaskCompletedRequest},
};
use temporal_worker::migration::user_data;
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
    let mut registry = Registry::new();
    user_data::register(&mut registry);
    Arc::new(registry)
}

#[tokio::test]
#[ignore = "requires pinned Go workflow task captures"]
async fn paired() {
    let dir = PathBuf::from(std::env::var_os("RESULTS").unwrap());
    for family in 0..2 {
        for mode in ["success", "seed-failed", "signal-failed"] {
            let key = format!("{family}-{mode}");
            let mut execution = None;
            for stage in ["seed", "signal", "end"] {
                let name = format!("{key}-{stage}");
                let read = |ext: &str| fs::read(dir.join(format!("{name}.{ext}"))).unwrap();
                let response =
                    PollWorkflowTaskQueueResponse::decode(read("task").as_slice()).unwrap();
                execution = response.workflow_execution.clone();
                let mut task = WorkflowTask {
                    response,
                    pages: Box::new(Offline),
                };
                let mut options = WorkerOptions::default();
                options.namespace = "fixture".into();
                options.supports_sdk_metadata = true;
                let mut run = Run::new(registry(), Arc::new(options));
                let Some(Completion::Task(actual)) =
                    run.process(&mut task, &Offline).await.unwrap()
                else {
                    panic!("missing completion {name}");
                };
                fs::write(dir.join(format!("{name}.rust")), actual.encode_to_vec()).unwrap();
                let expected =
                    RespondWorkflowTaskCompletedRequest::decode(read("go").as_slice()).unwrap();
                assert_eq!(actual.commands.len(), 1, "{name}");
                let go = expected.commands[0].attributes.as_ref().unwrap();
                let rust = actual.commands[0].attributes.as_ref().unwrap();
                match (go, rust) {
                    (
                        Command::ScheduleActivityTaskCommandAttributes(a),
                        Command::ScheduleActivityTaskCommandAttributes(b),
                    ) => {
                        assert_eq!(stage, "seed");
                        assert_eq!(a.activity_type, b.activity_type);
                        assert_eq!(a.activity_id, b.activity_id);
                        assert_eq!(a.input, b.input);
                        assert_eq!(a.task_queue, b.task_queue);
                        assert_eq!(a.start_to_close_timeout, b.start_to_close_timeout);
                        assert_eq!(a.schedule_to_start_timeout, b.schedule_to_start_timeout);
                        assert_eq!(a.schedule_to_close_timeout, b.schedule_to_close_timeout);
                        assert_eq!(a.heartbeat_timeout, b.heartbeat_timeout);
                        assert_eq!(a.retry_policy, b.retry_policy);
                    }
                    (
                        Command::SignalExternalWorkflowExecutionCommandAttributes(a),
                        Command::SignalExternalWorkflowExecutionCommandAttributes(b),
                    ) => {
                        assert_eq!(stage, "signal");
                        // The pinned SDK still sends the deprecated namespace.
                        #[allow(deprecated)]
                        {
                            assert_eq!(a.namespace, b.namespace);
                        }
                        assert_eq!(a.execution, b.execution);
                        assert_eq!(a.signal_name, b.signal_name);
                        assert_eq!(a.input, b.input);
                    }
                    (
                        Command::FailWorkflowExecutionCommandAttributes(a),
                        Command::FailWorkflowExecutionCommandAttributes(b),
                    ) => {
                        assert_eq!(mode, "signal-failed");
                        assert_eq!(
                            a.failure.as_ref().unwrap().message,
                            b.failure.as_ref().unwrap().message
                        );
                    }
                    (
                        Command::CompleteWorkflowExecutionCommandAttributes(a),
                        Command::CompleteWorkflowExecutionCommandAttributes(b),
                    ) => {
                        assert_ne!(mode, "signal-failed");
                        assert_eq!(a.result, b.result);
                    }
                    _ => panic!("command mismatch {name}: {go:?} {rust:?}"),
                }
                println!("paired command {name}");
            }
            let history =
                History::decode(fs::read(dir.join(format!("{key}.pb"))).unwrap().as_slice())
                    .unwrap();
            replay(registry(), "fixture", execution.unwrap(), history)
                .await
                .unwrap();
            println!("Rust replay {key}");
        }
    }
}
