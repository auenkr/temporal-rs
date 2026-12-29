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

fn registry(family: usize) -> Arc<Registry> {
    migration_support::registry(family == 1, false, Default::default())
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
                options.namespace = migration_support::NS.into();
                options.supports_sdk_metadata = true;
                let mut run = Run::new(registry(family), Arc::new(options));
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
                        assert_eq!(a.header, b.header, "{name}");
                        println!("paired signal header {name}");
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
            replay(
                registry(family),
                migration_support::NS,
                execution.unwrap(),
                history,
            )
            .await
            .unwrap();
            println!("Rust replay {key}");
        }
    }
}

#[tokio::test]
#[ignore = "requires pinned Go activity inventory"]
async fn dispatch_inventory() {
    use migration_support::NS;
    use std::sync::Mutex;
    use temporal_proto::temporal::api::common::v1::Payloads;
    use temporal_worker::global::migration::{Activities, Bindings};
    use temporal_workflow::{ActivityContext, Duration, Error, LocalActivityOptions};

    struct Probe(bool, Arc<Mutex<Vec<String>>>);
    #[async_trait]
    impl Activities for Probe {
        async fn execute(
            &self,
            name: &str,
            ctx: ActivityContext,
            _: Option<Payloads>,
        ) -> Result<Option<Payloads>, Error> {
            assert_eq!(self.0, name.starts_with("Sharded"));
            assert_eq!(ctx.info.activity_type, name);
            self.1.lock().unwrap().push(name.to_owned());
            Ok(None)
        }
    }
    let seen = Arc::new(Mutex::new(Vec::new()));
    let bind = |ns| {
        Bindings::new(
            ns,
            Arc::new(Probe(false, seen.clone())),
            Arc::new(Probe(true, seen.clone())),
        )
    };
    for ns in [
        "default",
        "temporal-system",
        "evals-other",
        "evals-migration-",
        "evals-migration-a b",
    ] {
        assert!(bind(ns).is_err());
    }
    let dir = PathBuf::from(std::env::var_os("RESULTS").unwrap());
    let inventory = |prefix: &str| {
        fs::read_to_string(dir.join(format!("{prefix}activities.txt")))
            .unwrap()
            .lines()
            .map(String::from)
            .collect::<Vec<_>>()
    };
    let classic = inventory("");
    let sharded = inventory("Sharded");
    assert_eq!((classic.len(), sharded.len()), (13, 15));
    let mut default = Registry::new();
    let [(_, a), (_, b)] = bind(NS).unwrap().bind(&mut default);
    let all = [classic.clone(), sharded.clone()].concat();
    for (mut registry, expected) in [(default, all), (a, classic), (b, sharded)] {
        let raw = fs::read(dir.join("0-success-seed.task")).unwrap();
        let response = PollWorkflowTaskQueueResponse::decode(raw.as_slice()).unwrap();
        let names = expected.clone();
        // Reuse a first task solely as a local SDK dispatcher, even for the
        // activity-only queue. No task is polled or sent to a server.
        registry.workflow(
            &response.workflow_type.as_ref().unwrap().name,
            move |ctx, _| {
                let names = names.clone();
                async move {
                    for name in names {
                        let options = LocalActivityOptions {
                            start_to_close: Duration::from_secs(2),
                            ..Default::default()
                        };
                        ctx.execute_local_activity(options, &name, []).get().await?;
                    }
                    Ok(None)
                }
            },
        );
        let mut task = WorkflowTask {
            response,
            pages: Box::new(Offline),
        };
        let mut options = WorkerOptions::default();
        options.namespace = NS.into();
        let mut run = Run::new(Arc::new(registry), Arc::new(options));
        let Some(Completion::Task(reply)) = run.process(&mut task, &Offline).await.unwrap() else {
            panic!("missing dispatch response")
        };
        assert!(matches!(
            reply.commands.last().unwrap().attributes.as_ref(),
            Some(Command::CompleteWorkflowExecutionCommandAttributes(_))
        ));
        assert_eq!(std::mem::take(&mut *seen.lock().unwrap()), expected);
        println!("guarded dispatch {}", expected.len());
    }
}
