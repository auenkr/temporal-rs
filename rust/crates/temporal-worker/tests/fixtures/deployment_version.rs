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
    Completion, Heartbeat, HistoryPages, Responder, Run, WorkerOptions, WorkflowTask, replay,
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
use temporal_proto::temporal::server::api::deployment::v1::{
    StartWorkerDeploymentRequest, WorkerDeploymentVersionWorkflowArgs,
};
use temporal_worker::deployment::workflow::version_replay_registry;
use temporal_workflow::value;

#[tokio::test]
#[ignore = "requires pinned deployment markers"]
async fn pinned_version() {
    let root = std::env::var_os("DEPLOY_DIR").unwrap();
    let dir = Path::new(&root);
    for case in ["v0", "v1", "failed", "started", "revisioned"] {
        let get: fn() -> i64 = match case {
            "v1" | "failed" => || 1,
            "revisioned" => || 2,
            _ => || 0,
        };
        let hist: History = load(dir, &format!("{case}.pb"));
        let exec = WorkflowExecution {
            workflow_id: "execution-fixture".into(),
            run_id: "11111111-2222-4333-8444-555555555555".into(),
        };
        replay(
            Arc::new(version_replay_registry(|| {
                panic!("revision must be recorded")
            })),
            "fixture",
            exec,
            hist,
        )
        .await
        .unwrap();
        println!("replayed {case}");
        let turns = if matches!(case, "v0" | "v1") { 3 } else { 2 };
        let mut ids = None;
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
            let mut run = Run::new(Arc::new(version_replay_registry(get)), Arc::new(options));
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
                        Command::RecordMarkerCommandAttributes(mut a),
                        Command::RecordMarkerCommandAttributes(mut b),
                    ) if b.marker_name == "SideEffect" => {
                        let read = |data: Option<
                            temporal_proto::temporal::api::common::v1::Payloads,
                        >| {
                            let id: String = value::from_json(value::first(data.as_ref())).unwrap();
                            assert_eq!(uuid::Uuid::parse_str(&id).unwrap().get_version_num(), 4);
                            id
                        };
                        assert!(
                            ids.replace((
                                read(a.details.remove("data")),
                                read(b.details.remove("data"))
                            ))
                            .is_none()
                        );
                        assert_eq!(a, b);
                    }
                    (
                        Command::ScheduleActivityTaskCommandAttributes(mut a),
                        Command::ScheduleActivityTaskCommandAttributes(mut b),
                    ) => {
                        let mut x: StartWorkerDeploymentRequest =
                            value::to_message(value::first(a.input.take().as_ref())).unwrap();
                        let y: StartWorkerDeploymentRequest =
                            value::to_message(value::first(b.input.take().as_ref())).unwrap();
                        assert_eq!(
                            ids.take(),
                            Some((x.request_id.clone(), y.request_id.clone()))
                        );
                        x.request_id = y.request_id.clone();
                        assert_eq!(x, y);
                        assert_eq!(a, b);
                    }
                    (
                        Command::ContinueAsNewWorkflowExecutionCommandAttributes(mut a),
                        Command::ContinueAsNewWorkflowExecutionCommandAttributes(mut b),
                    ) => {
                        canonical_versions(&mut a.search_attributes);
                        canonical_versions(&mut b.search_attributes);
                        let x: WorkerDeploymentVersionWorkflowArgs =
                            value::to_message(value::first(a.input.take().as_ref())).unwrap();
                        let y: WorkerDeploymentVersionWorkflowArgs =
                            value::to_message(value::first(b.input.take().as_ref())).unwrap();
                        assert_eq!(x, y);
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
                    (
                        Command::UpsertWorkflowSearchAttributesCommandAttributes(mut a),
                        Command::UpsertWorkflowSearchAttributesCommandAttributes(mut b),
                    ) => {
                        canonical_versions(&mut a.search_attributes);
                        canonical_versions(&mut b.search_attributes);
                        assert_eq!(a, b);
                    }
                    (a, b) => assert_eq!(a, b, "{key}"),
                }
            }
        }
        assert!(ids.is_none());
    }
}

// Go places the new change first and iterates a map for the preceding changes.
// Preserve the head, multiplicity, payload metadata and all other search fields.
fn canonical_versions(
    attributes: &mut Option<temporal_proto::temporal::api::common::v1::SearchAttributes>,
) {
    if let Some(payload) = attributes
        .as_mut()
        .and_then(|sa| sa.indexed_fields.get_mut("TemporalChangeVersion"))
    {
        let mut values: Vec<String> = value::from_json(Some(payload)).unwrap();
        values[1..].sort();
        payload.data = value::json(&values).data;
    }
}
