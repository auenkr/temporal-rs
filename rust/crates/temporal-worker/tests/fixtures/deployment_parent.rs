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
use temporal_proto::temporal::server::api::deployment::v1::WorkerDeploymentWorkflowArgs;
use temporal_workflow::value;
fn parent_registry(case: &str, get: fn() -> i64) -> temporal_workflow::Registry {
    let mut r = temporal_workflow::Registry::new();
    if case.starts_with("provision_") {
        temporal_worker::deployment::workflow::register_provisioning_parent(&mut r, get);
    } else {
        temporal_worker::deployment::workflow::register(&mut r, get);
    }
    r
}

macro_rules! scenario {
    ($name:ident) => {
        #[tokio::test]
        #[ignore = "requires pinned deployment markers"]
        async fn $name() {
            compare_parent(stringify!($name)).await;
        }
    };
}
scenario!(create);
scenario!(failed);
scenario!(duplicate);
scenario!(summary);
scenario!(force);

#[tokio::test]
#[ignore = "requires pinned controller provisioning histories"]
async fn provisioning() {
    if std::env::var("DEPLOY_PROVISION").as_deref() != Ok("1") {
        return;
    }
    for case in [
        "provision_ok",
        "provision_nil",
        "provision_update_failed",
        "provision_start_failed",
        "provision_cleanup_failed",
        "provision_duplicate",
    ] {
        compare_parent(case).await;
    }
}

#[tokio::test]
#[ignore = "requires pinned synchronous ramp histories"]
async fn batched_ramps() {
    if std::env::var("DEPLOY_BATCH").as_deref() != Ok("1") {
        return;
    }
    for case in [
        "batch_set",
        "batch_change",
        "batch_clear",
        "batch_empty",
        "batch_zero",
        "batch_nowait",
        "batch_describe_failed",
        "batch_sync_failed",
        "batch_wait_failed",
    ] {
        compare_parent(case).await;
    }
}

#[tokio::test]
#[ignore = "requires pinned asynchronous ramp histories"]
async fn asynchronous_ramps() {
    for case in [
        "async_set",
        "async_change",
        "async_clear",
        "async_identity",
        "async_sync_failed",
        "version_batches",
        "version_write_error",
        "version_wait_error",
        "version_empty",
        "version_zero",
    ] {
        compare_parent(case).await;
    }
}

async fn compare_parent(case: &str) {
    let root = std::env::var_os("DEPLOY_DIR").unwrap();
    let dir = Path::new(&root);
    let hist: History = load(dir, &format!("{case}.pb"));
    let exec = WorkflowExecution {
        workflow_id: "execution-fixture".into(),
        run_id: "11111111-2222-4333-8444-555555555555".into(),
    };
    replay(
        Arc::new(parent_registry(case, || {
            panic!("revision must be recorded")
        })),
        "fixture",
        exec,
        hist,
    )
    .await
    .unwrap();
    println!("replayed {case}");
    let turns = match case {
        "provision_ok" | "provision_nil" => 4,
        "provision_update_failed" => 3,
        "provision_start_failed" | "provision_cleanup_failed" => 5,
        "async_set" | "async_change" | "async_clear" | "async_sync_failed" | "version_empty" => 3,
        "version_batches" => 7,
        "version_wait_error" | "version_write_error" => 6,
        "version_zero" => 8,
        "batch_set" | "batch_change" | "batch_clear" => 7,
        "batch_nowait" | "batch_sync_failed" => 6,
        "batch_zero" | "batch_wait_failed" => 5,
        "batch_empty" | "batch_describe_failed" | "create" | "failed" => 3,
        _ => 2,
    };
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
        let revision: fn() -> i64 = if case.starts_with("batch_") {
            || 0
        } else {
            || 2
        };
        let mut run = Run::new(Arc::new(parent_registry(case, revision)), Arc::new(options));
        let Some(Completion::Task(mut reply)) = run.process(&mut task, &Offline).await.unwrap()
        else {
            panic!("no completion")
        };
        // Match the Go workflow-only worker at the outbound RPC boundary.
        let slots = temporal_workflow::worker::eager::reserve(&mut reply.commands, "fixture", None);
        assert!(slots.is_empty());
        println!("{key}: {} commands", reply.commands.len());
        std::fs::write(dir.join(format!("{key}.rust")), reply.encode_to_vec()).unwrap();
        assert_eq!(reply.messages.len(), expected.messages.len());
        for (x, y) in reply.messages.iter().zip(&expected.messages) {
            assert_eq!(x.id, y.id);
            assert_eq!(x.protocol_instance_id, y.protocol_instance_id);
            use temporal_proto::temporal::api::update::v1::{Acceptance, Response};
            assert_eq!(x.sequencing_id, y.sequencing_id);
            let x_body = x.body.as_ref().unwrap();
            let y_body = y.body.as_ref().unwrap();
            assert_eq!(x_body.type_url, y_body.type_url);
            let a = &x_body.value[..];
            let b = &y_body.value[..];
            match x.id.as_str() {
                "u/accept" => assert_eq!(
                    Acceptance::decode(a).unwrap(),
                    Acceptance::decode(b).unwrap()
                ),
                "u/complete" if case.ends_with("failed") => compare_failure(a, b),
                "u/complete" => {
                    assert_eq!(Response::decode(a).unwrap(), Response::decode(b).unwrap())
                }
                _ => panic!("unexpected update message"),
            }
        }
        assert_eq!(reply.commands.len(), expected.commands.len());
        for (a, b) in reply.commands.into_iter().zip(expected.commands) {
            assert_eq!(a.command_type, b.command_type);
            assert_eq!(a.event_group_markers, b.event_group_markers, "{key}");
            assert_eq!(a.user_metadata, b.user_metadata, "{key}");
            match (a.attributes.unwrap(), b.attributes.unwrap()) {
                (
                    Command::ScheduleActivityTaskCommandAttributes(mut a),
                    Command::ScheduleActivityTaskCommandAttributes(mut b),
                ) if matches!(
                    b.activity_type.as_ref().unwrap().name.as_str(),
                    "CheckUnversionedRampUserDataPropagation"
                        | "CheckWorkerDeploymentUserDataPropagation"
                ) =>
                {
                    // Go protobuf map entry order is unspecified. Keep metadata
                    // and every other command attribute in the comparison.
                    use temporal_proto::temporal::server::api::deployment::v1::CheckWorkerDeploymentUserDataPropagationRequest as Check;
                    let decode = |p: &mut temporal_proto::temporal::api::common::v1::Payloads| {
                        assert_eq!(p.payloads.len(), 1);
                        Check::decode(std::mem::take(&mut p.payloads[0].data)).unwrap()
                    };
                    assert_eq!(
                        decode(a.input.as_mut().unwrap()),
                        decode(b.input.as_mut().unwrap())
                    );
                    assert_eq!(a, b, "{key}");
                }
                (
                    Command::ContinueAsNewWorkflowExecutionCommandAttributes(mut a),
                    Command::ContinueAsNewWorkflowExecutionCommandAttributes(mut b),
                ) => {
                    canonical_versions(&mut a.search_attributes);
                    canonical_versions(&mut b.search_attributes);
                    if case.starts_with("version_") {
                        use temporal_proto::temporal::server::api::deployment::v1::WorkerDeploymentVersionWorkflowArgs as Args;
                        let decode =
                            |input: &mut temporal_proto::temporal::api::common::v1::Payloads| {
                                assert_eq!(input.payloads.len(), 1);
                                Args::decode(std::mem::take(&mut input.payloads[0].data)).unwrap()
                            };
                        assert_eq!(
                            decode(a.input.as_mut().unwrap()),
                            decode(b.input.as_mut().unwrap())
                        );
                        assert_eq!(a, b);
                        continue;
                    }
                    let x: WorkerDeploymentWorkflowArgs =
                        value::to_message(value::first(a.input.take().as_ref())).unwrap();
                    let y: WorkerDeploymentWorkflowArgs =
                        value::to_message(value::first(b.input.take().as_ref())).unwrap();
                    assert_eq!(x, y);
                    assert_eq!(a, b);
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
fn compare_failure(a: &[u8], b: &[u8]) {
    use temporal_proto::temporal::api::update::v1::{Response, outcome};
    let failure = |bytes: &[u8]| {
        let r = Response::decode(bytes).unwrap();
        assert_eq!(r.meta.unwrap().update_id, "u");
        let Some(outcome::Value::Failure(f)) = r.outcome.unwrap().value else {
            panic!("update must fail")
        };
        f
    };
    let a = failure(a);
    let b = failure(b);
    assert_eq!(a.message, b.message);
    assert_eq!(a.failure_info, b.failure_info);
    assert_eq!(a.cause, b.cause);
}
