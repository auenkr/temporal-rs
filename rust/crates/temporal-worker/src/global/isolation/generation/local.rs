use super::*;
use crate::migration::classic::WORKFLOW_V2;
use temporal_proto::temporal::{
    api::{
        command::v1::command::Attributes as Command,
        common::v1::{RetryPolicy, WorkflowExecution, WorkflowType},
        enums::v1::{EventType, ResourceExhaustedCause, ResourceExhaustedScope},
        history::v1::{history_event::Attributes as Event, *},
        taskqueue::v1::TaskQueue,
        workflowservice::v1::{PollWorkflowTaskQueueResponse, RespondWorkflowTaskCompletedRequest},
    },
    server::api::{enums::v1::WorkflowExecutionState, persistence::v1 as p},
};
use temporal_workflow::{
    Completion, Heartbeat, HistoryPages, LocalActivityOptions, Responder, Run, WorkerOptions,
    WorkflowTask,
};
const VERIFY: &str = "VerifyReplicationTasks";

struct Replica(Arc<Trace>);
#[async_trait]
impl admin::admin_service_server::AdminService for Replica {
    async fn describe_mutable_state(
        &self,
        req: Request<admin::DescribeMutableStateRequest>,
    ) -> Result<Response<admin::DescribeMutableStateResponse>, Status> {
        let redirect = req
            .metadata()
            .get("xdc-redirection")
            .unwrap()
            .to_str()
            .unwrap()
            .to_string();
        let r = req.into_inner();
        let e = r.execution.unwrap();
        let mut state = self.0.0.lock().unwrap();
        state.1.push(json!([
            "replica",
            r.namespace,
            e.workflow_id,
            e.run_id,
            r.archetype_id,
            r.skip_force_reload,
            redirect
        ]));
        if e.workflow_id == "gone" {
            return Err(Status::not_found("gone"));
        }
        if e.workflow_id == "third" {
            match state.0 {
                "busy" => {
                    state.0 = "seen";
                    return Err(ServiceError::resource_exhausted(
                        ResourceExhaustedCause::BusyWorkflow,
                        ResourceExhaustedScope::Namespace,
                        "busy",
                    )
                    .into());
                }
                "retry" => {
                    state.0 = "seen";
                    return Err(Status::unavailable("offline"));
                }
                "exhausted" => return Err(Status::unavailable("offline")),
                "namespace" => return Err(ServiceError::namespace_not_found(NS).into()),
                "lag" | "expired" | "zombie" | "stalled" => {
                    return Err(Status::not_found("pending"));
                }
                _ => (),
            }
        }
        Ok(Response::new(Default::default()))
    }
}

pub(super) fn source(
    trace: &Trace,
    req: Request<history::DescribeMutableStateRequest>,
) -> Result<Response<history::DescribeMutableStateResponse>, Status> {
    let redirect = req
        .metadata()
        .get("xdc-redirection")
        .unwrap()
        .to_str()
        .unwrap()
        .to_string();
    let r = req.into_inner();
    let e = r.execution.unwrap();
    let mut state = trace.0.lock().unwrap();
    state.1.push(json!([
        "source",
        r.namespace_id,
        e.workflow_id,
        e.run_id,
        r.archetype_id,
        r.skip_force_reload,
        redirect
    ]));
    if e.workflow_id == "gone" {
        return Err(Status::not_found("gone"));
    }
    let mut db = p::WorkflowMutableState::default();
    match state.0 {
        "zombie" => {
            db.execution_state = Some(p::WorkflowExecutionState {
                state: WorkflowExecutionState::Zombie.into(),
                ..Default::default()
            })
        }
        "expired" => {
            db.execution_info = Some(p::WorkflowExecutionInfo {
                close_time: Some(prost_types::Timestamp {
                    seconds: 1,
                    nanos: 0,
                }),
                ..Default::default()
            })
        }
        "lag" => state.0 = "seen",
        _ => (),
    }
    Ok(Response::new(history::DescribeMutableStateResponse {
        database_mutable_state: Some(db),
        ..Default::default()
    }))
}

struct Task;
#[async_trait]
impl HistoryPages for Task {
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
impl Responder for Task {
    async fn heartbeat(&self, _: RespondWorkflowTaskCompletedRequest) -> Result<Heartbeat, String> {
        panic!("unexpected workflow task heartbeat")
    }
}
fn task() -> WorkflowTask {
    let workflow_type = Some(WorkflowType {
        name: WORKFLOW_V2.into(),
    });
    let mut history = History::default();
    for (kind, attrs) in [
        (
            EventType::WorkflowExecutionStarted,
            Event::WorkflowExecutionStartedEventAttributes(
                WorkflowExecutionStartedEventAttributes {
                    workflow_type: workflow_type.clone(),
                    task_queue: Some(TaskQueue {
                        name: DEFAULT_WORKER_TASK_QUEUE.into(),
                        ..Default::default()
                    }),
                    workflow_task_timeout: Some(prost_types::Duration {
                        seconds: 10,
                        nanos: 0,
                    }),
                    original_execution_run_id: "run".into(),
                    ..Default::default()
                },
            ),
        ),
        (
            EventType::WorkflowTaskScheduled,
            Event::WorkflowTaskScheduledEventAttributes(Default::default()),
        ),
        (
            EventType::WorkflowTaskStarted,
            Event::WorkflowTaskStartedEventAttributes(WorkflowTaskStartedEventAttributes {
                scheduled_event_id: 2,
                ..Default::default()
            }),
        ),
    ] {
        history.events.push(HistoryEvent {
            event_id: history.events.len() as i64 + 1,
            event_type: kind.into(),
            event_time: Some(prost_types::Timestamp::from(std::time::SystemTime::now())),
            attributes: Some(attrs),
            ..Default::default()
        });
    }
    WorkflowTask {
        response: PollWorkflowTaskQueueResponse {
            workflow_type,
            workflow_execution: Some(WorkflowExecution {
                workflow_id: "local-v2".into(),
                run_id: "run".into(),
            }),
            started_event_id: 3,
            attempt: 1,
            history: Some(history),
            ..Default::default()
        },
        pages: Box::new(Task),
    }
}
fn verification() -> Value {
    json!({"Namespace":NS,"NamespaceID":ID,"TargetClusterName":TARGET,"TargetClusterEndpoint":"","Executions":input()["Executions"],"VerifyInterval":1000000})
}
fn registry(trace: &Arc<Trace>, config: Arc<MemoryClient>) -> Registry {
    let mut global = isolated(NS);
    global.config = Collection::new(config.clone());
    let global = global
        .with_migration_counts(Arc::new(Offline))
        .unwrap()
        .with_migration_local_v2(
            NS,
            ID.parse().unwrap(),
            TARGET,
            services(trace, NS),
            Arc::new(Replica(trace.clone())),
        )
        .unwrap();
    let queues = global.queues(false);
    queue_registration::validate(&queues, global.migration.as_ref(), false).unwrap();
    assert!(
        queues[1..]
            .iter()
            .all(|(_, q)| !q.activity_names().any(|name| name == VERIFY))
    );
    let mut registry = queues[0].1.clone();
    assert!(!registry.workflow_names().any(|name| name == WORKFLOW_V2));
    registry.workflow(WORKFLOW_V2, |ctx, _| async move {
        let options = || LocalActivityOptions {
            start_to_close: Duration::from_secs(3600),
            retry_policy: Some(RetryPolicy {
                initial_interval: Some(prost_types::Duration {
                    seconds: 0,
                    nanos: 1000000,
                }),
                maximum_attempts: 2,
                ..Default::default()
            }),
            ..Default::default()
        };
        ctx.execute_local_activity(options(), CLASSIC, [value::json(&input())])
            .get()
            .await?;
        Ok(ctx
            .execute_local_activity(options(), VERIFY, [value::json(&verification())])
            .get()
            .await?)
    });
    registry
}
#[tokio::test]
async fn workflow_attempts() {
    let mut rows = vec![];
    for via in [false, true] {
        for mode in [
            "success",
            "generate-retry",
            "busy",
            "lag",
            "expired",
            "zombie",
            "retry",
            "exhausted",
            "namespace",
        ] {
            let trace = Arc::new(Trace(Mutex::new((mode, vec![]))));
            let mut options = WorkerOptions::default();
            options.namespace = NS.into();
            let config = MemoryClient::new();
            let _route =
                config.override_setting(&keys::WORKER_GENERATE_MIGRATION_TASK_VIA_FRONTEND, via);
            let mut run = Run::new(Arc::new(registry(&trace, config)), Arc::new(options));
            let Some(Completion::Task(reply)) = run.process(&mut task(), &Task).await.unwrap()
            else {
                panic!("no reply")
            };
            assert_eq!(reply.commands.len(), 3, "{mode}: {:?}", reply.commands);
            for (i, name) in [CLASSIC, VERIFY].into_iter().enumerate() {
                let Some(Command::RecordMarkerCommandAttributes(marker)) =
                    &reply.commands[i].attributes
                else {
                    panic!("missing local marker")
                };
                assert_eq!(marker.marker_name, "LocalActivity");
                let data: Value =
                    value::from_json(value::first(marker.details.get("data"))).unwrap();
                assert_eq!(data["ActivityType"], name);
                assert_eq!(
                    data["Attempt"],
                    if (i == 0 && mode == "generate-retry")
                        || (i == 1 && matches!(mode, "retry" | "exhausted"))
                    {
                        2
                    } else {
                        1
                    },
                    "{mode} {name}"
                );
            }
            let result: Value = match &reply.commands[2].attributes {
                Some(Command::CompleteWorkflowExecutionCommandAttributes(end)) => {
                    value::from_json(value::first(end.result.as_ref())).unwrap()
                }
                Some(Command::FailWorkflowExecutionCommandAttributes(end))
                    if matches!(mode, "namespace" | "exhausted") =>
                {
                    let failure = end.failure.as_ref().unwrap();
                    let error = Error::from(failure.clone());
                    let app = error.application_info().unwrap();
                    let inner = std::iter::successors(Some(failure), |e| e.cause.as_deref())
                        .last()
                        .unwrap();
                    json!([app.r#type, app.non_retryable, inner.message])
                }
                other => panic!("unexpected {mode}: {other:?}"),
            };
            rows.push(json!([via, mode, trace.0.lock().unwrap().1, result]));
        }
    }
    if let Some(dir) = std::env::var_os("RESULTS") {
        std::fs::write(
            std::path::PathBuf::from(dir).join("rust-local.json"),
            serde_json::to_vec(&rows).unwrap(),
        )
        .unwrap();
    }
}
fn local_context(name: &str) -> ActivityContext {
    let mut ctx = context(DEFAULT_WORKER_TASK_QUEUE, name);
    ctx.info.workflow_type = WORKFLOW_V2.into();
    ctx.info.is_local = true;
    ctx
}
#[tokio::test(start_paused = true)]
async fn scope_and_stall() {
    let trace = Arc::new(Trace::default());
    let registry = registry(&trace, MemoryClient::new());
    for i in 0..10 {
        let mut ctx = local_context(VERIFY);
        let mut body = verification();
        match i {
            0 => ctx.info.is_local = false,
            1 => ctx.info.workflow_type = "force-replication".into(),
            2 => ctx.info.task_queue = MIGRATION_ACTIVITY_TASK_QUEUE.into(),
            3 => body["NamespaceID"] = json!("foreign"),
            4 => body["Namespace"] = json!("other"),
            5 => body["TargetClusterName"] = json!("other"),
            6 => body["TargetClusterEndpoint"] = json!("foreign"),
            7 => ctx.cancel.cancel(),
            8 => {
                ctx.info.activity_type = SHARDED.into();
                body = input();
            }
            _ => {
                ctx.info.activity_type = CLASSIC.into();
                ctx.info.workflow_type = "other".into();
                body = input();
            }
        }
        assert!(
            registry
                .dispatch_for_test(ctx, Some(value::single(value::json(&body))))
                .await
                .unwrap()
                .is_err()
        );
    }
    assert!(trace.0.lock().unwrap().1.is_empty());
    let mut ctx = local_context(CLASSIC);
    ctx.info.heartbeat_details = Some(value::single(value::json(&3)));
    let (tx, rx) = tokio::sync::watch::channel(None);
    ctx.heartbeat = Some(tx);
    registry
        .dispatch_for_test(ctx, Some(value::single(value::json(&input()))))
        .await
        .unwrap()
        .unwrap();
    assert!(rx.borrow().is_none());
    assert_eq!(trace.0.lock().unwrap().1.len(), 4);
    trace.0.lock().unwrap().0 = "stalled";
    let mut body = verification();
    body["VerifyInterval"] = json!(901000000000u64);
    let error = registry
        .dispatch_for_test(
            local_context(VERIFY),
            Some(value::single(value::json(&body))),
        )
        .await
        .unwrap()
        .unwrap_err();
    assert!(error.application_info().unwrap().non_retryable);
    assert!(error.failure().message.contains("third"));
}
