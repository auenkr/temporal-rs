//! Test-only loopback frontend. Its only source of work is the guarded family fixture.
use super::*;
use prost::Message;
use serde_json::{Value, json};
use temporal_proto::temporal::api::{
    command::v1::{Command, command::Attributes as Attr},
    history::v1::history_event::Attributes as Event,
    workflowservice::v1::{
        workflow_service_server::{WorkflowService, WorkflowServiceServer},
        *,
    },
};
use temporal_rpc::client::{Connection, Target};
use temporal_workflow::worker::{self, Frontend, WorkerConfig};
use tokio::{
    net::TcpListener,
    sync::{Mutex as AsyncMutex, mpsc},
};
use tokio_util::sync::CancellationToken;
use tonic::{
    Request, Response, Status,
    transport::{Server, server::TcpIncoming},
};

const QUEUE: &str = "fixture";
const ACTIVITIES: &str = "temporal-sys-delete-namespace-activity-tq";
const ENSURE: &str = "EnsureNoExecutionsAdvVisibilityActivity";

enum Report {
    Workflow(RespondWorkflowTaskCompletedRequest),
    Activity(RespondActivityTaskCompletedRequest),
    Failed(RespondActivityTaskFailedRequest),
    Shutdown(String),
}

struct Mock {
    tasks: AsyncMutex<mpsc::Receiver<PollWorkflowTaskQueueResponse>>,
    activities: AsyncMutex<mpsc::Receiver<PollActivityTaskQueueResponse>>,
    reports: mpsc::UnboundedSender<Report>,
}

#[tonic::async_trait]
impl WorkflowService for Mock {
    async fn get_system_info(
        &self,
        _: Request<GetSystemInfoRequest>,
    ) -> Result<Response<GetSystemInfoResponse>, Status> {
        let mut info = GetSystemInfoResponse::default();
        info.capabilities.get_or_insert_default().sdk_metadata = true;
        Ok(Response::new(info))
    }

    async fn describe_namespace(
        &self,
        r: Request<DescribeNamespaceRequest>,
    ) -> Result<Response<DescribeNamespaceResponse>, Status> {
        assert_eq!(r.into_inner().namespace, EVAL_NAMESPACE);
        Ok(Response::new(Default::default()))
    }

    async fn poll_workflow_task_queue(
        &self,
        r: Request<PollWorkflowTaskQueueRequest>,
    ) -> Result<Response<PollWorkflowTaskQueueResponse>, Status> {
        let r = r.into_inner();
        assert_eq!(r.namespace, EVAL_NAMESPACE);
        let q = r.task_queue.unwrap();
        assert!(q.name == QUEUE || q.normal_name == QUEUE);
        Ok(Response::new(self.tasks.lock().await.recv().await.unwrap()))
    }

    async fn poll_activity_task_queue(
        &self,
        r: Request<PollActivityTaskQueueRequest>,
    ) -> Result<Response<PollActivityTaskQueueResponse>, Status> {
        let r = r.into_inner();
        assert_eq!(r.namespace, EVAL_NAMESPACE);
        assert_eq!(r.task_queue.unwrap().name, ACTIVITIES);
        Ok(Response::new(
            self.activities.lock().await.recv().await.unwrap(),
        ))
    }

    async fn respond_workflow_task_completed(
        &self,
        r: Request<RespondWorkflowTaskCompletedRequest>,
    ) -> Result<Response<RespondWorkflowTaskCompletedResponse>, Status> {
        self.reports.send(Report::Workflow(r.into_inner())).unwrap();
        Ok(Response::new(Default::default()))
    }

    async fn respond_activity_task_completed(
        &self,
        r: Request<RespondActivityTaskCompletedRequest>,
    ) -> Result<Response<RespondActivityTaskCompletedResponse>, Status> {
        self.reports.send(Report::Activity(r.into_inner())).unwrap();
        Ok(Response::new(Default::default()))
    }

    async fn respond_activity_task_failed(
        &self,
        r: Request<RespondActivityTaskFailedRequest>,
    ) -> Result<Response<RespondActivityTaskFailedResponse>, Status> {
        self.reports.send(Report::Failed(r.into_inner())).unwrap();
        Ok(Response::new(Default::default()))
    }

    async fn shutdown_worker(
        &self,
        r: Request<ShutdownWorkerRequest>,
    ) -> Result<Response<ShutdownWorkerResponse>, Status> {
        let r = r.into_inner();
        assert_eq!(r.namespace, EVAL_NAMESPACE);
        self.reports.send(Report::Shutdown(r.task_queue)).unwrap();
        Ok(Response::new(Default::default()))
    }
}

fn remote_mocks(errors: i64, block_first: bool) -> Arc<Registry> {
    use std::sync::atomic::{AtomicBool, Ordering};

    let mut registry = Registry::new();
    for name in [executions::DELETE_PAGE, ENSURE] {
        let pending = AtomicBool::new(block_first);
        registry.activity(name, move |ctx, input| {
            let blocked = name == ENSURE && pending.swap(false, Ordering::SeqCst);
            async move {
                assert_eq!(ctx.info.namespace, EVAL_NAMESPACE);
                assert_eq!(ctx.info.task_queue, ACTIVITIES);
                assert!(!ctx.info.is_local);
                let args: Vec<Value> = input
                    .unwrap()
                    .payloads
                    .iter()
                    .map(|p| value::from_json(Some(p)).unwrap())
                    .collect();
                if name == executions::DELETE_PAGE {
                    assert_eq!(args[0]["NamespaceID"], "abcde123");
                    assert_eq!(args[0]["Namespace"], "fixture-deleted-abcde");
                    let counts = json!({"SuccessCount":5-errors,"ErrorCount":errors});
                    return Ok(Some(value::single(value::json(&counts))));
                }
                assert_eq!(
                    json!(args),
                    json!(["abcde123", "fixture-deleted-abcde", errors])
                );
                if blocked {
                    return Err(Error::application("blocked", "NoProgress", true)
                        .with_details(value::single(value::json(&errors))));
                }
                Ok(None)
            }
        });
    }
    Arc::new(registry)
}

// Each live local marker has its own wall-clock timestamp.
fn normalized(mut commands: Vec<Command>) -> Vec<Command> {
    for command in &mut commands {
        if let Some(Attr::RecordMarkerCommandAttributes(m)) = &mut command.attributes
            && m.marker_name == "LocalActivity"
        {
            let data = m.details.get_mut("data").unwrap();
            let mut fields: Value = value::from_json(value::first(Some(data))).unwrap();
            assert!(fields["ReplayTime"].is_string());
            fields["ReplayTime"] = Value::Null;
            *data = value::single(value::json(&fields));
        }
    }
    commands
}

async fn scenario(case: usize, errors: i64, blocked: bool) {
    let dir = std::path::PathBuf::from(std::env::var_os("FAMILY_TASKS").unwrap());
    let calls = Arc::new(Mutex::new(Vec::new()));
    let family = OfflineFamily::register(
        EVAL_NAMESPACE,
        Some(MockProviders {
            execution_count: 5,
            calls: calls.clone(),
        }),
    )
    .unwrap();
    let (tasks, rx) = mpsc::channel(1);
    let (activities, arx) = mpsc::channel(1);
    let (tx, mut reports) = mpsc::unbounded_channel();
    let mock = Mock {
        tasks: AsyncMutex::new(rx),
        activities: AsyncMutex::new(arx),
        reports: tx,
    };
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let stop = CancellationToken::new();
    let server = tokio::spawn(
        Server::builder()
            .add_service(WorkflowServiceServer::new(mock))
            .serve_with_incoming(TcpIncoming::from(listener)),
    );
    let connection =
        Connection::new(Target::Host(address.to_string()), Default::default()).unwrap();
    let mut workers = Vec::new();
    for (queue, registry) in [
        (QUEUE, family.0),
        (ACTIVITIES, remote_mocks(errors, blocked)),
    ] {
        let mut config = WorkerConfig::new(EVAL_NAMESPACE, queue, queue);
        config.workflow_pollers = usize::from(queue == QUEUE);
        config.activity_pollers = usize::from(queue == ACTIVITIES);
        config.concurrent_workflow_tasks = 1;
        config.concurrent_activities = 1;
        workers.push(tokio::spawn(worker::run(
            Frontend::new(connection.clone()),
            config,
            registry,
            stop.clone(),
        )));
    }
    let mut pending = None;
    let mut delivered = Vec::new();
    // The direct driver first rejects one invalid input for each workflow.
    let start = 3 + case * 8;
    let first = if case == 0 { 0 } else { start };
    for index in first..start + 8 {
        let mut task = PollWorkflowTaskQueueResponse::decode(
            std::fs::read(dir.join(format!("{index}.task")))
                .unwrap()
                .as_slice(),
        )
        .unwrap();
        let mut expected = RespondWorkflowTaskCompletedRequest::decode(
            std::fs::read(dir.join(format!("{index}.reply")))
                .unwrap()
                .as_slice(),
        )
        .unwrap();
        let token = bytes::Bytes::from(format!("workflow-{index}"));
        task.task_token = token.clone();
        let execution = task.workflow_execution.as_mut().unwrap();
        execution.run_id = format!("run-{}", execution.workflow_id);
        let execution = execution.clone();
        let kind = task.workflow_type.clone();
        if let Some(report) = pending.take() {
            let mut consumed = false;
            for event in &mut task.history.as_mut().unwrap().events {
                match (&mut event.attributes, &report) {
                    (Some(Event::ActivityTaskCompletedEventAttributes(a)), Report::Activity(r)) => {
                        assert_eq!(a.result, r.result);
                        a.result = r.result.clone();
                        consumed = true;
                    }
                    (Some(Event::ActivityTaskFailedEventAttributes(a)), Report::Failed(r)) => {
                        assert_eq!(a.failure, r.failure);
                        a.failure = r.failure.clone();
                        consumed = true;
                    }
                    _ => {}
                }
            }
            assert!(consumed);
        }
        tasks.send(task).await.unwrap();
        let Report::Workflow(reply) = reports.recv().await.unwrap() else {
            panic!("expected workflow response")
        };
        assert_eq!(reply.namespace, EVAL_NAMESPACE);
        assert_eq!(reply.task_token, token);
        if index < 3 {
            assert!(calls.lock().unwrap().is_empty());
            assert_eq!(reply.commands.len(), 1);
            assert!(matches!(
                reply.commands[0].attributes,
                Some(Attr::FailWorkflowExecutionCommandAttributes(_))
            ));
        }
        // The runtime requests eager visibility checks. The worker must clear
        // that request before sending a command to a different task queue.
        for cmd in &mut expected.commands {
            if let Some(Attr::ScheduleActivityTaskCommandAttributes(a)) = &mut cmd.attributes {
                let name = &a.activity_type.as_ref().unwrap().name;
                assert_eq!(a.request_eager_execution, name == ENSURE);
                assert_eq!(a.task_queue.as_ref().unwrap().name, ACTIVITIES);
                a.request_eager_execution = false;
            }
        }
        assert_eq!(
            normalized(reply.commands.clone()),
            normalized(expected.commands),
            "turn {index}"
        );
        for cmd in reply.commands {
            if let Some(Attr::ScheduleActivityTaskCommandAttributes(a)) = cmd.attributes {
                assert!(!a.request_eager_execution);
                assert_eq!(a.task_queue.unwrap().name, ACTIVITIES);
                let name = a.activity_type.as_ref().unwrap().name.clone();
                let token = bytes::Bytes::from(format!("activity-{index}"));
                activities
                    .send(PollActivityTaskQueueResponse {
                        task_token: token.clone(),
                        activity_id: a.activity_id,
                        activity_type: a.activity_type,
                        input: a.input,
                        workflow_namespace: EVAL_NAMESPACE.into(),
                        workflow_execution: Some(execution.clone()),
                        workflow_type: kind.clone(),
                        start_to_close_timeout: a.start_to_close_timeout,
                        attempt: 1,
                        ..Default::default()
                    })
                    .await
                    .unwrap();
                let report = reports.recv().await.unwrap();
                let (namespace, returned) = match &report {
                    Report::Activity(r) => (&r.namespace, &r.task_token),
                    Report::Failed(r) if blocked && name == ENSURE => (&r.namespace, &r.task_token),
                    _ => panic!("unexpected activity response"),
                };
                assert_eq!(namespace, EVAL_NAMESPACE);
                assert_eq!(returned, &token);
                assert!(pending.replace(report).is_none());
                delivered.push(name);
            }
        }
    }
    assert!(pending.is_none());
    assert_eq!(delivered, [executions::DELETE_PAGE, ENSURE]);
    let mut expected = LOCAL_ACTIVITIES[..7].to_vec();
    expected.extend([
        "CountExecutionsAdvVisibilityActivity",
        executions::NEXT_PAGE,
    ]);
    if !blocked {
        expected.push("DeleteNamespaceActivity");
    }
    assert_eq!(*calls.lock().unwrap(), expected);
    stop.cancel();
    for handle in workers {
        handle.await.unwrap().unwrap();
    }
    let mut queues = Vec::new();
    for _ in 0..2 {
        let Report::Shutdown(queue) = reports.recv().await.unwrap() else {
            panic!("expected shutdown")
        };
        queues.push(queue);
    }
    queues.sort();
    assert_eq!(queues, [QUEUE, ACTIVITIES]);
    assert!(reports.try_recv().is_err());
    connection.close();
    server.abort();
    println!(
        "case={case} workflow completions=8 mock activity replies=2 blocked={blocked} stopped={queues:?}"
    );
}

#[tokio::test]
#[ignore = "uses the guarded Actions fixture only"]
async fn isolated_service_dispatch() {
    assert_eq!(std::env::var("GITHUB_ACTIONS").unwrap(), "true");
    for (case, (errors, blocked)) in [(0, false), (1, false), (1, true)].into_iter().enumerate() {
        tokio::time::timeout(
            std::time::Duration::from_secs(30),
            scenario(case, errors, blocked),
        )
        .await
        .expect("mock service dispatch timeout");
    }
}

#[cfg(test)]
mod go_history;
