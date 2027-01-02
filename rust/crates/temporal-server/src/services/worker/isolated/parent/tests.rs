use super::*;
use std::time::Duration;
use temporal_proto::temporal::{
    api::workflowservice::v1::{
        workflow_service_server::{WorkflowService, WorkflowServiceServer},
        *,
    },
    server::api::persistence::v1::{NamespaceDetail, NamespaceInfo},
};
use temporal_rpc::client::{Connection, Target};
use temporal_worker::per_namespace::Allocation;
use tokio::sync::mpsc;
use tonic::{
    Request, Response, Status,
    transport::{Server, server::TcpIncoming},
};

const NS: &str = "evals-parent-12345678-1234-4234-8234-123456789abc";
const PIN: &str = "12345678-1234-4234-8234-123456789abd";
const OWNER: &str = "temporal-system@127.0.0.1:7239";
const Q: &str = parent_close::TASK_QUEUE;

#[test]
fn exclusive_parent_scope() {
    let enabled = |name: &str, id: &str, other: &str| {
        is_enabled(|key| match key {
            NAME => Some(name.into()),
            ID => Some(id.into()),
            _ if key == other => Some(format!("evals-{PIN}")),
            _ => None,
        })
    };
    assert!(enabled(NS, PIN, ""));
    for name in [
        "temporal-system",
        "default",
        "evals-parent-*",
        "",
        "evals-parent-",
    ] {
        assert!(!enabled(name, PIN, ""));
    }
    for id in ["", "*", "00000000-0000-0000-0000-000000000000"] {
        assert!(!enabled(NS, id, ""));
    }
    for key in [BATCH_NAMESPACE, BATCH_NAMESPACES, BATCH_NAMESPACE_ID] {
        assert!(!enabled(NS, PIN, key));
    }
    for key in [
        "TEMPORAL_WORKER_GLOBAL_EVAL_NAMESPACE",
        "TEMPORAL_WORKER_NAMESPACE_REPLICATION",
        "TEMPORAL_WORKER_FRONTEND_URL",
        "TEMPORAL_WORKER_BATCH_PAGE_SIZE",
    ] {
        assert!(!allowed_key(key));
    }
    assert!(!is_enabled(|k| (k == NAME).then(|| NS.to_owned())));
    assert!(!is_enabled(|k| (k == ID).then(|| PIN.to_owned())));
}

struct Offline;
#[tonic::async_trait]
impl HistoryService for Offline {}

struct Fake {
    events: mpsc::UnboundedSender<String>,
    fail: bool,
}

#[tonic::async_trait]
impl WorkflowService for Fake {
    async fn get_system_info(
        &self,
        _: Request<GetSystemInfoRequest>,
    ) -> Result<Response<GetSystemInfoResponse>, Status> {
        self.events.send("info".into()).unwrap();
        if self.fail {
            return Err(Status::invalid_argument("fixture refusal"));
        }
        Ok(Response::new(Default::default()))
    }
    async fn describe_namespace(
        &self,
        r: Request<DescribeNamespaceRequest>,
    ) -> Result<Response<DescribeNamespaceResponse>, Status> {
        self.events.send(r.into_inner().namespace).unwrap();
        Ok(Response::new(Default::default()))
    }
    async fn poll_workflow_task_queue(
        &self,
        r: Request<PollWorkflowTaskQueueRequest>,
    ) -> Result<Response<PollWorkflowTaskQueueResponse>, Status> {
        let r = r.into_inner();
        let queue = r.task_queue.unwrap().name;
        self.events
            .send(format!("workflow {} {} {queue}", r.namespace, r.identity))
            .unwrap();
        std::future::pending().await
    }
    async fn poll_activity_task_queue(
        &self,
        r: Request<PollActivityTaskQueueRequest>,
    ) -> Result<Response<PollActivityTaskQueueResponse>, Status> {
        let r = r.into_inner();
        self.events
            .send(format!(
                "activity {} {} {}",
                r.namespace,
                r.identity,
                r.task_queue.unwrap().name
            ))
            .unwrap();
        std::future::pending().await
    }
    async fn shutdown_worker(
        &self,
        r: Request<ShutdownWorkerRequest>,
    ) -> Result<Response<ShutdownWorkerResponse>, Status> {
        let r = r.into_inner();
        self.events
            .send(format!(
                "stop {} {} {} {:?}",
                r.namespace, r.identity, r.task_queue, r.task_queue_types
            ))
            .unwrap();
        Ok(Response::new(Default::default()))
    }
}

fn namespace(id: &str, global: bool) -> Arc<Namespace> {
    Arc::new(Namespace::new(
        NamespaceDetail {
            info: Some(NamespaceInfo {
                name: NS.into(),
                id: id.into(),
                ..Default::default()
            }),
            ..Default::default()
        },
        global,
        1,
    ))
}

async fn exercise(fail: bool, rows: &mut Vec<String>) {
    let (events, mut rx) = mpsc::unbounded_channel();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let target = Target::Host(listener.local_addr().unwrap().to_string());
    let server = tokio::spawn(
        Server::builder()
            .add_service(WorkflowServiceServer::new(Fake { events, fail }))
            .serve_with_incoming(TcpIncoming::from(listener)),
    );
    let mut runtime = Parent {
        name: NS.into(),
        id: PIN.into(),
        current: Box::new(|_| Some(PIN.into())),
        identity: OWNER.into(),
        frontend: Frontend::new(Connection::new(target, Default::default()).unwrap()),
        config: Collection::noop(),
        history: Arc::new(Offline),
        metrics: Handler::noop(),
    };
    let ns = namespace(PIN, false);
    let plan = WorkerPlan::new(
        NS,
        "local",
        Allocation { local: 1, total: 1 },
        &Default::default(),
    )
    .unwrap();
    let mut bad = plan.clone();
    bad.allocation.total = 2;
    assert!(runtime.compose(&ns, &[Q], &bad).is_err());
    assert!(
        runtime
            .compose(&namespace("other", false), &[Q], &plan)
            .is_err()
    );
    assert!(runtime.compose(&namespace(PIN, true), &[Q], &plan).is_err());
    for names in [vec![], vec![Q, Q], vec!["global"], vec!["batcher"]] {
        assert!(runtime.compose(&ns, &names, &plan).is_err());
    }
    runtime.current = Box::new(|_| Some("replacement".into()));
    assert!(runtime.compose(&ns, &[Q], &plan).is_err());
    runtime.current = Box::new(|_| Some(PIN.into()));
    let components = runtime.components(&ns);
    let (config, registry) = runtime.compose(&ns, &components, &plan).unwrap();
    rows.push(format!(
        "{} options {} {} {} {} {}",
        config.task_queue,
        config.identity,
        config.workflow_pollers,
        config.activity_pollers,
        config.concurrent_workflow_tasks,
        config.concurrent_activities
    ));
    rows.extend(
        registry
            .workflow_names()
            .map(|name| format!("{Q} workflow {name}")),
    );
    rows.extend(
        registry
            .activity_names()
            .map(|name| format!("{Q} activity {name}")),
    );
    let stop = CancellationToken::new();
    let child = stop.clone();
    let run = tokio::spawn(async move { runtime.run(ns, components, plan, child).await });
    assert_eq!(rx.recv().await.unwrap(), "info");
    if fail {
        let err = run.await.unwrap().unwrap_err();
        assert!(format!("{err:?}").contains("fixture refusal"));
        rows.push(format!("{Q} rejected"));
    } else {
        assert_eq!(rx.recv().await.unwrap(), NS);
        let mut polls = Vec::new();
        for _ in 0..config.workflow_pollers + config.activity_pollers {
            polls.push(rx.recv().await.unwrap());
        }
        assert_eq!(
            polls
                .iter()
                .filter(|p| **p == format!("activity {NS} {OWNER} {Q}"))
                .count(),
            4
        );
        assert!(polls.contains(&format!("workflow {NS} {OWNER} {Q}")));
        assert!(
            polls
                .iter()
                .all(|p| p == &format!("activity {NS} {OWNER} {Q}")
                    || p == &format!("workflow {NS} {OWNER} {Q}")
                    || p.starts_with(&format!("workflow {NS} {OWNER} {OWNER}:")))
        );
        rows.push(format!("{Q} start"));
        stop.cancel();
        run.await.unwrap().unwrap();
        assert_eq!(
            rx.recv().await.unwrap(),
            format!("stop {NS} {OWNER} {Q} [1, 2]")
        );
        rows.push(format!("{Q} stop"));
    }
    assert!(rx.try_recv().is_err());
    server.abort();
    let _ = server.await;
}

#[tokio::test]
async fn parent_queue_lifecycle() {
    let mut rows = Vec::new();
    for fail in [false, true] {
        tokio::time::timeout(Duration::from_secs(20), exercise(fail, &mut rows))
            .await
            .unwrap();
    }
    if let Some(dir) = std::env::var_os("QUEUE_RESULTS") {
        std::fs::write(
            std::path::PathBuf::from(dir).join("rust.txt"),
            rows.join("\n") + "\n",
        )
        .unwrap();
    }
}
