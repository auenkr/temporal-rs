use super::*;
use crate::restore_namespace::{COMPLETE, WORKFLOW, register};
use std::sync::Mutex;
use temporal_proto::temporal::server::api::{
    adminservice::v1::{CloseNamespaceRestoreResponse, admin_service_server::AdminService},
    persistence::v1::{
        NamespaceDetail, NamespaceInfo, NamespaceReplicationConfig, NamespaceRestoreInfo,
    },
};
use temporal_workflow::{ActivityInfo, Duration, value};
use tonic::{Request, Response, Status};

#[derive(Default)]
struct Trace {
    reads: usize,
    target: Option<String>,
    state: i32,
}

struct Fixture(&'static str, Mutex<Trace>);

#[async_trait]
impl Lookup for Fixture {
    async fn lookup(&self, id: &str) -> Result<Arc<Namespace>, ServiceError> {
        assert_eq!(id, "ns-id");
        let mut trace = self.1.lock().unwrap();
        trace.reads += 1;
        let mut r = NamespaceRestoreInfo {
            restore_id: "restore-1".into(),
            state: State::Running as i32,
            ..Default::default()
        };
        match self.0 {
            "missing" => return Err(ServiceError::namespace_not_found("ns")),
            "lookup" | "first-error" if trace.reads == 1 || self.0 == "lookup" => {
                return Err(ServiceError::unavailable("down"));
            }
            "completed" => r.state = State::Completed as i32,
            "failed" => r.state = State::Failed as i32,
            "superseded" => r.restore_id = "other".into(),
            "changed" if trace.reads == 2 => r.restore_id = "other".into(),
            _ => {}
        }
        let detail = NamespaceDetail {
            info: Some(NamespaceInfo {
                id: id.into(),
                name: "ns".into(),
                restore_info: (self.0 != "absent").then_some(r),
                ..Default::default()
            }),
            replication_config: Some(NamespaceReplicationConfig {
                active_cluster_name: "active".into(),
                ..Default::default()
            }),
            config_version: if matches!(self.0, "behind" | "completed") {
                9
            } else {
                10
            },
            ..Default::default()
        };
        Ok(Arc::new(Namespace::new(detail, true, 1)))
    }
}

#[async_trait]
impl RefreshExecutions for Fixture {
    async fn refresh(&self, _: ActivityContext, _: Job) -> Result<Stats, Error> {
        panic!("completion must not refresh")
    }
}

#[async_trait]
impl AdminService for Fixture {
    async fn close_namespace_restore(
        &self,
        req: Request<CloseNamespaceRestoreRequest>,
    ) -> Result<Response<CloseNamespaceRestoreResponse>, Status> {
        let req = req.into_inner();
        assert_eq!(req.namespace_id, "ns-id");
        assert_eq!(req.restore_id, "restore-1");
        self.1.lock().unwrap().state = req.state;
        match self.0 {
            "close-race" | "failover-race" => Err(Status::failed_precondition("superseded")),
            "unavailable" | "failover-down" => Err(Status::unavailable("down")),
            _ => Ok(Response::new(CloseNamespaceRestoreResponse {})),
        }
    }
}

#[tokio::test]
async fn completion_trace() {
    let mut out = String::new();
    for mode in [
        "ok",
        "completed",
        "failed",
        "superseded",
        "missing",
        "behind",
        "lookup",
        "first-error",
        "close-race",
        "unavailable",
        "failover",
        "failover-race",
        "failover-down",
        "changed",
        "absent",
    ] {
        let fixture = Arc::new(Fixture(mode, Mutex::default()));
        let client = fixture.clone();
        let provider = Provider {
            registry: fixture.clone(),
            admin: Arc::new(move |target| {
                assert!(
                    client
                        .1
                        .lock()
                        .unwrap()
                        .target
                        .replace(target.into())
                        .is_none()
                );
                Ok(client.clone())
            }),
            current: if mode.starts_with("failover") {
                "standby"
            } else {
                "active"
            }
            .into(),
            refresh: Refresh::Injected(fixture.clone()),
        };
        let mut registry = temporal_workflow::Registry::new();
        register(&mut registry, Arc::new(provider));
        let ctx = ActivityContext {
            cancel: Default::default(),
            heartbeat: None,
            info: ActivityInfo {
                activity_id: "1".into(),
                activity_type: COMPLETE.into(),
                namespace: "evals-restore-completion".into(),
                task_queue: "default-worker-tq".into(),
                attempt: 1,
                workflow_type: WORKFLOW.into(),
                workflow_execution: Default::default(),
                scheduled_time: Default::default(),
                started_time: Default::default(),
                deadline: Default::default(),
                heartbeat_timeout: Duration::ZERO,
                is_local: false,
                heartbeat_details: None,
            },
        };
        let job = Job {
            namespace_id: "ns-id".into(),
            restore_id: "restore-1".into(),
            restore_version: 10,
        };
        let input = Some(value::single(value::json(&job)));
        let outcome = match registry.dispatch_for_test(ctx, input).await.unwrap() {
            Ok(None) => "ok".to_owned(),
            Ok(Some(_)) => panic!("unexpected completion payload"),
            Err(e) if e.is_retryable(&[]) => "retry".to_owned(),
            Err(e) => format!(
                "{}/{}",
                e.application_info().unwrap().r#type,
                e.failure().message
            ),
        };
        let trace = fixture.1.lock().unwrap();
        let target = trace.target.as_deref().unwrap_or("-");
        out.push_str(&format!(
            "{mode} {} {target} {} {outcome}\n",
            trace.reads, trace.state
        ));
    }
    assert!(out.contains("completed 1 - 0 ok\n"));
    assert!(out.contains("ok 2 active 2 ok\n"));
    assert!(out.contains("failover 2 active 3 NamespaceRestoreStopped/"));
    assert!(out.contains("changed 2 - 0 NamespaceRestoreStopped/"));
    assert!(out.contains("unavailable 2 active 2 retry\n"));
    if let Ok(dir) = std::env::var("RESTORE_RESULTS") {
        std::fs::write(std::path::Path::new(&dir).join("rust.txt"), out).unwrap();
    }
}
