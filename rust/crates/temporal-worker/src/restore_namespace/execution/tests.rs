use super::*;
use async_trait::async_trait;
use std::sync::Mutex;
use temporal_common::metrics::{Capture, RecordedValue};
use temporal_common::quotas::SimpleRateLimiter;
use temporal_proto::temporal::server::api::{
    adminservice::v1::{RefreshWorkflowTasksResponse, admin_service_server::AdminService},
    persistence::v1::{NamespaceDetail, NamespaceInfo, NamespaceReplicationConfig},
};
use tonic::{Request, Response, Status};

const VERSION: i64 = 9_007_199_254_740_993;

#[derive(Default)]
struct Trace {
    reads: usize,
    calls: Vec<String>,
}

struct Fixture {
    mode: &'static str,
    trace: Mutex<Trace>,
    stop: CancellationToken,
}

#[async_trait]
impl Lookup for Fixture {
    async fn lookup(&self, id: &str) -> Result<Arc<Namespace>, ServiceError> {
        assert_eq!(id, "ns-id");
        let mut trace = self.trace.lock().unwrap();
        trace.reads += 1;
        assert!(trace.reads <= 12);
        if self.mode == "lookup" && trace.reads == 1 {
            return Err(ServiceError::unavailable("registry"));
        }
        let mut clusters = vec!["standby".to_owned(), "active".to_owned()];
        if matches!(self.mode, "removed" | "dial-removed") && trace.reads >= 3 {
            clusters.remove(0);
        }
        let detail = NamespaceDetail {
            info: Some(NamespaceInfo {
                id: id.into(),
                name: "ns".into(),
                ..Default::default()
            }),
            replication_config: Some(NamespaceReplicationConfig {
                active_cluster_name: if self.mode == "switch-active" && trace.reads >= 2 {
                    "standby"
                } else {
                    "active"
                }
                .into(),
                clusters,
                ..Default::default()
            }),
            config_version: VERSION,
            ..Default::default()
        };
        Ok(Arc::new(Namespace::new(detail, true, 1)))
    }
}

struct Admin(Arc<Fixture>, String);

#[async_trait]
impl AdminService for Admin {
    async fn refresh_workflow_tasks(
        &self,
        req: Request<RefreshWorkflowTasksRequest>,
    ) -> Result<Response<RefreshWorkflowTasksResponse>, Status> {
        let caller = CallerInfo::from_metadata(req.metadata());
        assert_eq!(caller.name, "ns");
        assert_eq!(caller.kind, "preemptable");
        assert!(caller.origin.is_empty());
        let req = req.into_inner();
        assert_eq!(req.namespace_id, "ns-id");
        assert_eq!(req.min_namespace_config_version, VERSION);
        assert_eq!(req.archetype_id, 77);
        assert!(req.archetype.is_empty());
        let ex = req.execution.unwrap();
        assert_eq!(ex.workflow_id, "wf");
        assert_eq!(ex.run_id, "run");
        let mut trace = self.0.trace.lock().unwrap();
        let first = !trace.calls.contains(&self.1);
        trace.calls.push(self.1.clone());
        match (self.0.mode, self.1.as_str()) {
            ("invalid" | "retry-after-skip", "active") | ("both", _) => {
                Err(Status::invalid_argument("bad execution"))
            }
            ("loss", "standby") => Err(Status::data_loss("bad data")),
            ("gone", "active") => Err(ServiceError::not_found("gone").into()),
            ("namespace", "active") if first => Err(ServiceError::namespace_not_found("ns").into()),
            ("cancel", _) => {
                self.0.stop.cancel();
                Err(Status::unavailable("down"))
            }
            ("retry-both", _)
            | ("retry" | "switch-active", "active")
            | ("removed" | "retry-after-skip", "standby")
                if first =>
            {
                Err(Status::unavailable("down"))
            }
            ("backoff", "active") if trace.calls.len() <= 8 => Err(Status::unavailable("down")),
            _ => Ok(Response::new(RefreshWorkflowTasksResponse::default())),
        }
    }
}

#[tokio::test(start_paused = true)]
async fn refresh_trace() {
    let mut out = String::new();
    let mut counters = String::new();
    for mode in [
        "ok",
        "gone",
        "invalid",
        "loss",
        "both",
        "retry",
        "retry-both",
        "retry-after-skip",
        "lookup",
        "removed",
        "namespace",
        "cancel",
        "dial-retry",
        "dial-removed",
        "switch-active",
        "backoff",
    ] {
        let f = Arc::new(Fixture {
            mode,
            trace: Mutex::default(),
            stop: CancellationToken::new(),
        });
        let client = f.clone();
        let capture = Arc::new(Capture::default());
        let worker = ExecutionRefresher {
            metrics: capture.handler(),
            registry: f.clone(),
            admin: Arc::new(move |target| {
                if mode.starts_with("dial-") {
                    let mut trace = client.trace.lock().unwrap();
                    let call = format!("dial-{target}");
                    let down = target == "standby" && !trace.calls.contains(&call);
                    trace.calls.push(call);
                    if down {
                        return Err(ServiceError::unavailable("no connection"));
                    }
                }
                Ok(Arc::new(Admin(client.clone(), target.into())))
            }),
            limiter: Arc::new(SimpleRateLimiter::new(1000.0, 100)),
        };
        let job = Job {
            namespace_id: "ns-id".into(),
            restore_id: "restore-1".into(),
            restore_version: VERSION,
        };
        let ex = WorkflowExecution {
            workflow_id: "wf".into(),
            run_id: "run".into(),
        };
        let start = tokio::time::Instant::now();
        let result = worker.refresh(&job, &ex, 77, &f.stop).await;
        let elapsed = start.elapsed().as_secs();
        let mut metrics = Vec::new();
        for r in capture.recordings() {
            assert_eq!(r.value, RecordedValue::Counter(1));
            assert_eq!(r.tags.len(), 1);
            metrics.push(format!("{}:{}", r.name, r.tags["target_cluster"]));
        }
        metrics.sort();
        if mode == "backoff" {
            assert_eq!(metrics, vec!["namespace_restore_refresh_failure:active"; 8]);
            assert_eq!(elapsed, 1 + 2 + 4 + 8 + 16 + 32 + 60 + 60);
            assert!(!result.unwrap());
            continue;
        }
        if mode == "retry-both" {
            assert_eq!(elapsed, 2);
        }
        let canceled = result.as_ref().is_err_and(|e| e.is_canceled());
        counters.push_str(&format!("{mode} [{}]\n", metrics.join(",")));
        assert_eq!(canceled, mode == "cancel");
        let skipped = if canceled { false } else { result.unwrap() };
        let trace = f.trace.lock().unwrap();
        out.push_str(&format!(
            "{mode} {} {} {skipped} {canceled}\n",
            trace.reads,
            trace.calls.join(",")
        ));
    }
    assert!(out.contains("gone 3 active,standby false false"));
    assert!(out.contains("both 3 active,standby true false"));
    assert!(out.contains("removed 3 active,standby false false"));
    assert!(
        out.contains(
            "dial-retry 4 dial-active,active,dial-standby,dial-standby,standby false false"
        )
    );
    assert!(out.contains("dial-removed 3 dial-active,active,dial-standby false false"));
    assert!(out.contains("switch-active 4 active,standby,active false false"));
    if let Ok(dir) = std::env::var("RESTORE_RESULTS") {
        std::fs::write(
            std::path::Path::new(&dir).join("rust-counters.txt"),
            counters,
        )
        .unwrap();
        std::fs::write(std::path::Path::new(&dir).join("rust-refresh.txt"), out).unwrap();
    }
}
