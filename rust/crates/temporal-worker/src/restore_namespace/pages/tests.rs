use super::*;
use crate::restore_namespace::{REFRESH, RestoreActivities, WORKFLOW, completion::Lookup};
use std::sync::{
    Mutex,
    atomic::{AtomicUsize, Ordering},
};
use temporal_common::headers::current_caller;
use temporal_proto::temporal::{
    api::{
        common::v1::{Payloads, SearchAttributes, WorkflowExecution},
        enums::v1::NamespaceRestoreState as State,
    },
    server::api::{
        adminservice::v1::{
            CloseNamespaceRestoreRequest, CloseNamespaceRestoreResponse,
            RefreshWorkflowTasksRequest, RefreshWorkflowTasksResponse,
            admin_service_server::AdminService,
        },
        persistence::v1::{
            NamespaceDetail, NamespaceInfo, NamespaceReplicationConfig, NamespaceRestoreInfo,
        },
    },
};
use temporal_workflow::ActivityInfo;
use tokio::sync::watch;
use tonic::{Request, Response, Status};

const TOKEN: &[u8] = &[0, 255, 193, 17];
const ID: &str = "ns-id";

struct Fixture {
    metrics: Arc<temporal_common::metrics::Capture>,
    mode: &'static str,
    reads: AtomicUsize,
    counts: AtomicUsize,
    lists: Mutex<Vec<Vec<u8>>>,
    calls: Mutex<Vec<String>>,
    closes: AtomicUsize,
}

fn setup(mode: &'static str) -> (Arc<Fixture>, Provider) {
    let f = Arc::new(Fixture {
        metrics: Default::default(),
        mode,
        reads: Default::default(),
        counts: Default::default(),
        lists: Default::default(),
        calls: Default::default(),
        closes: Default::default(),
    });
    let client = f.clone();
    let provider = Provider {
        registry: f.clone(),
        current: "active".into(),
        admin: Arc::new(move |cluster| Ok(Arc::new(Admin(client.clone(), cluster.into())))),
        refresh: Refresh::Pages(Pages {
            namespace_id: ID.into(),
            visibility: f.clone(),
            config: Collection::noop(),
            metrics: f.metrics.handler(),
        }),
    };
    (f, provider)
}

fn job() -> Job {
    Job {
        namespace_id: ID.into(),
        restore_id: "restore-1".into(),
        restore_version: 10,
    }
}

fn context(details: Option<Payloads>) -> (ActivityContext, watch::Receiver<Option<Payloads>>) {
    let (tx, rx) = watch::channel(None);
    (
        ActivityContext {
            cancel: Default::default(),
            heartbeat: Some(tx),
            info: ActivityInfo {
                activity_id: "1".into(),
                activity_type: REFRESH.into(),
                namespace: "evals-restore-pages".into(),
                task_queue: "default-worker-tq".into(),
                attempt: 1,
                workflow_type: WORKFLOW.into(),
                workflow_execution: Default::default(),
                scheduled_time: Default::default(),
                started_time: Default::default(),
                deadline: Default::default(),
                heartbeat_timeout: temporal_workflow::Duration::from_secs(60),
                is_local: false,
                heartbeat_details: details,
            },
        },
        rx,
    )
}

#[async_trait]
impl Lookup for Fixture {
    async fn lookup(&self, id: &str) -> Result<Arc<Namespace>, ServiceError> {
        assert_eq!(id, ID);
        let read = self.reads.fetch_add(1, Ordering::SeqCst);
        let in_page = self.lists.lock().unwrap().len() == 2;
        let mut r = NamespaceRestoreInfo {
            restore_id: "restore-1".into(),
            state: State::Running as i32,
            ..Default::default()
        };
        if self.mode == "changed" && in_page {
            r.restore_id = "later".into();
        }
        if self.mode == "stopped" && in_page {
            r.state = State::Failed as i32;
        }
        let active = if self.mode == "failover" && in_page {
            "standby"
        } else {
            "active"
        };
        let behind = self.mode == "behind" || (self.mode == "lag" && read == 0);
        let detail = NamespaceDetail {
            info: Some(NamespaceInfo {
                id: if self.mode == "wrong" { "other" } else { ID }.into(),
                name: "ns".into(),
                restore_info: Some(r),
                ..Default::default()
            }),
            replication_config: Some(NamespaceReplicationConfig {
                active_cluster_name: active.into(),
                clusters: vec!["standby".into(), "active".into()],
                ..Default::default()
            }),
            config_version: if behind { 9 } else { 10 },
            ..Default::default()
        };
        Ok(Arc::new(Namespace::new(detail, true, 1)))
    }
}

fn verify(ns: &Namespace, query: &str) {
    assert_eq!((ns.id(), ns.name()), (ID, "ns"));
    assert_eq!(
        query,
        "TemporalNamespaceDivision IS NULL OR TemporalNamespaceDivision IS NOT NULL"
    );
    assert_eq!(current_caller().name, "ns");
    assert_eq!(current_caller().kind, "preemptable");
}

fn info(id: &str) -> WorkflowExecutionInfo {
    WorkflowExecutionInfo {
        execution: Some(WorkflowExecution {
            workflow_id: id.into(),
            run_id: format!("{id}-run"),
        }),
        ..Default::default()
    }
}

#[async_trait]
impl Visibility for Fixture {
    async fn count(&self, ns: &Namespace, query: &str) -> Result<i64, ServiceError> {
        verify(ns, query);
        self.counts.fetch_add(1, Ordering::SeqCst);
        Ok(3)
    }

    async fn list(
        &self,
        ns: &Namespace,
        query: &str,
        size: i32,
        token: &[u8],
    ) -> Result<Page, ServiceError> {
        verify(ns, query);
        assert_eq!(size, 1000);
        self.lists.lock().unwrap().push(token.to_vec());
        if self.mode == "division" {
            let mut invalid = info("division");
            invalid.search_attributes = Some(SearchAttributes {
                indexed_fields: [(TEMPORAL_NAMESPACE_DIVISION.into(), value::json("9invalid"))]
                    .into(),
            });
            return Ok(Page {
                executions: vec![info("valid"), invalid],
                next_token: vec![],
            });
        }
        if token.is_empty() {
            return Ok(Page {
                executions: vec![info("bad")],
                next_token: TOKEN.into(),
            });
        }
        assert_eq!(token, TOKEN);
        match self.mode {
            "interrupt" => Err(ServiceError::unavailable("page interrupted")),
            "changed" | "failover" => std::future::pending().await,
            _ => Ok(Page {
                executions: vec![info("gone"), info("retry")],
                next_token: vec![],
            }),
        }
    }
}

struct Admin(Arc<Fixture>, String);

#[async_trait]
impl AdminService for Admin {
    async fn close_namespace_restore(
        &self,
        req: Request<CloseNamespaceRestoreRequest>,
    ) -> Result<Response<CloseNamespaceRestoreResponse>, Status> {
        assert_eq!(self.0.mode, "failover");
        assert_eq!(self.1, "standby");
        assert_eq!(req.get_ref().state(), State::Failed);
        self.0.closes.fetch_add(1, Ordering::SeqCst);
        Ok(Response::new(CloseNamespaceRestoreResponse {}))
    }

    async fn refresh_workflow_tasks(
        &self,
        req: Request<RefreshWorkflowTasksRequest>,
    ) -> Result<Response<RefreshWorkflowTasksResponse>, Status> {
        let req = req.into_inner();
        assert_eq!(req.namespace_id, ID);
        assert_eq!(req.min_namespace_config_version, 10);
        assert_eq!(req.archetype_id, crate::batcher::workflow_archetype_id());
        let id = req.execution.unwrap().workflow_id;
        let call = format!("{}-{id}", self.1);
        let mut calls = self.0.calls.lock().unwrap();
        let first = !calls.contains(&call);
        calls.push(call.clone());
        match call.as_str() {
            "active-bad" => Err(Status::data_loss("bad")),
            "standby-gone" => Err(ServiceError::not_found("gone").into()),
            "standby-retry" if first || matches!(self.0.mode, "stopped" | "cancel") => {
                Err(Status::unavailable("down"))
            }
            _ => Ok(Response::new(RefreshWorkflowTasksResponse::default())),
        }
    }
}

fn snapshot(rx: &watch::Receiver<Option<Payloads>>) -> Checkpoint {
    value::from_json(value::first(rx.borrow().as_ref())).unwrap()
}

#[tokio::test(start_paused = true)]
async fn resume_page() {
    let (first, driver) = setup("interrupt");
    let (ctx, rx) = context(None);
    assert!(
        driver
            .refresh(ctx, job())
            .await
            .err()
            .unwrap()
            .is_retryable(&[])
    );
    let saved = snapshot(&rx);
    assert_eq!(saved.stats.processed_count, 1);
    assert_eq!(saved.stats.skipped_count, 1);
    let records = first.metrics.recordings();
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].name, "namespace_restore_skipped");
    assert_eq!(records[0].tags["target_cluster"], "active");
    assert_eq!(first.counts.load(Ordering::SeqCst), 1);
    assert_eq!(*first.lists.lock().unwrap(), [Vec::new(), TOKEN.to_vec()]);
    assert_eq!(*first.calls.lock().unwrap(), ["active-bad", "standby-bad"]);
    let mut checkpoints = vec![rx.borrow().clone().unwrap()];
    let results = std::env::var_os("RESTORE_RESULTS").map(std::path::PathBuf::from);
    if let Some(dir) = &results {
        std::fs::write(
            dir.join("rust-interrupted.json"),
            serde_json::to_vec(&saved).unwrap(),
        )
        .unwrap();
        let raw = std::fs::read(dir.join("go-checkpoint.json")).unwrap();
        let go: serde_json::Value = serde_json::from_slice(&raw).unwrap();
        checkpoints.push(value::single(value::json(&go)));
    }
    for (i, details) in checkpoints.into_iter().enumerate() {
        let (f, driver) = setup("lag");
        let (ctx, rx) = context(Some(details));
        let (prior, token) = Checkpoint::load(&ctx);
        assert_eq!(token, TOKEN);
        let start = Instant::now();
        let stats = driver.refresh(ctx, job()).await.unwrap();
        assert_eq!(start.elapsed(), Duration::from_millis(1500));
        assert_eq!(stats.refresh_start_time, prior.stats.refresh_start_time);
        let records = f.metrics.recordings();
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].name, "namespace_restore_refresh_failure");
        assert_eq!(records[0].tags["target_cluster"], "standby");
        assert_eq!(
            (
                stats.total_estimate,
                stats.processed_count,
                stats.skipped_count
            ),
            (3, 3, 1)
        );
        assert_eq!(f.counts.load(Ordering::SeqCst), 0);
        assert_eq!(*f.lists.lock().unwrap(), [TOKEN.to_vec()]);
        assert_eq!(
            *f.calls.lock().unwrap(),
            [
                "active-gone",
                "standby-gone",
                "active-retry",
                "standby-retry",
                "standby-retry"
            ]
        );
        let done = snapshot(&rx);
        assert!(done.listing_done && done.page_token.is_none());
        if let Some(dir) = &results
            && i == 1
        {
            std::fs::write(
                dir.join("rust-done.json"),
                serde_json::to_vec(&done).unwrap(),
            )
            .unwrap();
            let raw = std::fs::read(dir.join("go-stats.json")).unwrap();
            assert_eq!(
                serde_json::to_value(stats).unwrap(),
                serde_json::from_slice::<serde_json::Value>(&raw).unwrap()
            );
        }
        let (ctx, _) = context(rx.borrow().clone());
        driver.refresh(ctx, job()).await.unwrap();
        assert_eq!(f.lists.lock().unwrap().len(), 1);
        assert_eq!(f.counts.load(Ordering::SeqCst), 0);
    }
}

#[tokio::test(start_paused = true)]
async fn watch_and_cancel() {
    for mode in ["changed", "failover", "stopped", "cancel"] {
        let (f, driver) = setup(mode);
        let (ctx, rx) = context(None);
        let stop = ctx.cancel.clone();
        let start = Instant::now();
        let run = driver.refresh(ctx, job());
        let result = if mode == "cancel" {
            tokio::join!(run, async {
                sleep(Duration::from_secs(2)).await;
                stop.cancel();
            })
            .0
        } else {
            run.await
        };
        let err = result.err().unwrap();
        if mode == "cancel" {
            assert!(err.is_canceled());
            assert!(f.calls.lock().unwrap().contains(&"standby-retry".into()));
        } else {
            assert_eq!(start.elapsed(), Duration::from_secs(15));
            assert_eq!(
                err.application_info().unwrap().r#type,
                "NamespaceRestoreStopped"
            );
            assert!(!err.is_retryable(&[]));
        }
        assert_eq!(
            f.closes.load(Ordering::SeqCst),
            usize::from(mode == "failover")
        );
        let state = snapshot(&rx);
        assert_eq!(
            (state.stats.processed_count, state.stats.skipped_count),
            (1, 1)
        );
        assert_eq!(state.page_token.unwrap(), STANDARD.encode(TOKEN));
        assert!(!state.listing_done);
    }
}

#[tokio::test(start_paused = true)]
async fn scope_wait_and_invalid_pages() {
    let (f, driver) = setup("ok");
    let (ctx, _) = context(None);
    let mut other = job();
    other.namespace_id = "other".into();
    assert!(driver.refresh(ctx.clone(), other).await.is_err());
    let mut other = job();
    other.namespace_id = "other".into();
    assert!(driver.complete(ctx, other).await.is_err());
    assert_eq!(f.reads.load(Ordering::SeqCst), 0);
    for mode in ["wrong", "behind", "division"] {
        let (f, driver) = setup(mode);
        let (ctx, rx) = context(None);
        let now = Instant::now();
        let err = driver.refresh(ctx, job()).await.err().unwrap();
        if mode == "behind" {
            assert_eq!(now.elapsed(), Duration::from_secs(30));
            assert!(err.is_retryable(&[]));
            assert_eq!(snapshot(&rx).stats.refresh_start_time, ZERO_TIME);
        }
        assert!(f.calls.lock().unwrap().is_empty());
        assert_eq!(
            f.counts.load(Ordering::SeqCst),
            usize::from(mode == "division")
        );
    }
    let (ctx, _) = context(Some(value::single(value::json(
        &serde_json::json!({"PageToken":"!", "ListingDone":true}),
    ))));
    assert_eq!(driver.refresh(ctx, job()).await.unwrap().processed_count, 3);
    assert_eq!(f.counts.load(Ordering::SeqCst), 1);
}
