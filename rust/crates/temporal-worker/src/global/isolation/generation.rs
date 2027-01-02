use super::*;
use serde_json::{Value, json};
use std::sync::Mutex;
use temporal_common::error::ServiceError;
use temporal_dynamicconfig::{MemoryClient, Property};
use temporal_namespace::{Lookup, NamespacePage, NamespacePersistence, NamespaceRecord};
use temporal_proto::temporal::{
    api::enums::v1::NamespaceState,
    server::api::{
        adminservice::v1 as admin,
        historyservice::v1 as history,
        persistence::v1::{NamespaceDetail, NamespaceInfo, NamespaceReplicationConfig},
    },
};
use temporal_workflow::{ActivityInfo, Duration, value};
use tonic::{Request, Response, Status};
mod local;

const NS: &str = "evals-migration-generate";
const ID: &str = "cccccccc-aaaa-4111-8000-000000000001";
const TARGET: &str = "evals-replica";
const CLASSIC: &str = "GenerateReplicationTasks";
const SHARDED: &str = "ShardedGenerateReplicationTasks";

struct Store(&'static str);
#[async_trait]
impl NamespacePersistence for Store {
    async fn get_namespace(&self, lookup: Lookup<'_>) -> Result<NamespaceRecord, ServiceError> {
        assert_eq!(lookup, Lookup::Id(ID));
        Ok(NamespaceRecord {
            is_global: true,
            notification_version: 1,
            namespace: NamespaceDetail {
                info: Some(NamespaceInfo {
                    id: ID.into(),
                    name: self.0.into(),
                    state: NamespaceState::Registered.into(),
                    ..Default::default()
                }),
                config: Some(
                    temporal_proto::temporal::server::api::persistence::v1::NamespaceConfig {
                        retention: Some(prost_types::Duration {
                            seconds: 3600,
                            nanos: 0,
                        }),
                        ..Default::default()
                    },
                ),
                replication_config: Some(NamespaceReplicationConfig {
                    active_cluster_name: "active".into(),
                    clusters: vec!["active".into(), TARGET.into()],
                    ..Default::default()
                }),
                ..Default::default()
            },
        })
    }
    async fn list_namespaces(&self, _: i32, _: Vec<u8>) -> Result<NamespacePage, ServiceError> {
        panic!("unexpected list")
    }
}
#[derive(Default)]
struct Trace(Mutex<(&'static str, Vec<Value>)>);
impl Trace {
    fn record(
        &self,
        caller: CallerInfo,
        route: &str,
        ns: String,
        execution: temporal_proto::temporal::api::common::v1::WorkflowExecution,
        archetype: u32,
        targets: Vec<String>,
    ) -> Result<(), Status> {
        let mut state = self.0.lock().unwrap();
        state.1.push(json!([
            route,
            ns,
            execution.workflow_id,
            execution.run_id,
            archetype,
            targets,
            caller.name,
            caller.kind,
            caller.origin
        ]));
        match execution.workflow_id.as_str() {
            "gone" => Err(Status::not_found("gone")),
            "third" if matches!(state.0, "fail" | "generate-retry") => {
                state.0 = "failed";
                Err(Status::unavailable("offline"))
            }
            _ => Ok(()),
        }
    }
}
#[async_trait]
impl HistoryService for Trace {
    async fn describe_mutable_state(
        &self,
        req: Request<history::DescribeMutableStateRequest>,
    ) -> Result<Response<history::DescribeMutableStateResponse>, Status> {
        local::source(self, req)
    }
    async fn generate_last_history_replication_tasks(
        &self,
        req: Request<history::GenerateLastHistoryReplicationTasksRequest>,
    ) -> Result<Response<history::GenerateLastHistoryReplicationTasksResponse>, Status> {
        let caller = CallerInfo::from_metadata(req.metadata());
        let r = req.into_inner();
        self.record(
            caller,
            "history",
            r.namespace_id,
            r.execution.unwrap(),
            r.archetype_id,
            r.target_clusters,
        )?;
        if self.0.lock().unwrap().0 == "timeout" {
            return std::future::pending().await;
        }
        Ok(Response::new(
            history::GenerateLastHistoryReplicationTasksResponse {
                state_transition_count: 3,
                history_length: 2,
                ..Default::default()
            },
        ))
    }
}
#[async_trait]
impl admin::admin_service_server::AdminService for Trace {
    async fn generate_last_history_replication_tasks(
        &self,
        req: Request<admin::GenerateLastHistoryReplicationTasksRequest>,
    ) -> Result<Response<admin::GenerateLastHistoryReplicationTasksResponse>, Status> {
        let caller = CallerInfo::from_metadata(req.metadata());
        let r = req.into_inner();
        self.record(
            caller,
            "admin",
            r.namespace,
            r.execution.unwrap(),
            r.archetype_id,
            r.target_clusters,
        )?;
        Ok(Response::new(
            admin::GenerateLastHistoryReplicationTasksResponse {
                state_transition_count: 3,
                history_length: 2,
                ..Default::default()
            },
        ))
    }
}
fn services(trace: &Arc<Trace>, name: &'static str) -> migration::GenerationServices {
    migration::GenerationServices {
        namespaces: temporal_namespace::Registry::new(
            Arc::new(Store(name)),
            "active",
            Property::fixed(temporal_common::go::Duration::SECOND),
            Property::fixed(false),
            &Handler::noop(),
        ),
        history: trace.clone(),
        admin: trace.clone(),
    }
}
fn context(queue: &str, name: &str) -> ActivityContext {
    ActivityContext {
        cancel: Default::default(),
        heartbeat: None,
        info: ActivityInfo {
            activity_id: "1".into(),
            activity_type: name.into(),
            namespace: NS.into(),
            task_queue: queue.into(),
            attempt: 1,
            workflow_type: "probe".into(),
            workflow_execution: Default::default(),
            scheduled_time: Default::default(),
            started_time: Default::default(),
            deadline: Default::default(),
            heartbeat_timeout: Duration::ZERO,
            is_local: false,
            heartbeat_details: None,
        },
    }
}
fn input() -> Value {
    json!({"NamespaceID":ID,"TargetClusters":[TARGET],"RPS":100,"Executions":[{"workflow_id":"first","run_id":"r1"},{"business_id":"gone","run_id":"r2"},{"business_id":"third","workflow_id":"ignored","run_id":"r3","archetype_id":42},{"business_id":"last"}]})
}
#[tokio::test]
async fn routes() {
    let trace = Arc::new(Trace::default());
    let config = MemoryClient::new();
    let mut global = isolated(NS);
    global.config = Collection::new(config.clone());
    let global = global
        .with_migration_counts(Arc::new(Offline))
        .unwrap()
        .with_migration_generation(NS, ID.parse().unwrap(), TARGET, services(&trace, NS))
        .unwrap();
    let queues = global.queues(false);
    queue_registration::validate(&queues, global.migration.as_ref(), false).unwrap();
    let mut rows = Vec::new();
    for (index, name) in [(0, CLASSIC), (0, SHARDED), (2, CLASSIC), (3, SHARDED)] {
        let (queue, registry) = &queues[index];
        for via in [false, true] {
            let _route =
                config.override_setting(&keys::WORKER_GENERATE_MIGRATION_TASK_VIA_FRONTEND, via);
            let _rate = config.override_setting(&keys::WORKER_ENABLE_HISTORY_RATE_LIMITER, via);
            let mut last = None;
            for mode in ["fail", "resume", "done", "malformed"] {
                trace.0.lock().unwrap().0 = mode;
                let mut ctx = context(queue, name);
                let (tx, rx) = tokio::sync::watch::channel(None);
                ctx.heartbeat = Some(tx);
                ctx.info.heartbeat_details = if mode == "malformed" {
                    Some(value::single(value::json("bad")))
                } else {
                    last.take()
                };
                let result = registry
                    .dispatch_for_test(ctx, Some(value::single(value::json(&input()))))
                    .await
                    .unwrap();
                let failure = match result {
                    Ok(None) => Value::Null,
                    Err(e) => {
                        let app = e.application_info().unwrap();
                        json!([app.r#type, app.non_retryable, e.failure().message])
                    }
                    _ => panic!("unexpected output"),
                };
                assert_eq!(failure.is_null(), mode != "fail");
                let calls = std::mem::take(&mut trace.0.lock().unwrap().1);
                last = rx.borrow().clone();
                let beat = value::first(last.as_ref())
                    .map(|p| value::from_json::<usize>(Some(p)).unwrap());
                assert_eq!(
                    beat,
                    match mode {
                        "fail" => Some(1),
                        "done" => None,
                        _ => Some(3),
                    }
                );
                rows.push(json!([queue, name, via, mode, calls, beat, failure]));
            }
        }
    }
    if let Some(dir) = std::env::var_os("RESULTS") {
        std::fs::write(
            std::path::PathBuf::from(dir).join("rust.json"),
            serde_json::to_vec(&rows).unwrap(),
        )
        .unwrap();
    }
}
#[tokio::test]
async fn scope() {
    let trace = Arc::new(Trace::default());
    let id = ID.parse().unwrap();
    let reads = || {
        isolated(NS)
            .with_migration_counts(Arc::new(Offline))
            .unwrap()
    };
    assert!(
        isolated(NS)
            .with_migration_generation(NS, id, TARGET, services(&trace, NS))
            .is_err()
    );
    assert!(
        reads()
            .with_migration_generation(NS, id, "production", services(&trace, NS))
            .is_err()
    );
    assert!(
        reads()
            .with_migration_generation("evals-migration-other", id, TARGET, services(&trace, NS))
            .is_err()
    );
    for name in [NS, "evals-migration-other"] {
        let global = reads()
            .with_migration_generation(NS, id, TARGET, services(&trace, name))
            .unwrap();
        let queues = global.queues(false);
        assert!(
            global
                .with_migration_generation(NS, id, TARGET, services(&trace, name))
                .is_err()
        );
        for (index, activity) in [
            (2, SHARDED),
            (3, CLASSIC),
            (0, "VerifyReplicationTasks"),
            (0, "ShardedReplicateBatch"),
        ] {
            assert!(
                queues[index]
                    .1
                    .dispatch_for_test(context(queues[index].0, activity), None)
                    .await
                    .is_err()
            );
        }
        for i in 0..9 {
            let mut ctx = context(DEFAULT_WORKER_TASK_QUEUE, CLASSIC);
            let mut body = input();
            match i {
                0 => ctx.info.namespace = "temporal-system".into(),
                1 => ctx.info.is_local = true,
                2 => ctx.info.task_queue = "other".into(),
                3 => body["NamespaceID"] = json!("other"),
                4 => body["TargetClusters"] = json!([]),
                5 => body["TargetClusters"] = json!([TARGET, "other"]),
                6 => body["RPS"] = json!(0),
                7 => ctx.cancel.cancel(),
                _ if name == NS => continue,
                _ => (),
            }
            assert!(
                queues[0]
                    .1
                    .dispatch_for_test(ctx, Some(value::single(value::json(&body))))
                    .await
                    .unwrap()
                    .is_err()
            );
        }
    }
    assert!(trace.0.lock().unwrap().1.is_empty());
}

#[tokio::test(start_paused = true)]
async fn stalled_generation_does_not_advance_the_checkpoint() {
    let trace = Arc::new(Trace::default());
    trace.0.lock().unwrap().0 = "timeout";
    let global = isolated(NS)
        .with_migration_counts(Arc::new(Offline))
        .unwrap()
        .with_migration_generation(NS, ID.parse().unwrap(), TARGET, services(&trace, NS))
        .unwrap();
    let mut ctx = context(DEFAULT_WORKER_TASK_QUEUE, CLASSIC);
    let (tx, rx) = tokio::sync::watch::channel(None);
    ctx.heartbeat = Some(tx);
    let start = tokio::time::Instant::now();
    let error = global.queues(false)[0]
        .1
        .dispatch_for_test(ctx, Some(value::single(value::json(&input()))))
        .await
        .unwrap()
        .unwrap_err();
    assert_eq!(start.elapsed().as_secs(), 10);
    assert!(!error.application_info().unwrap().non_retryable);
    assert_eq!(trace.0.lock().unwrap().1.len(), 1);
    assert!(rx.borrow().is_none());
}
