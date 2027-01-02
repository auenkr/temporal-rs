//! Scoped force-replication activity pair. Never attached by server startup.
use super::*;
use std::time::Duration;
use temporal_common::{
    error::{ErrorKind, ServiceError},
    primitives::DEFAULT_WORKER_TASK_QUEUE,
    quotas::{RateLimiter, SimpleRateLimiter},
};
use temporal_dynamicconfig::{Global, Property, keys};
use temporal_proto::temporal::{
    api::{common::v1::WorkflowExecution, enums::v1::NamespaceState},
    server::api::{adminservice::v1 as admin, historyservice::v1 as history},
};
use temporal_workflow::value;
use tonic::{Request, Status};
mod verify;
type Replica = Arc<dyn admin::admin_service_server::AdminService>;

pub struct GenerationServices {
    pub namespaces: Arc<temporal_namespace::Registry>,
    pub history: Arc<dyn history::history_service_server::HistoryService>,
    pub admin: Arc<dyn admin::admin_service_server::AdminService>,
}

struct Generate {
    replica: Option<Replica>,
    services: GenerationServices,
    id: String,
    target: String,
    via_frontend: Property<bool, Global>,
    history_rate: Property<bool, Global>,
}

impl crate::global::Global {
    /// Extend a disposable read group with one explicitly authorized replica.
    pub fn with_migration_generation(
        self,
        namespace: &str,
        id: uuid::Uuid,
        target: &str,
        services: GenerationServices,
    ) -> Result<Self, String> {
        self.bind_generation(namespace, id, target, services, None)
    }

    /// Also accept classic V2 local calls. The injected Admin service must be
    /// bound to `target`. No endpoint or client is selected from activity input.
    pub fn with_migration_local_v2(
        self,
        namespace: &str,
        id: uuid::Uuid,
        target: &str,
        services: GenerationServices,
        replica: Replica,
    ) -> Result<Self, String> {
        self.bind_generation(namespace, id, target, services, Some(replica))
    }

    fn bind_generation(
        mut self,
        namespace: &str,
        id: uuid::Uuid,
        target: &str,
        services: GenerationServices,
        replica: Option<Replica>,
    ) -> Result<Self, String> {
        let binding = self
            .migration
            .as_mut()
            .filter(|b| b.namespace == namespace && b.reads.is_some() && b.generation.is_none())
            .ok_or(
                "generation requires the same isolated migration read group and a single provider",
            )?;
        if id.is_nil()
            || !target.strip_prefix("evals-").is_some_and(|s| {
                !s.is_empty() && s.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
            })
        {
            return Err(
                "generation requires a namespace ID and one isolated evals- replica".into(),
            );
        }
        let provider = Arc::new(Generate {
            replica,
            services,
            id: id.to_string(),
            target: target.into(),
            via_frontend: keys::WORKER_GENERATE_MIGRATION_TASK_VIA_FRONTEND.get(&self.config),
            history_rate: keys::WORKER_ENABLE_HISTORY_RATE_LIMITER.get(&self.config),
        });
        if provider.replica.is_some() {
            binding.local_v2 = Some(provider.clone());
        }
        binding.generation = Some(provider);
        Ok(self)
    }
}

#[derive(Default, serde::Deserialize)]
struct Params {
    #[serde(rename = "NamespaceID")]
    id: String,
    #[serde(rename = "RPS")]
    rps: f64,
    #[serde(rename = "TargetClusters")]
    targets: Vec<String>,
    #[serde(rename = "Executions")]
    executions: Vec<Execution>,
}

#[derive(Default, serde::Deserialize)]
#[serde(default)]
struct Execution {
    business_id: String,
    workflow_id: String,
    run_id: String,
    archetype_id: u32,
}

fn invalid() -> Error {
    Error::application(
        "invalid migration generation scope",
        "InvalidArgument",
        true,
    )
}

#[async_trait]
impl Activities for Generate {
    async fn execute(
        &self,
        name: &str,
        mut ctx: ActivityContext,
        input: Option<Payloads>,
    ) -> Result<Option<Payloads>, Error> {
        if ctx.info.is_local {
            let replica = self.replica.as_ref().ok_or_else(invalid)?;
            if ctx.info.workflow_type != classic::WORKFLOW_V2
                || ctx.info.task_queue != DEFAULT_WORKER_TASK_QUEUE
                || ctx.info.activity_type != name
                || !matches!(name, "GenerateReplicationTasks" | "VerifyReplicationTasks")
            {
                return Err(invalid());
            }
            // Local retries restart the page. A remote checkpoint must never
            // skip generation or become a local activity marker.
            ctx.heartbeat = None;
            ctx.info.heartbeat_details = None;
            if name == "VerifyReplicationTasks" {
                return tokio::select! {
                    biased;
                    () = ctx.cancel.cancelled() => Err(crate::service_error(&Status::cancelled("context canceled").into())),
                    result = self.verify(&ctx, input, replica) => result,
                };
            }
        }
        let dedicated = match name {
            "GenerateReplicationTasks" => MIGRATION_ACTIVITY_TASK_QUEUE,
            "ShardedGenerateReplicationTasks" => MIGRATION_SHARDED_ACTIVITY_TASK_QUEUE,
            _ => return Err(invalid()),
        };
        let [arg] = input.as_ref().map_or(&[][..], |p| p.payloads.as_slice()) else {
            return Err(invalid());
        };
        let params: Params = value::from_json(Some(arg)).map_err(|_| invalid())?;
        if ctx.info.activity_type != name
            || (ctx.info.task_queue != DEFAULT_WORKER_TASK_QUEUE
                && ctx.info.task_queue != dedicated)
            || params.id != self.id
            || params.targets.as_slice() != [self.target.as_str()]
            || !(params.rps > 0.0 && params.rps <= 1000.0)
            || params
                .executions
                .iter()
                .any(|e| e.business_id.is_empty() && e.workflow_id.is_empty())
        {
            return Err(invalid());
        }
        tokio::select! {
            biased;
            () = ctx.cancel.cancelled() => Err(crate::service_error(&Status::cancelled("context canceled").into())),
            result = self.run(&ctx, params) => result.map(|()| None),
        }
    }
}

impl Generate {
    async fn namespace(
        &self,
        ctx: &ActivityContext,
    ) -> Result<Arc<temporal_namespace::Namespace>, Error> {
        // Recheck membership on each attempt even when the registry has a cached entry.
        let ns = self
            .services
            .namespaces
            .refresh_by_id(&self.id)
            .await
            .map_err(|e| crate::service_error(&e))?;
        if ns.id() != self.id
            || ns.name() != ctx.info.namespace
            || ns.state() != NamespaceState::Registered
            || !ns.is_global()
            || !ns.is_on_cluster(&self.target)
            || ns.active_cluster_name() == self.target
        {
            return Err(invalid());
        }
        Ok(ns)
    }

    async fn run(&self, ctx: &ActivityContext, params: Params) -> Result<(), Error> {
        let ns = self.namespace(ctx).await?;
        // Unlike seed, a generation heartbeat identifies a completed execution.
        let start = value::first(ctx.info.heartbeat_details.as_ref())
            .and_then(|p| value::from_json::<usize>(Some(p)).ok())
            .map_or(0, |i| i.saturating_add(1));
        let limiter = SimpleRateLimiter::new(params.rps, params.rps.ceil() as i64);
        let via_frontend = self.via_frontend.get();
        for (index, entry) in params.executions.into_iter().enumerate().skip(start) {
            limiter
                .wait_n(1, None)
                .await
                .map_err(|e| Error::application(e.to_string(), "", false))?;
            let result = tokio::time::timeout(
                Duration::from_secs(10),
                self.send(ns.name(), entry, via_frontend),
            )
            .await
            .unwrap_or_else(|_| Err(Status::deadline_exceeded("context deadline exceeded")));
            match result {
                Ok((transitions, length)) => {
                    let mut debt = if self.history_rate.get() {
                        (length / 1000).max(1)
                    } else {
                        transitions.min(length)
                    };
                    while debt > 0 {
                        let n = debt.min(limiter.burst());
                        let _ = limiter.reserve_n(chrono::Utc::now(), n);
                        debt -= n;
                        if debt > 0 {
                            tokio::task::consume_budget().await;
                        }
                    }
                }
                Err(status) => {
                    let error = ServiceError::from(status);
                    if !matches!(error.kind(), ErrorKind::NotFound(_)) {
                        return Err(crate::service_error(&error));
                    }
                }
            }
            ctx.heartbeat(Some(value::single(value::json(&index))));
        }
        Ok(())
    }

    async fn send(
        &self,
        namespace: &str,
        entry: Execution,
        via_frontend: bool,
    ) -> Result<(i64, i64), Status> {
        let caller = CallerInfo::background(namespace, caller_type::PREEMPTABLE);
        let execution = Some(WorkflowExecution {
            workflow_id: if entry.business_id.is_empty() {
                entry.workflow_id
            } else {
                entry.business_id
            },
            run_id: entry.run_id,
        });
        let target_clusters = vec![self.target.clone()];
        if via_frontend {
            let mut req = Request::new(admin::GenerateLastHistoryReplicationTasksRequest {
                namespace: namespace.into(),
                execution,
                target_clusters,
                archetype_id: entry.archetype_id,
                ..Default::default()
            });
            caller.apply(req.metadata_mut());
            let resp = self
                .services
                .admin
                .generate_last_history_replication_tasks(req)
                .await?
                .into_inner();
            Ok((resp.state_transition_count, resp.history_length))
        } else {
            let mut req = Request::new(history::GenerateLastHistoryReplicationTasksRequest {
                namespace_id: self.id.clone(),
                execution,
                target_clusters,
                archetype_id: entry.archetype_id,
            });
            caller.apply(req.metadata_mut());
            let resp = self
                .services
                .history
                .generate_last_history_replication_tasks(req)
                .await?
                .into_inner();
            Ok((resp.state_transition_count, resp.history_length))
        }
    }
}
