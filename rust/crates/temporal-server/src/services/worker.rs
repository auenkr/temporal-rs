//! Worker startup and shutdown for an injected per-namespace runtime. The
//! CLI must wait for all shared-queue components and the global worker.

use std::sync::Arc;

use async_trait::async_trait;
#[cfg(feature = "worker-batch")]
use temporal_common::quotas::{
    DynamicRateLimiter, RateLimiter,
    calculator::{QuotaLogger, cluster_aware_quota},
};
#[cfg(feature = "worker-batch")]
use temporal_dynamicconfig::{Collection, keys};
use temporal_membership::ServiceName;
#[cfg(feature = "worker-batch")]
use temporal_membership::ServiceResolver;
#[cfg(feature = "worker-batch")]
use temporal_namespace_store::replication::TaskExecutor;
use temporal_worker::replicator;
use temporal_worker::runtime::{NamespaceManager, NamespaceRuntime};
#[cfg(feature = "worker-batch")]
use temporal_worker::{
    batcher::PAGE_SIZE,
    components::{Components, Dependencies},
};
#[cfg(feature = "worker-batch")]
use temporal_workflow::worker::Frontend;
use tokio::sync::{Mutex, oneshot};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use tonic::service::Routes;
use tonic_health::{
    ServingStatus,
    server::{HealthReporter, health_reporter},
};

use crate::startup::{Listener, Service, Shared};

/// Turns on the batcher and the scheduler for one namespace.
const BATCH_NAMESPACE: &str = "TEMPORAL_WORKER_BATCH_NAMESPACE";
const GLOBAL_NAMESPACE: &str = "TEMPORAL_WORKER_GLOBAL_EVAL_NAMESPACE";
/// Turns on namespace replication if it is `true`.
const REPLICATION: &str = "TEMPORAL_WORKER_NAMESPACE_REPLICATION";

pub const HEALTH_SERVICE: &str = "temporal.api.workflowservice.v1.WorkerService";

/// The limit for all admin batches on this host.
#[cfg(feature = "worker-batch")]
fn admin_batch_limiter(
    config: &Arc<Collection>,
    resolver: Arc<dyn ServiceResolver>,
) -> Arc<dyn RateLimiter> {
    let host = keys::ADMIN_BATCHER_HOST_RPS.get(config);
    let all_hosts = keys::ADMIN_BATCHER_GLOBAL_RPS.get(config);
    let count = move || resolver.available_member_count();
    let log = QuotaLogger::new("admin-batcher");
    Arc::new(DynamicRateLimiter::outgoing(move || {
        let quota = cluster_aware_quota(Some(&count), host.get(), all_hosts.get());
        log.observe("", quota)
    }))
}

/// Whether an environment turns on one of the ported parts of the worker. The others are missing, so
/// without this the worker does not start.
pub fn is_enabled(env: impl Fn(&str) -> Option<String>) -> bool {
    cfg!(feature = "worker-batch")
        && (env(BATCH_NAMESPACE).is_some_and(|name| !name.is_empty())
            || env(GLOBAL_NAMESPACE).is_some_and(|name| !name.is_empty())
            || env(REPLICATION).is_some_and(|value| value == "true"))
}

/// The parts of the worker that the environment turns on.
#[cfg(feature = "worker-batch")]
pub async fn build(shared: &Shared) -> Result<Box<dyn Service>, String> {
    let is_set = |name| std::env::var(name).is_ok_and(|value| !value.is_empty());
    let manager = if is_set(GLOBAL_NAMESPACE) {
        if std::env::var_os(BATCH_NAMESPACE).is_some() {
            return Err("select either global eval or batch worker".into());
        }
        Some(build_global(shared)?)
    } else if is_set(BATCH_NAMESPACE) {
        Some(build_batch(shared)?)
    } else {
        None
    };
    let replicator = if std::env::var(REPLICATION).is_ok_and(|value| value == "true") {
        Some(build_replicator(shared).await?)
    } else {
        None
    };
    service(shared, manager, replicator).await
}

/// The consumer of the namespace replication queues of other clusters. The owner of a source cluster
/// is a member of the worker ring, so all members must have this part, as every Go worker does.
#[cfg(feature = "worker-batch")]
async fn build_replicator(shared: &Shared) -> Result<replicator::Dependencies, String> {
    if !shared.cluster.is_global_namespace_enabled() {
        return Err(format!("{REPLICATION} needs global namespaces"));
    }
    let config = &shared.dynamic_config;
    if keys::EMIT_NAMESPACE_LIFECYCLE_EVENTS.get(config).get()
        || keys::TASK_QUEUE_USER_DATA_REPLICATION_EVENTS
            .get(config)
            .get()
    {
        tracing::warn!("The Rust worker does not emit events about namespace replication.");
    }
    let persistence = &shared.persistence;
    let metadata = persistence.metadata_manager().map_err(|e| e.to_string())?;
    let queue = persistence.namespace_replication_queue().await;
    let clients = shared.clients.clone();
    let current_cluster = shared.cluster.current_cluster_name();
    Ok(replicator::Dependencies {
        cluster: shared.cluster.clone(),
        remote_admin: Box::new(move |name| Ok(clients.admin(name)?)),
        matching: shared.matching().map_err(|e| e.to_string())?,
        namespaces: shared.namespaces.clone(),
        resolver: (shared.monitor.resolver(ServiceName::Worker)).map_err(|e| e.to_string())?,
        host: shared.host.clone(),
        queue: queue.map_err(|e| e.to_string())?,
        executor: TaskExecutor::new(current_cluster, metadata, shared.metrics.clone()),
        metrics: shared.metrics.clone(),
    })
}

/// Dedicated eval queues share the namespace manager's ownership and drain logic.
#[cfg(feature = "worker-batch")]
fn build_global(shared: &Shared) -> Result<NamespaceManager, String> {
    let namespace = std::env::var(GLOBAL_NAMESPACE).map_err(|e| e.to_string())?;
    let clients = shared.clients.clone();
    let dlq = temporal_worker::dlq::Dlq {
        history: clients.history(),
        admin: Arc::new(move |cluster| Ok(clients.admin(cluster)?)),
    };
    let clients = shared.clients.clone();
    let forwarding = temporal_worker::parent_close::Forwarding::new(
        shared.cluster.current_cluster_name().to_owned(),
        shared.dynamic_config.clone(),
        move |name| Ok(clients.remote_frontend(name)?.client),
    );
    let global = temporal_worker::global::Global::isolated(
        namespace,
        Frontend::new(shared.rpc.local_frontend()),
        shared.dynamic_config.clone(),
        shared.metrics.clone(),
        Arc::new(dlq),
        forwarding,
    )?;
    // The activity scans the entire SQL store, even from an eval namespace.
    // Only opt in on a disposable database dedicated to this comparison.
    let global = if std::env::var("TEMPORAL_WORKER_SCANNER_EVAL").as_deref() == Ok("1")
        && shared.config.persistence.default_store_type() == "sql"
        && temporal_worker::scanner::is_enabled(&shared.dynamic_config)
    {
        let tasks = shared
            .persistence
            .task_manager()
            .map_err(|e| e.to_string())?;
        global.with_scanner(tasks, shared.clients.frontend())
    } else {
        global
    };
    let hostname = format!("rust-global-{}", std::process::id());
    namespace_manager(shared, hostname, Arc::new(global))
}

/// Opt in for one namespace. No wildcard registration is safe while other per-namespace components
/// are incomplete.
#[cfg(feature = "worker-batch")]
fn build_batch(shared: &Shared) -> Result<NamespaceManager, String> {
    let namespace = std::env::var(BATCH_NAMESPACE).map_err(|e| e.to_string())?;
    if namespace.trim().is_empty() || namespace.starts_with("temporal-") {
        return Err("expected a dedicated non-system batch namespace".into());
    }
    let page_size = std::env::var("TEMPORAL_WORKER_BATCH_PAGE_SIZE")
        .ok()
        .map(|v| v.parse::<i32>())
        .transpose()
        .map_err(|e| e.to_string())?
        .unwrap_or(PAGE_SIZE);
    if !(1..=PAGE_SIZE).contains(&page_size) {
        return Err(format!("batch page size must be between 1 and {PAGE_SIZE}"));
    }
    let resolver = (shared.monitor.resolver(ServiceName::Worker)).map_err(|e| e.to_string())?;
    let admin = (shared.clients)
        .admin(shared.cluster.current_cluster_name())
        .map_err(|e| e.to_string())?;
    let runtime = Components::new(Dependencies {
        namespace,
        config: shared.dynamic_config.clone(),
        metrics: shared.metrics.clone(),
        local_frontend: Frontend::new(shared.rpc.local_frontend()),
        frontend: shared.clients.frontend(),
        admin,
        history: shared.clients.history(),
        migration: Arc::new(temporal_worker::scheduler::HistoryMigrationTarget(
            shared.clients.history(),
        )),
        admin_batch_limiter: admin_batch_limiter(&shared.dynamic_config, resolver),
        batch_page_size: page_size,
    });
    let hostname = format!("rust-worker-{}", std::process::id());
    namespace_manager(shared, hostname, Arc::new(runtime))
}

struct Worker {
    shared: Shared,
    manager: Option<Arc<NamespaceManager>>,
    /// Until the start.
    replicator: Mutex<Option<replicator::Dependencies>>,
    routes: Routes,
    health: HealthReporter,
    stop: CancellationToken,
    /// Empty until the start.
    tasks: Mutex<Vec<JoinHandle<Result<(), String>>>>,
}

fn namespace_manager(
    shared: &Shared,
    hostname: String,
    runtime: Arc<dyn NamespaceRuntime>,
) -> Result<NamespaceManager, String> {
    Ok(NamespaceManager {
        registry: shared.namespaces.clone(),
        resolver: shared
            .monitor
            .resolver(ServiceName::Worker)
            .map_err(|e| e.to_string())?,
        host: shared.host.clone(),
        hostname,
        cluster: shared.cluster.current_cluster_name().to_owned(),
        config: shared.dynamic_config.clone(),
        runtime,
    })
}

pub async fn namespace_service(
    shared: &Shared,
    hostname: String,
    runtime: Arc<dyn NamespaceRuntime>,
) -> Result<Box<dyn Service>, String> {
    let manager = namespace_manager(shared, hostname, runtime)?;
    service(shared, Some(manager), None).await
}

async fn service(
    shared: &Shared,
    manager: Option<NamespaceManager>,
    replicator: Option<replicator::Dependencies>,
) -> Result<Box<dyn Service>, String> {
    if shared.name != ServiceName::Worker {
        return Err(format!("cannot run namespace workers on {}", shared.name));
    }
    let (health, reporter) = health_reporter();
    let service = Worker {
        shared: shared.clone(),
        manager: manager.map(Arc::new),
        replicator: Mutex::new(replicator),
        routes: Routes::new(reporter),
        health,
        stop: CancellationToken::new(),
        tasks: Mutex::default(),
    };
    service.status(ServingStatus::NotServing).await;
    Ok(Box::new(service))
}

impl Worker {
    async fn status(&self, status: ServingStatus) {
        for name in ["", HEALTH_SERVICE] {
            self.health.set_service_status(name, status).await;
        }
    }
}

impl Drop for Worker {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}

#[async_trait]
impl Service for Worker {
    fn routes(&self) -> Routes {
        self.routes.clone()
    }

    fn listener(&self) -> Listener {
        Listener::Internode
    }

    async fn start(&self) -> Result<(), String> {
        let mut tasks = self.tasks.lock().await;
        if !tasks.is_empty() || self.stop.is_cancelled() {
            return Err("worker already started or stopped".into());
        }
        if let Some(manager) = self.manager.clone() {
            let stop = self.stop.clone();
            let (ready, started) = oneshot::channel();
            let handle = tokio::spawn(async move {
                manager
                    .run_with_ready(stop, move || {
                        let _ = ready.send(());
                    })
                    .await
                    .map_err(|e| e.to_string())
            });
            if started.await.is_err() {
                handle.await.map_err(|e| e.to_string())??;
                return Err("worker stopped before registration".into());
            }
            tasks.push(handle);
        }
        if let Some(dependencies) = self.replicator.lock().await.take() {
            let run = replicator::run(dependencies, self.stop.clone());
            tasks.push(tokio::spawn(async {
                run.await;
                Ok(())
            }));
        }
        self.status(ServingStatus::Serving).await;
        Ok(())
    }

    async fn drain(&self) {
        self.status(ServingStatus::NotServing).await;
        self.stop.cancel();
        if let Err(error) = self.shared.monitor.evict_self().await {
            tracing::warn!(%error, "failed to leave worker membership");
        }
    }

    async fn stop(&self) {
        self.stop.cancel();
        for task in std::mem::take(&mut *self.tasks.lock().await) {
            if let Err(error) = task.await.map_err(|e| e.to_string()).and_then(|out| out) {
                tracing::error!(%error, "a part of the worker failed");
            }
        }
    }
}
