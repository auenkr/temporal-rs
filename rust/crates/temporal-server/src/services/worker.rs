//! Worker startup and shutdown for scoped global and per-namespace runtimes.

#[cfg(feature = "worker-batch")]
mod build_id_scan;
#[cfg(feature = "worker-batch")]
mod executions_scan;
#[cfg(not(feature = "worker-batch"))]
mod isolated;
#[cfg(feature = "eval-live-reclaim")]
mod live_reclaim;
#[cfg(feature = "worker-batch")]
pub mod restore_visibility;
mod scanner_target;
#[cfg(feature = "worker-batch")]
mod schedule_invariants;
mod system_namespace;
#[cfg(not(feature = "worker-batch"))]
pub use isolated::{build, is_enabled};

use std::sync::Arc;

use async_trait::async_trait;
use temporal_common::quotas::{
    DynamicRateLimiter, RateLimiter,
    calculator::{QuotaLogger, cluster_aware_quota},
};
use temporal_dynamicconfig::{Collection, keys};
use temporal_membership::{ServiceName, ServiceResolver};
#[cfg(feature = "worker-batch")]
use temporal_namespace_store::replication::TaskExecutor;
#[cfg(feature = "worker-batch")]
use temporal_proto::temporal::server::api::adminservice::v1::admin_service_server::AdminService;
use temporal_worker::replicator;
use temporal_worker::runtime::{NamespaceManager, NamespaceRuntime};
use temporal_worker::{
    batcher::PAGE_SIZE,
    components::{Components, Dependencies},
};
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
const BATCH_NAMESPACES: &str = "TEMPORAL_WORKER_BATCH_NAMESPACES";
const BATCH_NAMESPACE_ID: &str = "TEMPORAL_WORKER_BATCH_NAMESPACE_ID";
#[cfg(feature = "worker-batch")]
const DEPLOYMENT_EVAL: &str = "TEMPORAL_WORKER_DEPLOYMENT_REGISTRATION_EVAL";
#[cfg(feature = "worker-batch")]
const GLOBAL_NAMESPACE: &str = "TEMPORAL_WORKER_GLOBAL_EVAL_NAMESPACE";
#[cfg(feature = "eval-migration-catchup")]
mod migration_fixture;
/// Turns on namespace replication if it is `true`.
#[cfg(feature = "worker-batch")]
const REPLICATION: &str = "TEMPORAL_WORKER_NAMESPACE_REPLICATION";

pub const HEALTH_SERVICE: &str = "temporal.api.workflowservice.v1.WorkerService";

/// The limit for all admin batches on this host.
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
#[cfg(feature = "worker-batch")]
pub fn is_enabled(env: impl Fn(&str) -> Option<String>) -> bool {
    #[cfg(feature = "eval-live-reclaim")]
    if env(live_reclaim::SCOPE).is_some() {
        return true;
    }
    env(BATCH_NAMESPACE).is_some_and(|name| !name.is_empty())
        || env(GLOBAL_NAMESPACE).is_some_and(|name| !name.is_empty())
        || env(REPLICATION).is_some_and(|value| value == "true")
}

/// Whether these variables turn on the batcher and the scheduler of a namespace, or the deletion of a
/// disposable one in the evals, and nothing else. An unknown variable of the worker counts as another
/// part.
pub fn is_scoped(variables: impl IntoIterator<Item = String>) -> bool {
    let mut parts: Vec<String> = variables
        .into_iter()
        .filter(|name| name.starts_with("TEMPORAL_WORKER_"))
        .collect();
    parts.sort();
    match parts.iter().map(String::as_str).collect::<Vec<_>>()[..] {
        [BATCH_NAMESPACE] | [BATCH_NAMESPACE, "TEMPORAL_WORKER_BATCH_PAGE_SIZE"] => {
            cfg!(feature = "worker-batch")
        }
        #[cfg(feature = "eval-live-reclaim")]
        [live_reclaim::SCOPE] => true,
        _ => false,
    }
}

/// The parts of the worker that the environment turns on.
#[cfg(feature = "worker-batch")]
pub async fn build(shared: &Shared) -> Result<Box<dyn Service>, String> {
    #[cfg(feature = "eval-live-reclaim")]
    if let Some(scope) = std::env::var_os(live_reclaim::SCOPE) {
        return live_reclaim::build(shared, scope.to_str().ok_or("invalid reclaim scope")?).await;
    }
    if [BATCH_NAMESPACES, BATCH_NAMESPACE_ID]
        .iter()
        .any(|key| std::env::var_os(key).is_some())
    {
        return Err("namespace lists and ID pins require the isolated standard Worker".into());
    }
    // Restore selectors never enable the Worker by themselves. Only the discovery
    // list may reserve an exact name that is absent at construction.
    const TARGET: &str = "TEMPORAL_WORKER_RESTORE_EVAL_TARGET";
    const TARGETS: &str = "TEMPORAL_WORKER_RESTORE_EVAL_TARGETS";
    const DISCOVERY: &str = "TEMPORAL_WORKER_RESTORE_EVAL_DISCOVERY_TARGETS";
    const PEER: &str = "TEMPORAL_WORKER_RESTORE_EVAL_PEER";
    const DISCOVER_PEERS: &str = "TEMPORAL_WORKER_RESTORE_EVAL_DISCOVER_PEERS";
    let peer = std::env::var_os(PEER);
    let discover_peers = std::env::var_os(DISCOVER_PEERS);
    let mut selectors = [TARGET, TARGETS, DISCOVERY]
        .into_iter()
        .filter_map(|key| std::env::var_os(key).map(|value| (key, value)));
    let selected = selectors.next();
    if peer.is_some() && !matches!(&selected, Some((TARGET, _))) {
        return Err(format!("{PEER} requires {TARGET}"));
    }
    if let Some(flag) = &discover_peers
        && (flag != "true" || peer.is_some() || !matches!(&selected, Some((TARGET, _))))
    {
        return Err(format!("{DISCOVER_PEERS}=true requires only {TARGET}"));
    }
    if let Some((key, value)) = selected {
        if selectors.next().is_some() {
            return Err("restore target selectors are mutually exclusive".into());
        }
        let value = value
            .to_str()
            .ok_or_else(|| format!("{key} must be valid UTF-8"))?;
        let result = if discover_peers.is_some() {
            if !shared.cluster.is_global_namespace_enabled() {
                return Err(format!("{DISCOVER_PEERS} requires global namespaces"));
            }
            restore_visibility::build_with_replica_discovery(shared, value).await
        } else if let Some(peer) = peer {
            if !shared.cluster.is_global_namespace_enabled() {
                return Err(format!("{PEER} requires global namespaces"));
            }
            let peer = peer
                .to_str()
                .filter(|s| !s.is_empty() && s.trim() == *s && !s.contains([',', '*']))
                .ok_or_else(|| format!("{PEER} requires one exact cluster name"))?;
            restore_visibility::build_replicated(shared, value, peer).await
        } else if key == TARGET {
            restore_visibility::build_scoped(shared, value).await
        } else {
            let names = value.split(',').collect::<Vec<_>>();
            if key == DISCOVERY {
                restore_visibility::build_discovering(shared, &names).await
            } else {
                restore_visibility::build_targets(shared, &names).await
            }
        };
        return result.map_err(|e| format!("{key}: {e}"));
    }
    build_with_restore(shared, None).await
}

/// Shared construction for scoped providers. Stock startup supplies no restore activities.
#[cfg(feature = "worker-batch")]
pub async fn build_with_restore(
    shared: &Shared,
    restore: Option<Arc<dyn temporal_worker::restore_namespace::RestoreActivities>>,
) -> Result<Box<dyn Service>, String> {
    build_scoped(shared, restore, None).await
}

/// Only an explicit caller may supply a seed-restricted Admin client.
/// Stock startup cannot acquire this capability from configuration.
#[cfg(feature = "worker-batch")]
pub async fn build_with_retention(
    shared: &Shared,
    namespace: String,
    admin: Arc<dyn AdminService>,
) -> Result<Box<dyn Service>, String> {
    build_scoped(shared, None, Some((namespace, admin))).await
}

#[cfg(feature = "worker-batch")]
async fn build_scoped(
    shared: &Shared,
    restore: Option<Arc<dyn temporal_worker::restore_namespace::RestoreActivities>>,
    retention: Option<(String, Arc<dyn AdminService>)>,
) -> Result<Box<dyn Service>, String> {
    let is_set = |name| std::env::var(name).is_ok_and(|value| !value.is_empty());
    let mut managers = Vec::new();
    if std::env::var_os(DEPLOYMENT_EVAL).is_some()
        && (!is_set(BATCH_NAMESPACE)
            || std::env::var_os(DEPLOYMENT_EVAL) != std::env::var_os(BATCH_NAMESPACE))
    {
        return Err("deployment registration requires the exact batch namespace".into());
    }
    if restore.is_some() && !is_set(GLOBAL_NAMESPACE) {
        return Err("restore requires an isolated global worker".into());
    }
    if retention.is_some() && !is_set(GLOBAL_NAMESPACE) {
        return Err("retention requires an isolated global worker".into());
    }
    if is_set(GLOBAL_NAMESPACE) {
        if std::env::var_os(BATCH_NAMESPACE) == std::env::var_os(GLOBAL_NAMESPACE) {
            return Err("global eval and batch workers require distinct namespaces".into());
        }
        managers.push(build_global(shared, restore, retention).await?);
    }
    if is_set(BATCH_NAMESPACE) {
        let namespace = std::env::var(BATCH_NAMESPACE).map_err(|e| e.to_string())?;
        let runtime = batch_components(shared, namespace, batch_limiter(shared)?)?;
        let hostname = format!("rust-worker-{}", std::process::id());
        managers.push(namespace_manager(shared, hostname, Arc::new(runtime))?);
    }
    if let Some(scope) = std::env::var_os("TEMPORAL_WORKER_CONTROLLER_CLEANUP_EVAL") {
        for selector in [
            BATCH_NAMESPACE,
            DEPLOYMENT_EVAL,
            "TEMPORAL_WORKER_DEPLOYMENT_DELETE_EVAL",
        ] {
            if std::env::var_os(selector).as_ref() != Some(&scope) {
                return Err(
                    "controller cleanup requires matching scoped registration and deletion".into(),
                );
            }
        }
        let runtime = temporal_worker::components::CleanupController::new(
            scope
                .into_string()
                .map_err(|_| "invalid controller namespace")?,
            Frontend::new(shared.rpc.local_frontend()),
            shared.dynamic_config.clone(),
        )?;
        managers.push(namespace_manager(
            shared,
            format!("rust-worker-{}", std::process::id()),
            Arc::new(runtime),
        )?);
    }
    let replicator = if std::env::var(REPLICATION).is_ok_and(|value| value == "true") {
        Some(build_replicator(shared).await?)
    } else {
        None
    };
    service(shared, managers, replicator).await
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

/// Dedicated eval queues use ring allocation unless per-host placement is requested.
#[cfg(feature = "worker-batch")]
async fn build_global(
    shared: &Shared,
    restore: Option<Arc<dyn temporal_worker::restore_namespace::RestoreActivities>>,
    retention: Option<(String, Arc<dyn AdminService>)>,
) -> Result<NamespaceManager, String> {
    let namespace = std::env::var(GLOBAL_NAMESPACE).map_err(|e| e.to_string())?;
    let scan_history = history_inventory_enabled(
        &namespace,
        retention.as_ref().map(|(name, _)| name.as_str()),
        std::env::var("TEMPORAL_WORKER_HISTORY_SCANNER_EVAL").as_deref() == Ok("1"),
        keys::HISTORY_SCANNER_ENABLED
            .get(&shared.dynamic_config)
            .get(),
        keys::HISTORY_SCANNER_VERIFY_RETENTION
            .get(&shared.dynamic_config)
            .get(),
    )?;
    let clients = shared.clients.clone();
    let dlq = temporal_worker::dlq::Dlq {
        history: shared.history(),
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
        shared.host.address(),
        Frontend::new(shared.rpc.local_frontend()),
        shared.dynamic_config.clone(),
        shared.metrics.clone(),
        Arc::new(dlq),
        forwarding,
    )?;
    let metadata = shared
        .persistence
        .metadata_manager()
        .map_err(|e| e.to_string())?;
    let global = match restore {
        Some(activities) => global.with_restore(activities)?,
        None => global,
    };
    let endpoints = shared
        .persistence
        .nexus_endpoint_manager()
        .map_err(|e| e.to_string())?;
    let global = global.with_deletion_metadata(
        metadata,
        Arc::new(endpoints),
        shared.cluster.current_cluster_name(),
    );
    let global = if scanner_target::enabled(
        &shared.config.persistence,
        std::env::var("TEMPORAL_WORKER_SCANNER_EVAL").as_deref() == Ok("1"),
        temporal_worker::scanner::is_enabled(&shared.dynamic_config),
    )? {
        let tasks = shared
            .persistence
            .task_manager()
            .map_err(|e| e.to_string())?;
        global.with_scanner(tasks, shared.clients.frontend())
    } else {
        global
    };
    let global = if scan_history {
        with_history_inventory(shared, global, retention).await?
    } else {
        global
    };
    let global = schedule_invariants::bind(shared, global).await?;
    let global = build_id_scan::bind(shared, global).await?;
    let global = executions_scan::bind(shared, global)?;
    use temporal_worker::global::migration::Reads;
    let counts = std::env::var("TEMPORAL_WORKER_MIGRATION_COUNTS").as_deref() == Ok("1");
    let lists = std::env::var("TEMPORAL_WORKER_MIGRATION_LIST").as_deref() == Ok("1");
    let global = match (counts, lists) {
        (false, false) => global,
        (true, false) => global.with_migration_counts(shared.clients.frontend())?,
        (false, true) => global.with_migration_reads(shared.clients.frontend(), Reads::Lists)?,
        (true, true) => {
            global.with_migration_reads(shared.clients.frontend(), Reads::CountsAndLists)?
        }
    };
    let global = match std::env::var("TEMPORAL_WORKER_MIGRATION_WATERMARK_NAMESPACE") {
        Ok(scope) => global.with_migration_watermarks(&scope, shared.clients.history())?,
        Err(std::env::VarError::NotPresent) => global,
        Err(e) => return Err(e.to_string()),
    };
    let global = match std::env::var("TEMPORAL_WORKER_MIGRATION_WAIT_CLUSTER") {
        Ok(remote) => {
            let scope = std::env::var("TEMPORAL_WORKER_MIGRATION_WATERMARK_NAMESPACE")
                .map_err(|_| "migration waits require a watermark namespace".to_string())?;
            global.with_migration_waits(&scope, &remote, shared.clients.history())?
        }
        Err(std::env::VarError::NotPresent) => global,
        Err(e) => return Err(e.to_string()),
    };
    let global = match std::env::var("TEMPORAL_WORKER_MIGRATION_STATE_NAMESPACE") {
        Ok(target) => {
            let stores = &shared.config.persistence;
            let isolated = stores
                .data_stores
                .get(&stores.default_store)
                .and_then(|store| store.sql.as_ref())
                .is_some_and(|sql| {
                    scanner_target::isolated_endpoint(sql)
                        && matches!(sql.plugin_name.as_str(), "postgres12" | "postgres12_pgx")
                        && sql.database_name == "global_active"
                });
            if !isolated
                || !shared.cluster.is_global_namespace_enabled()
                || shared.cluster.current_cluster_name() != "active"
            {
                return Err("state updates require the isolated active PostgreSQL cluster".into());
            }
            let required =
                |key: &str| std::env::var(key).map_err(|_| format!("state updates require {key}"));
            global.with_migration_state(
                temporal_worker::global::migration::State {
                    control_id: required("TEMPORAL_WORKER_MIGRATION_CONTROL_ID")?,
                    target_id: required("TEMPORAL_WORKER_MIGRATION_STATE_ID")?,
                    target,
                    active: shared.cluster.current_cluster_name().into(),
                    remote: required("TEMPORAL_WORKER_MIGRATION_WAIT_CLUSTER")?,
                    frontend: shared.clients.frontend(),
                },
                shared.clients.history(),
            )?
        }
        Err(std::env::VarError::NotPresent) => global,
        Err(e) => return Err(e.to_string()),
    };
    let global = match std::env::var("TEMPORAL_WORKER_MIGRATION_CATCHUP_TARGET") {
        Ok(target) => global.with_migration_catchup(
            &target,
            temporal_worker::global::migration::Catchup {
                frontend: shared.clients.frontend(),
                history: shared.clients.history(),
            },
        )?,
        Err(std::env::VarError::NotPresent) => global,
        Err(e) => return Err(e.to_string()),
    };
    let global = if std::env::var("TEMPORAL_WORKER_MIGRATION_METADATA").as_deref() == Ok("1") {
        global.with_migration_metadata(temporal_worker::global::migration::Metadata::new(
            shared.namespaces.clone(),
            shared.config.persistence.num_history_shards,
        )?)?
    } else {
        global
    };
    let global = if std::env::var("TEMPORAL_WORKER_MIGRATION_TARGET").as_deref() == Ok("1") {
        global.with_migration_target(temporal_worker::global::migration::TargetCluster {
            clusters: shared.cluster.clone(),
            local_shards: Some(shared.config.persistence.num_history_shards),
        })?
    } else {
        global
    };
    let global = if let Ok(scope) = std::env::var("TEMPORAL_WORKER_MIGRATION_SEED_NAMESPACE") {
        let stores = &shared.config.persistence;
        let isolated = stores
            .data_stores
            .get(&stores.default_store)
            .and_then(|store| store.sql.as_ref())
            .is_some_and(|sql| {
                scanner_target::isolated_endpoint(sql)
                    && matches!(sql.plugin_name.as_str(), "postgres12" | "postgres12_pgx")
                    && sql.database_name == "temporal_glive_rust"
            });
        if !isolated
            || shared.cluster.is_global_namespace_enabled()
            || !scope.starts_with("evals-migration-")
            || std::env::var(GLOBAL_NAMESPACE).as_deref() != Ok(scope.as_str())
            || std::env::var("TEMPORAL_WORKER_MIGRATION_TARGET").as_deref() != Ok("1")
        {
            return Err("migration seed requires a disposable local PostgreSQL target and isolated namespace".into());
        }
        global.with_migration_seed(
            &scope,
            temporal_worker::global::migration::Seed {
                frontend: shared.clients.frontend(),
                tasks: shared
                    .persistence
                    .task_manager()
                    .map_err(|e| e.to_string())?,
                queue: shared
                    .persistence
                    .namespace_replication_queue()
                    .await
                    .map_err(|e| e.to_string())?,
            },
        )?
    } else {
        global
    };
    #[cfg(feature = "eval-migration-catchup")]
    let global = if std::env::var("TEMPORAL_WORKER_MIGRATION_MOCK").as_deref() == Ok("1") {
        migration_fixture::bind(global, shared)?
    } else {
        global
    };
    let global = if std::env::var("TEMPORAL_WORKER_GLOBAL_PER_HOST_EVAL").as_deref() == Ok("1") {
        global.with_per_host_placement()
    } else {
        global
    };
    let hostname = format!("rust-global-{}", std::process::id());
    namespace_manager(shared, hostname, Arc::new(global))
}

/// All selected namespaces share the host quota.
fn batch_limiter(shared: &Shared) -> Result<Arc<dyn RateLimiter>, String> {
    let resolver = (shared.monitor.resolver(ServiceName::Worker)).map_err(|e| e.to_string())?;
    Ok(admin_batch_limiter(&shared.dynamic_config, resolver))
}

fn batch_components(
    shared: &Shared,
    namespace: String,
    limiter: Arc<dyn RateLimiter>,
) -> Result<Components, String> {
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
        history: shared.history(),
        migration: Arc::new(temporal_worker::scheduler::HistoryMigrationTarget(
            shared.history(),
        )),
        admin_batch_limiter: limiter,
        batch_page_size: page_size,
    });
    #[cfg(feature = "worker-batch")]
    let runtime = if std::env::var_os(DEPLOYMENT_EVAL).is_some() {
        runtime.with_deployment_registration(shared.matching().map_err(|e| e.to_string())?)?
    } else {
        runtime
    };
    #[cfg(feature = "worker-batch")]
    let runtime = match std::env::var("TEMPORAL_WORKER_DEPLOYMENT_DELETE_EVAL") {
        Ok(name) => runtime.with_deployment_deletion(&name)?,
        Err(std::env::VarError::NotPresent) => runtime,
        Err(e) => return Err(e.to_string()),
    };
    Ok(runtime)
}

struct Worker {
    shared: Shared,
    managers: Vec<Arc<NamespaceManager>>,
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
    service(shared, vec![manager], None).await
}

async fn service(
    shared: &Shared,
    managers: Vec<NamespaceManager>,
    replicator: Option<replicator::Dependencies>,
) -> Result<Box<dyn Service>, String> {
    if shared.name != ServiceName::Worker {
        return Err(format!("cannot run namespace workers on {}", shared.name));
    }
    let (health, reporter) = health_reporter();
    let service = Worker {
        shared: shared.clone(),
        managers: managers.into_iter().map(Arc::new).collect(),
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
    async fn join(tasks: &mut Vec<JoinHandle<Result<(), String>>>) {
        for task in tasks.drain(..) {
            if let Err(error) = task.await.map_err(|e| e.to_string()).and_then(|out| out) {
                tracing::error!(%error, "a part of the worker failed");
            }
        }
    }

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
        // Common startup initializes this row. Verify it through the Worker's
        // persistence client before registering managers or advertising health.
        system_namespace::verify(self.shared.persistence.metadata_manager()).await?;
        for manager in &self.managers {
            let manager = manager.clone();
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
                self.stop.cancel();
                Self::join(&mut tasks).await;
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
        // Like Go's Worker.Stop, keep named health available as NOT_SERVING
        // until the managers finish draining. Running closes gRPC after drain.
        let mut tasks = self.tasks.lock().await;
        Self::join(&mut tasks).await;
    }

    async fn stop(&self) {
        self.stop.cancel();
        let mut tasks = self.tasks.lock().await;
        Self::join(&mut tasks).await;
    }
}

/// Never let this scanner enumerate the server's own history tables. Both
/// the cluster and the separate inventory must be disposable loopback SQL.
#[cfg(feature = "worker-batch")]
async fn with_history_inventory(
    shared: &Shared,
    global: temporal_worker::global::Global,
    retention: Option<(String, Arc<dyn AdminService>)>,
) -> Result<temporal_worker::global::Global, String> {
    use temporal_persistence::{
        manager::{Calls, ExecutionManager, RetryPolicy},
        sql::SqlFactory,
        store::DataStoreFactory,
    };
    use temporal_worker::scanner::history::PersistentBranches;
    let persistence = &shared.config.persistence;
    let mut sql = persistence
        .data_stores
        .get(&persistence.default_store)
        .and_then(|s| s.sql.clone())
        .ok_or("history scanner eval requires SQL")?;
    if !isolated_history_sql(&sql)
        || keys::SCANNER_PERSISTENCE_MAX_QPS
            .get(&shared.dynamic_config)
            .get()
            <= 0
    {
        return Err(
            "history scanner requires isolated loopback SQL and positive scanner QPS".into(),
        );
    }
    let shards = std::num::NonZeroU32::new(
        u32::try_from(persistence.num_history_shards).map_err(|e| e.to_string())?,
    )
    .ok_or("invalid history shard count")?;
    sql.database_name = "temporal_history_inventory_eval".into();
    let factory = SqlFactory::new(&sql, shared.cluster.current_cluster_name())
        .await
        .map_err(|e| e.to_string())?;
    let executions = ExecutionManager::new(
        factory.new_execution_store().map_err(|e| e.to_string())?,
        Calls::new(RetryPolicy::default(), None),
        Default::default(),
    );
    let branches = PersistentBranches {
        executions,
        history: shared.history(),
    }
    .configured(
        shared.namespaces.clone(),
        retention,
        shared.dynamic_config.clone(),
    )?;
    Ok(global.with_history_scanner(branches, shards, shared.clients.frontend()))
}

#[cfg(feature = "worker-batch")]
fn history_inventory_enabled(
    namespace: &str,
    retention: Option<&str>,
    opted_in: bool,
    enabled: bool,
    verify: bool,
) -> Result<bool, String> {
    let active = opted_in && enabled;
    if let Some(expected) = retention {
        if !active || !verify || expected != namespace {
            return Err("retention requires the exact enabled history scanner namespace".into());
        }
    } else if active && verify {
        return Err(
            "history scanner requires disabled retention verification without Admin".into(),
        );
    }
    Ok(active)
}

#[cfg(feature = "worker-batch")]
fn isolated_history_sql(sql: &temporal_config::Sql) -> bool {
    sql.database_name == "temporal_scanner_eval" && scanner_target::isolated_endpoint(sql)
}

#[cfg(test)]
mod selection_tests {
    use super::{BATCH_NAMESPACE, BATCH_NAMESPACES, is_scoped};

    #[test]
    fn a_scope_excludes_all_other_parts() {
        let selected = |names: &[&str]| is_scoped(names.iter().map(|name| name.to_string()));
        let built = cfg!(feature = "worker-batch");
        assert!(!selected(&["PATH"]));
        assert_eq!(selected(&["PATH", BATCH_NAMESPACE]), built);
        let page_size = "TEMPORAL_WORKER_BATCH_PAGE_SIZE";
        assert!(!selected(&[page_size]));
        assert_eq!(selected(&[page_size, BATCH_NAMESPACE]), built);
        for other in [
            BATCH_NAMESPACES,
            "TEMPORAL_WORKER_GLOBAL_EVAL_NAMESPACE",
            "TEMPORAL_WORKER_NAMESPACE_REPLICATION",
            "TEMPORAL_WORKER_BATCH_JOURNAL_URL",
            "TEMPORAL_WORKER_DEPLOYMENT_REGISTRATION_EVAL",
            "TEMPORAL_WORKER_RESTORE_EVAL_TARGET",
        ] {
            assert!(!selected(&[BATCH_NAMESPACE, other]), "{other}");
            assert!(!selected(&[other, BATCH_NAMESPACE]), "{other}");
        }
        let deletion = "TEMPORAL_WORKER_RECLAIM_EVAL";
        assert_eq!(selected(&[deletion]), cfg!(feature = "eval-live-reclaim"));
        assert!(!selected(&[deletion, BATCH_NAMESPACE]));
        assert!(!selected(&[deletion, page_size]));
    }
}

#[cfg(all(test, feature = "worker-batch"))]
mod history_inventory_tests {
    use super::{history_inventory_enabled, isolated_history_sql};
    use temporal_config::Sql;

    #[test]
    fn retention_requires_exact_scope_and_both_switches() {
        let name = "evals-seed";
        for opt in [false, true] {
            for enabled in [false, true] {
                for verify in [false, true] {
                    let check =
                        |scope| history_inventory_enabled(name, scope, opt, enabled, verify);
                    assert!(check(Some("evals-other")).is_err());
                    let authorized = opt && enabled && verify;
                    assert_eq!(check(Some(name)).ok(), authorized.then_some(true));
                    assert_eq!(check(None).ok(), (!authorized).then_some(opt && enabled));
                }
            }
        }
    }

    #[test]
    fn rejects_target_overrides_before_opening_inventory() {
        let mut sql = Sql {
            database_name: "temporal_scanner_eval".into(),
            plugin_name: "postgres12".into(),
            connect_protocol: "tcp".into(),
            connect_addr: "127.0.0.1:5432".into(),
            ..Sql::default()
        };
        assert!(isolated_history_sql(&sql));
        for key in ["host", " host ", "port", "dbname", "options"] {
            sql.connect_attributes.insert(key.into(), "override".into());
            assert!(!isolated_history_sql(&sql));
            sql.connect_attributes.clear();
        }
        sql.plugin_name = "postgres12_pgx".into();
        assert!(isolated_history_sql(&sql));
        sql.connect_addr = "192.0.2.1:5432".into();
        assert!(!isolated_history_sql(&sql));
        sql.connect_addr = "127.0.0.1:5432".into();
        sql.database_name = "temporal_global_scanner_eval".into();
        assert!(!isolated_history_sql(&sql));
        sql.database_name = "temporal_scanner_eval".into();
        sql.plugin_name = "postgres12_pgx_extra".into();
        assert!(!isolated_history_sql(&sql));
        sql.plugin_name = "mysql8".into();
        assert!(isolated_history_sql(&sql));
        sql.connect_protocol = "unix".into();
        assert!(!isolated_history_sql(&sql));
        sql.connect_protocol = "tcp".into();
        for addr in [
            "192.0.2.1:3306",
            "localhost:3306",
            "127.0.0.1:0",
            "127.0.0.2:3306",
            "[::1]:3306",
        ] {
            sql.connect_addr = addr.into();
            assert!(!isolated_history_sql(&sql));
        }
        sql.connect_addr = "127.0.0.1:3306".into();
        sql.database_name = "temporal_global_scanner_eval".into();
        assert!(!isolated_history_sql(&sql));
        sql.database_name = "temporal".into();
        assert!(!isolated_history_sql(&sql));
    }
}
