//! System-queue topology in a dedicated eval namespace. Production default
//! queues also carry workflows that this registry cannot execute yet.
use crate::{
    components::runtime_error,
    dlq::{self, Dlq},
    parent_close,
    per_namespace::WorkerPlan,
    runtime::{NamespaceRuntime, RuntimeError},
    scanner,
};
use async_trait::async_trait;
use std::sync::Arc;
use temporal_common::{
    headers::{CallerInfo, SERVER_VERSION, caller_type, client_name},
    metrics::Handler,
    primitives::{DEFAULT_WORKER_TASK_QUEUE, DLQ_ACTIVITY_TASK_QUEUE},
};
use temporal_dynamicconfig::{Collection, keys};
use temporal_namespace::Namespace;
use temporal_persistence::manager::TaskManager;
use temporal_proto::temporal::api::workflowservice::v1::workflow_service_server::WorkflowService;
use temporal_workflow::{
    Registry,
    worker::{self, Frontend, WorkerConfig},
};
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;

mod deletion;
#[cfg(test)]
mod isolation;
pub mod migration;
pub mod parent_registration;
mod queue_registration;
mod scanners;
pub use deletion::{
    ReclaimVisibility, register_cache_refresh_interval, register_namespace_lookup,
    register_nexus_validation, register_protected_namespaces,
};
pub use scanners::Scanner;

struct HistoryScan {
    branches: Arc<dyn scanner::history::Branches>,
    shards: std::num::NonZeroU32,
    frontend: Arc<dyn WorkflowService>,
}

pub struct Global {
    namespace: String,
    parent_identity: String,
    frontend: Frontend,
    config: Arc<Collection>,
    metrics: Handler,
    dlq: Arc<Dlq>,
    forwarding: parent_close::Forwarding,
    restore: Option<Arc<dyn crate::restore_namespace::RestoreActivities>>,
    migration: Option<migration::Bindings>,
    deletion: Option<deletion::Activities>,
    reclaim_visibility: Option<ReclaimVisibility>,
    history_scan: Option<HistoryScan>,
    bound_scanners: std::collections::BTreeMap<&'static str, Registry>,
    executions_starter: Option<Arc<dyn WorkflowService>>,
    scanner: Option<(TaskManager, Arc<dyn WorkflowService>)>,
    global_identity: Option<String>,
}

pub(crate) fn check_namespace(name: &str) -> Result<(), String> {
    if !name.starts_with("evals-") || name.len() <= 6 || name.trim() != name {
        return Err("global worker requires a dedicated evals- namespace".into());
    }
    Ok(())
}

fn check_restore_namespace(name: &str) -> Result<(), String> {
    check_namespace(name)?;
    match name.strip_prefix("evals-restore-") {
        Some(id) if !id.trim().is_empty() => Ok(()),
        _ => Err("restore requires a dedicated evals-restore- namespace".into()),
    }
}

impl Global {
    pub fn isolated(
        namespace: String,
        worker_address: &str,
        frontend: Frontend,
        config: Arc<Collection>,
        metrics: Handler,
        dlq: Arc<Dlq>,
        forwarding: parent_close::Forwarding,
    ) -> Result<Self, String> {
        check_namespace(&namespace)?;
        if worker_address.trim().is_empty() {
            return Err("parent-close requires a Worker membership address".into());
        }
        Ok(Self {
            namespace,
            parent_identity: format!("temporal-system@{worker_address}"),
            frontend,
            config,
            metrics,
            dlq,
            forwarding,
            restore: None,
            migration: None,
            deletion: None,
            reclaim_visibility: None,
            scanner: None,
            global_identity: None,
            history_scan: None,
            bound_scanners: Default::default(),
            executions_starter: None,
        })
    }

    /// Run the isolated global queue group once on each participating host.
    pub fn with_per_host_placement(mut self) -> Self {
        let hostname = gethostname::gethostname();
        self.global_identity = Some(format!("temporal-system@{}", hostname.to_string_lossy()));
        self
    }

    /// Never attach a restore implementation to an ordinary global worker.
    pub fn with_restore(
        mut self,
        activities: Arc<dyn crate::restore_namespace::RestoreActivities>,
    ) -> Result<Self, String> {
        check_restore_namespace(&self.namespace)?;
        if self.restore.is_some() {
            return Err("restore already configured".into());
        }
        self.restore = Some(activities);
        Ok(self)
    }

    pub fn with_migration(
        mut self,
        classic: Arc<dyn migration::Activities>,
        sharded: Arc<dyn migration::Activities>,
    ) -> Result<Self, String> {
        if self.migration.is_some() {
            return Err("migration already configured".into());
        }
        self.migration = Some(migration::Bindings::new(&self.namespace, classic, sharded)?);
        Ok(self)
    }

    /// Read counts from this isolated namespace without registering migration workflows.
    pub fn with_migration_counts(self, frontend: Arc<dyn WorkflowService>) -> Result<Self, String> {
        self.with_migration_reads(frontend, migration::Reads::Counts)
    }

    pub fn with_migration_reads(
        mut self,
        frontend: Arc<dyn WorkflowService>,
        reads: migration::Reads,
    ) -> Result<Self, String> {
        if self.migration.is_some() {
            return Err("migration already configured".into());
        }
        self.migration = Some(migration::Bindings::reads(
            &self.namespace,
            frontend,
            reads,
        )?);
        Ok(self)
    }

    /// The unfiltered History snapshot is restricted to an explicitly named read group.
    pub fn with_migration_watermarks(
        mut self,
        namespace: &str,
        history: Arc<dyn temporal_proto::temporal::server::api::historyservice::v1::history_service_server::HistoryService>,
    ) -> Result<Self, String> {
        let binding = self.migration.as_mut()
            .filter(|b| self.namespace == namespace && b.reads.is_some() && b.watermarks.is_none())
            .ok_or("migration watermarks require the same isolated read namespace and a single provider")?;
        binding.watermarks = Some(Arc::new(migration::watermarks::Reader(history)));
        Ok(self)
    }

    /// Allow a single status filter on the explicitly scoped watermark group.
    pub fn with_migration_waits(
        mut self,
        namespace: &str,
        remote: &str,
        history: Arc<dyn temporal_proto::temporal::server::api::historyservice::v1::history_service_server::HistoryService>,
    ) -> Result<Self, String> {
        let binding = self
            .migration
            .as_mut()
            .filter(|b| self.namespace == namespace && b.watermarks.is_some() && b.waits.is_none())
            .ok_or("migration waits require matching scoped watermarks and a single provider")?;
        if remote.is_empty() || remote.trim() != remote {
            return Err("migration waits require an explicit cluster filter".into());
        }
        binding.wait_cluster = Some(remote.into());
        binding.handover = Some(Arc::new(migration::wait_handover::Wait(
            history.clone(),
            Some(remote.into()),
            None,
        )));
        binding.waits = Some(Arc::new(migration::wait_replication::Wait(
            history,
            Some(remote.into()),
        )));
        Ok(self)
    }

    /// Only this opt-in group can change one other disposable namespace's state.
    pub fn with_migration_state(
        mut self,
        scope: migration::State,
        history:Arc<dyn temporal_proto::temporal::server::api::historyservice::v1::history_service_server::HistoryService>,
    ) -> Result<Self, String> {
        let binding = self
            .migration
            .as_mut()
            .filter(|b| {
                b.state.is_none()
                    && b.wait_cluster
                        .as_deref()
                        .is_some_and(|remote| scope.validate(&self.namespace, remote))
            })
            .ok_or(
                "state updates require distinct pinned migration identities and matching waits",
            )?;
        binding.control_id = Some(scope.control_id.clone());
        let scope = Arc::new(scope);
        binding.handover = Some(Arc::new(migration::wait_handover::Wait(
            history,
            binding.wait_cluster.clone(),
            Some(scope.clone()),
        )));
        binding.state = Some(scope);
        Ok(self)
    }

    /// Pin the reference cluster separately from the cluster catching up.
    pub fn with_migration_catchup(
        mut self,
        target: &str,
        reader: migration::Catchup,
    ) -> Result<Self, String> {
        let binding = self
            .migration
            .as_mut()
            .filter(|b| b.catchup.is_none())
            .ok_or("catchup requires one scoped wait group")?;
        let cluster = binding
            .wait_cluster
            .as_ref()
            .ok_or("catchup requires a scoped wait cluster")?;
        if target.is_empty() || target.trim() != target || target == cluster.as_str() {
            return Err("catchup requires a distinct explicit target".into());
        }
        binding.catchup = Some(Arc::new(migration::ScopedCatchup {
            reader,
            cluster: cluster.clone(),
            target: target.into(),
        }));
        Ok(self)
    }

    /// Add local metadata to an isolated read group without registering migration workflows.
    pub fn with_migration_metadata(
        mut self,
        metadata: migration::Metadata,
    ) -> Result<Self, String> {
        let provider: Arc<dyn migration::Activities> = Arc::new(metadata.scoped());
        let mut binding = match self.migration.take() {
            Some(binding) if binding.reads.is_some() && binding.metadata.is_none() => binding,
            Some(_) => return Err("migration already configured".into()),
            None => migration::Bindings::new(&self.namespace, provider.clone(), provider.clone())?,
        };
        binding.metadata = Some(provider);
        self.migration = Some(binding);
        Ok(self)
    }

    /// Target lookups require an isolated metadata group and never contact a peer.
    pub fn with_migration_target(
        mut self,
        target: migration::TargetCluster,
    ) -> Result<Self, String> {
        let binding = self
            .migration
            .as_mut()
            .filter(|b| b.metadata.is_some() && b.target.is_none())
            .ok_or("migration target requires scoped metadata and a single provider")?;
        if target.local_shards.is_some() {
            target.clusters.track_startup_shard_counts();
        }
        binding.target = Some(Arc::new(target));
        Ok(self)
    }

    pub fn with_migration_seed(
        mut self,
        namespace: &str,
        provider: migration::Seed,
    ) -> Result<Self, String> {
        let binding = self
            .migration
            .as_mut()
            .filter(|b| b.target.is_some() && b.seed.is_none() && self.namespace == namespace)
            .ok_or("migration seed requires the same scoped target namespace")?;
        binding.seed = Some(Arc::new(provider));
        Ok(self)
    }

    /// Install only the local visibility reads, independently of deletion metadata.
    pub fn with_reclaim_visibility(mut self, reader: ReclaimVisibility) -> Result<Self, String> {
        if self.namespace != reader.namespace || self.reclaim_visibility.is_some() {
            return Err("invalid or duplicate reclaim visibility scope".into());
        }
        self.reclaim_visibility = Some(reader);
        Ok(self)
    }

    pub fn with_deletion_metadata(
        mut self,
        metadata: temporal_persistence::manager::MetadataManager,
        endpoints: Arc<dyn crate::delete_namespace::validation::EndpointPages + Send>,
        current_cluster: &str,
    ) -> Self {
        self.deletion = Some(deletion::Activities {
            metadata,
            endpoints,
            current_cluster: current_cluster.to_owned(),
        });
        self
    }

    pub fn with_scanner(mut self, tasks: TaskManager, client: Arc<dyn WorkflowService>) -> Self {
        self.scanner = Some((tasks, client));
        self
    }

    pub fn with_history_scanner(
        mut self,
        branches: Arc<dyn scanner::history::Branches>,
        shards: std::num::NonZeroU32,
        frontend: Arc<dyn WorkflowService>,
    ) -> Self {
        self.history_scan = Some(HistoryScan {
            branches,
            shards,
            frontend,
        });
        self
    }

    fn queues(&self, parent_enabled: bool) -> Vec<(&'static str, Registry)> {
        let mut default = Registry::new();
        if let Some(activities) = &self.restore {
            crate::restore_namespace::register(&mut default, activities.clone());
        }
        dlq::register_workflow(&mut default);
        dlq::register_activities(&mut default, self.dlq.clone());
        if let Some(reader) = &self.reclaim_visibility {
            reader.register(&mut default);
        }
        if let Some(activities) = &self.deletion {
            register_cache_refresh_interval(&mut default, &self.config);
            register_protected_namespaces(&mut default, &self.config);
            register_nexus_validation(&mut default, &self.config, activities.endpoints.clone());
            deletion::register(&mut default, activities);
        }
        let migration = self
            .migration
            .as_ref()
            .map(|bindings| bindings.bind(&mut default));
        default.run_activities_as(CallerInfo::new("", caller_type::BACKGROUND_HIGH, ""));
        let mut activities = Registry::new();
        dlq::register_activities(&mut activities, self.dlq.clone());
        activities.run_activities_as(dlq::activity_caller());
        let mut result = vec![
            (DEFAULT_WORKER_TASK_QUEUE, default),
            (DLQ_ACTIVITY_TASK_QUEUE, activities),
        ];
        if let Some(queues) = migration {
            result.extend(queues);
        }
        // Go's scanner.Start registers the same handlers on its SQL scanner
        // queues. Include only dependencies admitted by the startup guards.
        let mut scan = Registry::new();
        if let Some((tasks, _)) = &self.scanner {
            scanner::register_workflow(&mut scan);
            scanner::register_activities(&mut scan, tasks.clone(), self.metrics.clone());
        }
        if let Some(history) = &self.history_scan {
            scanner::history::register_configured(
                &mut scan,
                history.branches.clone(),
                history.shards,
                &self.config,
            );
        }
        scan.run_activities_as(scanner::activity_caller());
        if self.scanner.is_some() {
            result.push((scanner::TASK_QUEUE, scan.clone()));
        }
        if self.history_scan.is_some() {
            result.push((scanner::history::TASK_QUEUE, scan));
        }
        result.extend(self.bound_scanners());
        if parent_enabled {
            let parent = parent_registration::registry(
                self.dlq.history.clone(),
                self.metrics.clone(),
                self.forwarding.clone(),
            );
            result.push((parent_close::TASK_QUEUE, parent));
        }
        result
    }

    fn options(&self, queue: &str, identity: &str) -> WorkerConfig {
        if queue == parent_close::TASK_QUEUE {
            return parent_registration::options(
                &self.namespace,
                &self.parent_identity,
                &self.config,
            );
        }
        let mut options = if queue == scanner::TASK_QUEUE
            || queue == scanner::history::TASK_QUEUE
            || self.bound_scanners.contains_key(queue)
        {
            let mut options = scanner::worker_config(&self.namespace, identity, &self.config);
            options.task_queue = queue.to_owned();
            options
        } else {
            WorkerConfig::new(&self.namespace, queue, identity)
        };
        options.client_name = client_name::SERVER;
        options.client_version = SERVER_VERSION;
        // Service.initScanner and parent-close receive the membership address.
        // workerManager receives os.Hostname. Keep ring placement unchanged.
        if self.global_identity.is_some()
            && matches!(queue, scanner::TASK_QUEUE | scanner::history::TASK_QUEUE)
        {
            options.identity.clone_from(&self.parent_identity);
        }
        if let Some(owner) = &self.global_identity
            && matches!(
                queue,
                DEFAULT_WORKER_TASK_QUEUE
                    | DLQ_ACTIVITY_TASK_QUEUE
                    | temporal_common::primitives::MIGRATION_ACTIVITY_TASK_QUEUE
                    | temporal_common::primitives::MIGRATION_SHARDED_ACTIVITY_TASK_QUEUE
            )
        {
            options.identity.clone_from(owner);
        }
        options
    }
}

#[async_trait]
impl NamespaceRuntime for Global {
    fn per_host_namespace(&self) -> Option<&str> {
        self.global_identity
            .as_ref()
            .map(|_| self.namespace.as_str())
    }

    fn components(&self, namespace: &Namespace) -> Vec<&'static str> {
        if namespace.name() != self.namespace {
            return Vec::new();
        }
        vec!["global"]
    }
    async fn run(
        &self,
        namespace: Arc<Namespace>,
        _: Vec<&'static str>,
        plan: WorkerPlan,
        stop: CancellationToken,
    ) -> Result<(), RuntimeError> {
        if namespace.name() != self.namespace
            || plan.namespace != self.namespace
            || self
                .migration
                .as_ref()
                .and_then(|b| b.control_id.as_deref())
                .is_some_and(|id| id != namespace.id())
        {
            return Err(RuntimeError::Fatal(
                "unexpected global worker namespace".into(),
            ));
        }
        let enabled = keys::ENABLE_PARENT_CLOSE_POLICY_WORKER.get(&self.config);
        let wake = Arc::new(tokio::sync::Notify::new());
        let signal = wake.clone();
        let (_, _subscription) = enabled.subscribe((), move |_| signal.notify_one());
        while !stop.is_cancelled() {
            let parent_enabled = enabled.get();
            let queues = self.queues(parent_enabled);
            parent_registration::validate(&queues, parent_enabled)?;
            queue_registration::validate(&queues, self.migration.as_ref(), self.restore.is_some())?;
            // Drain the startup RPC before winding down the queue workers.
            let group = CancellationToken::new();
            let startup = stop.child_token();
            let mut starters = JoinSet::new();
            let task_client = self.scanner.as_ref().map(|(_, client)| client);
            let history_client = self.history_scan.as_ref().map(|h| &h.frontend);
            for (client, make) in [
                (task_client, scanner::start_request as scanner::StartRequest),
                (history_client, scanner::history_request),
                (
                    self.executions_starter.as_ref(),
                    scanner::executions_request,
                ),
            ] {
                let Some(client) = client else { continue };
                let client = client.clone();
                let namespace = self.namespace.clone();
                let identity = plan.options.identity.clone();
                let token = startup.clone();
                starters.spawn(async move {
                    scanner::start_queue(client.as_ref(), &namespace, &identity, &token, make)
                        .await;
                });
            }
            let mut tasks = JoinSet::new();
            let leases = worker::HeartbeatGroup::new(&self.namespace, queues.len());
            for (queue, registry) in queues {
                let mut options = self.options(queue, &plan.options.identity);
                options.heartbeat_group = Some(leases.clone());
                tasks.spawn(worker::run(
                    self.frontend.clone(),
                    options,
                    Arc::new(registry),
                    group.clone(),
                ));
            }
            // A failed poller must not leave a second copy on the next start.
            let completed = tokio::select! {
                ()=stop.cancelled()=>None,
                ()=wake.notified()=>None,
                done=tasks.join_next()=>done,
            };
            startup.cancel();
            let mut started = Ok(());
            while let Some(result) = starters.join_next().await {
                started = started.and(result);
            }
            group.cancel();
            let mut results = completed.into_iter().collect::<Vec<_>>();
            while let Some(result) = tasks.join_next().await {
                results.push(result);
            }
            started.map_err(|e| RuntimeError::Start(e.to_string()))?;
            for result in results {
                result
                    .map_err(|e| RuntimeError::Start(e.to_string()))?
                    .map_err(|e| runtime_error(&e))?;
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn restore_requires_a_dedicated_namespace() {
        for name in [
            "temporal-system",
            "evals-other",
            "evals-restore-",
            "evals-restore- ",
        ] {
            assert!(super::check_restore_namespace(name).is_err());
        }
        assert!(super::check_restore_namespace("evals-restore-test").is_ok());
    }

    #[test]
    fn shared_namespaces_are_not_enabled() {
        for name in [
            "",
            "evals-",
            "default",
            "temporal-system",
            "temporal-system-global",
            "evals-test ",
        ] {
            assert!(super::check_namespace(name).is_err());
        }
        assert!(super::check_namespace("evals-global-test").is_ok());
    }
}
