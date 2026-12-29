//! Per-node matching queues and ownership of persistence leases.

use async_trait::async_trait;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, Weak};
use temporal_common::headers::{CallerInfo, caller_type, scope};
use temporal_common::metrics::{Handler, Tag, defs, tags};
use temporal_common::tqid::Partition;
use temporal_dynamicconfig::gradual::{self, GradualSubscription};
use temporal_dynamicconfig::{Collection, Subscription, keys};
use temporal_membership::ServiceResolver;
use temporal_namespace::Lookup;
use temporal_proto::temporal::api::enums::v1::TaskQueueType;
use temporal_proto::temporal::api::taskqueue::v1::TaskQueueStats;
use temporal_proto::temporal::server::api::persistence::v1::{
    PartitionScaleState, TaskQueueTypeUserData,
};
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

use crate::config::QueueConfig;
use crate::describe::{self, DescribeCache};
use crate::error::{Error, Result};
use crate::fc::{self, Readiness};
use crate::fc_manager::{ConcurrencyLimitSource, FcManager};
use crate::force_load::load_children;
use crate::lock;
use crate::nexus_endpoints::{self, NexusEndpoints};
use crate::outstanding::OutstandingPolls;
use crate::partition_engine::{ManagedPartition, PartitionEngine};
use crate::partition_routing::info_in_backlog;
use crate::physical_queue::{PartitionStats, PhysicalQueue, PhysicalQueueParts, QueueHost};
use crate::queue_key::{QueueKey, QueueVersion};
use crate::rate_limits::RateLimits;
use crate::reachability::WorkflowsExist;
use crate::scale_manager::ScaleManager;
use crate::scaling::scale_manager;
use crate::services::NodeServices;
use crate::task::Task;
use crate::unload::UnloadCause;
use crate::user_data::{UserDataManager, UserDataParts};
use crate::worker_polls::WorkerPolls;
use crate::workers::{Workers, task_queue_tag};

/// In nanoseconds.
const NO_POLLER_THRESHOLD: i64 = 120_000_000_000;

pub struct Engine {
    pub(crate) poll_log_limit: temporal_common::quotas::DynamicRateLimiter,
    pub services: NodeServices,
    pub partitions: PartitionEngine<Manager>,
    pub(crate) config: Arc<Collection>,
    readiness: Arc<Readiness>,
    pub(crate) stopping: TaskTracker,
    /// By poller ID.
    pub(crate) polls: OutstandingPolls,
    pub(crate) queries: crate::pending::Pending<
        temporal_proto::temporal::server::api::matchingservice::v1::QueryWorkflowResponse,
    >,
    pub(crate) nexus: crate::pending::Pending<
        temporal_proto::temporal::server::api::matchingservice::v1::DispatchNexusTaskResponse,
    >,
    loaded: AtomicI64,
    pub published: tokio::sync::Notify,
    pub(crate) user_data_writer: crate::user_data_rpc::UserDataWriter,
    pub(crate) workflows_exist: WorkflowsExist,
    pub(crate) workers: Workers,
    pub(crate) worker_polls: WorkerPolls,
    pub nexus_endpoints: Arc<NexusEndpoints>,
    stop: CancellationToken,
}

impl Engine {
    pub fn new(
        services: NodeServices,
        config: Arc<Collection>,
        resolver: Arc<dyn ServiceResolver>,
    ) -> Arc<Self> {
        let members = resolver.clone();
        let table_key = nexus_endpoints::routing_key();
        let local_host = services.local_host.clone();
        let nexus_endpoints = NexusEndpoints::new(
            &config,
            services.nexus_endpoints.clone(),
            services.cluster_id,
            services.queues.time.clone(),
            Box::new(move || {
                let owner = resolver.lookup(&table_key).map_err(|e| {
                    Error::unknown(format!(
                        "cannot resolve Nexus endpoints partition owner: {e}"
                    ))
                })?;
                Ok(owner.address() == local_host)
            }),
        );
        let limit = keys::MATCHING_MAX_LOADED_SINGLE_SESSION_QUEUES_GLOBAL.get(&config);
        let partitions = PartitionEngine::new(
            services.queues.namespaces.clone(),
            move || members.member_count(),
            move || limit.get(),
        );
        let readiness = Readiness::new(
            services.queues.time.clone(),
            services.concurrency.clone(),
            fc::Config::new(&config),
        );
        let user_data_writer =
            crate::user_data_rpc::user_data_writer(services.user_data_store.clone());
        let workers = Workers::new(
            &config,
            services.queues.metrics.clone(),
            services.queues.time.clone(),
        );
        let workflows_exist =
            WorkflowsExist::new(&config, services.visibility.clone(), &services.queues.time);
        let log_rps = keys::MATCHING_THROTTLED_LOG_RPS.get(&config);
        Arc::new(Self {
            poll_log_limit: temporal_common::quotas::DynamicRateLimiter::outgoing(move || {
                log_rps.get().max(0) as f64
            }),
            workflows_exist,
            workers,
            worker_polls: WorkerPolls::default(),
            nexus_endpoints: Arc::new(nexus_endpoints),
            stop: CancellationToken::new(),
            user_data_writer,
            services,
            partitions,
            config,
            readiness,
            stopping: TaskTracker::new(),
            nexus: Default::default(),
            queries: Default::default(),
            polls: OutstandingPolls::default(),
            loaded: AtomicI64::new(0),
            published: tokio::sync::Notify::new(),
        })
    }

    pub fn start(self: &Arc<Self>) {
        self.readiness.start();
        self.stopping
            .spawn(self.clone().evict_workers(self.stop.clone()));
    }

    pub async fn stop(&self) {
        self.stop.cancel();
        self.nexus_endpoints.stop();
        self.partitions.shutdown();
        self.stopping.close();
        self.stopping.wait().await;
        self.readiness.stop().await;
    }

    pub async fn load(self: &Arc<Self>, partition: &Partition) -> Result<(Arc<Manager>, bool)> {
        self.load_for(partition, false).await
    }

    /// The queues of exclusive workers count towards a limit once one of these workers polls.
    pub(crate) async fn load_for(
        self: &Arc<Self>,
        partition: &Partition,
        exclusive_worker: bool,
    ) -> Result<(Arc<Manager>, bool)> {
        let loaded = self
            .partitions
            .load(partition, exclusive_worker, |ns| {
                self.build(partition, ns.name())
            })
            .await?;
        if loaded.1 {
            self.published.notify_one();
        }
        Ok(loaded)
    }

    fn queue_metrics(&self, partition: &Partition, config: &QueueConfig) -> Handler {
        let queues = &self.services.queues;
        let namespace = queues
            .namespaces
            .cached(Lookup::Id(partition.namespace_id()));
        let state = namespace.map_or("", |ns| {
            if ns.is_active_in(&queues.current_cluster) {
                "active"
            } else {
                "passive"
            }
        });
        let mut all = vec![
            tags::operation(defs::names::MATCHING_TASK_QUEUE_PARTITION_MANAGER_SCOPE),
            tags::namespace_state(state),
        ];
        all.extend(partition_tags(partition, config));
        queues.metrics.with_tags(&all)
    }

    fn build(self: &Arc<Self>, partition: &Partition, namespace: &str) -> Result<Arc<Manager>> {
        let tq = partition.task_queue();
        let kind = TaskQueueType::try_from(partition.task_type())
            .map_err(|_| Error::invalid_argument("invalid task type"))?;
        let args = (namespace, tq.name(), kind);
        let config = Arc::new(QueueConfig::new(&self.config, namespace, tq));
        let services = self.services.queues.clone();
        let metrics = self.queue_metrics(partition, &config);
        let rates = Arc::new(RateLimits::new(
            keys::ADMIN_MATCHING_NAMESPACE_TO_PARTITION_DISPATCH_RATE
                .get(&self.config)
                .value(namespace),
            keys::ADMIN_MATCHING_NAMESPACE_TASKQUEUE_TO_PARTITION_DISPATCH_RATE
                .get(&self.config)
                .value(args),
            config.num_read_partitions() as i32,
            Arc::new(|| 1.0),
        ));
        let fair = partition.supports_fairness()
            && keys::MATCHING_ENABLE_FAIRNESS
                .get(&self.config)
                .value(args)
                .value(
                    partition.gradual_change_key().as_bytes(),
                    services.time.now().fixed_offset(),
                );
        let mut described = partition.is_root().then(|| {
            let ttl = keys::TASK_QUEUE_INFO_BY_BUILD_ID_TTL
                .get(&self.config)
                .value(args);
            describe::cache(ttl, services.time.clone())
        });
        let manager = Arc::new_cyclic(|weak: &Weak<Manager>| {
            let owner = weak.clone();
            let user_data = UserDataManager::new(UserDataParts {
                partition: partition.clone(),
                config: config.clone(),
                store: self.services.user_data_store.clone(),
                client: self.services.user_data_client.clone(),
                namespaces: services.namespaces.clone(),
                time: services.time.clone(),
                unload: Box::new(move |cause| {
                    if let Some(owner) = owner.upgrade() {
                        owner.unload(cause);
                    }
                }),
                caller: CallerInfo::background(namespace, caller_type::BACKGROUND_HIGH),
            });
            Manager {
                engine: Arc::downgrade(self),
                this: weak.clone(),
                partition: partition.clone(),
                queue: OnceLock::new(),
                versions: Mutex::default(),
                config: config.clone(),
                metrics: metrics.clone(),
                fair,
                closed: CancellationToken::new(),
                session_draining: AtomicBool::new(false),
                loaded_at: crate::clock::unix_nanos(services.time.as_ref()),
                user_data: Arc::new(user_data),
                rates: rates.clone(),
                scale: scale_manager(partition, &config, &metrics, services.time.clone()),
                concurrency_limits: OnceLock::new(),
                settings: Mutex::default(),
                described: described.take(),
            }
        });
        let host: Arc<dyn QueueHost> = manager.clone();
        let fc = FcManager::new(
            partition,
            rates.clone(),
            self.readiness.clone(),
            manager.concurrency_limit_source(self),
        );
        let queue = PhysicalQueue::new(PhysicalQueueParts {
            metrics: metrics.clone(),
            services,
            config,
            queue: QueueKey::unversioned(partition.clone()),
            is_fair: fair,
            fc: Arc::new(fc),
            rate_limits: rates.clone(),
            user_data: manager.user_data.watch_user_data(),
            host: Arc::downgrade(&host),
        })?;
        let weak = Arc::downgrade(&manager);
        rates.on_change(move || {
            if let Some(m) = weak.upgrade() {
                m.refresh_limiters();
            }
        });
        manager.queue.get_or_init(|| queue);
        Ok(manager)
    }
}

/// The tags of metrics about a partition.
pub(crate) fn partition_tags(partition: &Partition, config: &QueueConfig) -> Vec<Tag> {
    let name = partition.task_queue().name();
    let by_task_queue = config.breakdown_metrics_by_task_queue();
    let mut all = vec![
        tags::namespace(config.namespace()),
        tags::unsafe_task_queue(task_queue_tag(name, by_task_queue)),
        tags::partition(&partition.metric_tag(config.breakdown_metrics_by_partition())),
    ];
    if let Ok(kind) = TaskQueueType::try_from(partition.task_type()) {
        all.push(tags::task_queue_type(kind));
    }
    all
}

/// Changes of these settings have an effect while the partition is loaded.
struct Settings {
    _rates: [Subscription; 3],
    _fairness: GradualSubscription,
}

pub struct Manager {
    pub(crate) engine: Weak<Engine>,
    this: Weak<Self>,
    pub(crate) partition: Partition,
    queue: OnceLock<Arc<PhysicalQueue>>,
    versions: Mutex<HashMap<QueueVersion, Arc<PhysicalQueue>>>,
    pub(crate) config: Arc<QueueConfig>,
    /// With the tags of the partition.
    pub(crate) metrics: Handler,
    pub(crate) fair: bool,
    pub(crate) closed: CancellationToken,
    /// The worker is gone and its tasks are moved elsewhere.
    pub(crate) session_draining: AtomicBool,
    /// In unix nanoseconds.
    loaded_at: i64,
    pub user_data: Arc<UserDataManager>,
    pub rates: Arc<RateLimits>,
    /// Only the root partition has it.
    pub(crate) scale: Option<ScaleManager>,
    concurrency_limits: OnceLock<Subscription>,
    /// Until the partition is unloaded.
    settings: Mutex<Option<Settings>>,
    /// Answers that needed other partitions. Only the root partition has it.
    pub(crate) described: Option<DescribeCache>,
}

impl Manager {
    /// Fairness decides which tables are used, so the partition is loaded again when it changes, and
    /// then drains the other tables.
    fn follow_settings(&self, config: &Arc<Collection>) {
        let Ok(kind) = TaskQueueType::try_from(self.partition.task_type()) else {
            return;
        };
        let task_queue = self.partition.task_queue().name();
        let args = (self.config.namespace(), task_queue, kind);
        let weak = self.this.clone();
        let (fair, fairness) = gradual::subscribe(
            &keys::MATCHING_ENABLE_FAIRNESS.get(config),
            args,
            self.partition.gradual_change_key().as_bytes(),
            move |_| {
                if let Some(manager) = weak.upgrade() {
                    manager.unload(UnloadCause::ConfigChange);
                }
            },
        );
        *lock(&self.settings) = Some(Settings {
            _rates: self.rates.follow(config, args),
            _fairness: fairness,
        });
        if (fair && self.partition.supports_fairness()) != self.fair
            && let Some(this) = self.this.upgrade()
        {
            // It changed since the partition was built, which holds a lock that unloading needs.
            tokio::spawn(async move {
                let _ = this.initialized().await;
                this.unload(UnloadCause::ConfigChange);
            });
        }
    }

    /// Only activities are limited, if the namespace may use that.
    fn concurrency_limit_source(&self, engine: &Engine) -> ConcurrencyLimitSource {
        if self.partition.task_type() != TaskQueueType::Activity as i32 {
            return Box::new(|| Ok(None));
        }
        let is_enabled = keys::MATCHING_ENABLE_TASK_QUEUE_CONCURRENCY_LIMITS.get(&engine.config);
        let config = self.config.clone();
        let user_data = self.user_data.clone();
        Box::new(move || {
            if !is_enabled.value(config.namespace()) {
                return Ok(None);
            }
            let data = user_data.user_data()?;
            Ok(data.as_ref().and_then(|versioned| {
                let per_type = &versioned.data.as_ref()?.per_type;
                let config = per_type
                    .get(&(TaskQueueType::Activity as i32))?
                    .config
                    .as_ref()?;
                let limit = config.queue_concurrency_limit.as_ref()?.concurrency_limit?;
                Some((limit, versioned.version))
            }))
        })
    }

    fn refresh_limiters(&self) {
        self.queue().refresh_limiters();
        for queue in self.versioned_queues() {
            queue.refresh_limiters();
        }
    }

    pub(crate) fn active_versions(&self) -> Vec<QueueVersion> {
        lock(&self.versions).keys().cloned().collect()
    }
    pub(crate) fn versioned_queues(&self) -> Vec<Arc<PhysicalQueue>> {
        lock(&self.versions).values().cloned().collect()
    }
    /// The user data for the type of this partition.
    pub(crate) fn per_type_data<T>(
        &self,
        f: impl FnOnce(Option<&TaskQueueTypeUserData>) -> T,
    ) -> Result<T> {
        let data = self.user_data.user_data()?;
        let data = data.as_ref().and_then(|d| d.data.as_ref());
        Ok(f(
            data.and_then(|d| d.per_type.get(&self.partition.task_type()))
        ))
    }
    /// Whether the default queue, or the one of a build ID, has had a poller since `earliest`.
    pub(crate) fn has_poller_after(&self, build_id: &str, earliest: i64) -> bool {
        if build_id.is_empty() {
            return self.queue().has_poller_after(earliest);
        }
        let queue = lock(&self.versions)
            .get(&QueueVersion::build_id(build_id))
            .cloned();
        queue.is_some_and(|q| q.has_poller_after(earliest))
    }
    /// Counts a task that nobody may be there for. A partition that was loaded recently may not have
    /// got its polls yet.
    pub(crate) fn count_without_poller(&self, now: i64) {
        let earliest = now - NO_POLLER_THRESHOLD;
        if self.partition.is_root()
            && self.loaded_at < earliest
            && !self.queue().has_poller_after(earliest)
            && !self
                .versioned_queues()
                .iter()
                .any(|queue| queue.has_poller_after(earliest))
        {
            defs::NO_RECENT_POLLER_TASKS_PER_TASK_QUEUE_COUNTER
                .with(&self.metrics)
                .record(1);
        }
    }
    pub(crate) fn remove_poller(&self, identity: &str) {
        self.queue().remove_poller(identity);
        for queue in lock(&self.versions).values() {
            queue.remove_poller(identity);
        }
    }
    pub(crate) fn default_priority(&self, task: &mut Task) {
        if task.effective_priority == 0 {
            task.effective_priority =
                crate::task::EFFECTIVE_PRIORITY_FACTOR * self.config.default_priority_key();
        }
    }
    pub fn queue(&self) -> &Arc<PhysicalQueue> {
        self.queue
            .get()
            .expect("queue installed before publication")
    }

    /// The queue for a task or a poll, which also keep the partition loaded, unless it has no such
    /// queue.
    pub(crate) async fn physical(&self, version: QueueVersion) -> Result<Arc<PhysicalQueue>> {
        let versioned = version != QueueVersion::Unversioned;
        let queue = self.physical_unmarked(version).await?;
        if versioned {
            self.queue().mark_alive();
        }
        Ok(queue)
    }

    /// The queue, without keeping the partition loaded.
    pub(crate) async fn physical_unmarked(
        &self,
        version: QueueVersion,
    ) -> Result<Arc<PhysicalQueue>> {
        if version == QueueVersion::Unversioned {
            return Ok(self.queue().clone());
        }
        // Their queues all have the same name in the database.
        if !self.partition.supports_versioning() {
            return Err(Error::internal(
                "versioned queues can't be used in partitions that don't support versioning",
            ));
        }
        let queue = {
            let mut versions = lock(&self.versions);
            if self.closed.is_cancelled() {
                return Err(crate::user_data::task_queue_closed());
            }
            if let Some(q) = versions.get(&version) {
                q.clone()
            } else {
                let engine = self
                    .engine
                    .upgrade()
                    .ok_or_else(crate::user_data::task_queue_closed)?;
                let host: Arc<dyn QueueHost> = self
                    .this
                    .upgrade()
                    .ok_or_else(crate::user_data::task_queue_closed)?;
                let services = engine.services.queues.clone();
                let fc = FcManager::new(
                    &self.partition,
                    self.rates.clone(),
                    engine.readiness.clone(),
                    self.concurrency_limit_source(&engine),
                );
                let q = PhysicalQueue::new(PhysicalQueueParts {
                    metrics: self.metrics.clone(),
                    services,
                    config: self.config.clone(),
                    queue: QueueKey::new(self.partition.clone(), version.clone()),
                    is_fair: self.fair,
                    fc: Arc::new(fc),
                    rate_limits: self.rates.clone(),
                    user_data: self.user_data.watch_user_data(),
                    host: Arc::downgrade(&host),
                })?;
                versions.insert(version, q.clone());
                q.start();
                q
            }
        };
        if let Err(e) = queue.wait_until_initialized().await {
            self.unload_queue(queue, UnloadCause::InitError);
            return Err(e);
        }
        Ok(queue)
    }

    pub(crate) fn revisions(&self) -> bool {
        self.engine.upgrade().is_some_and(|e| {
            keys::USE_REVISION_NUMBER_FOR_WORKER_VERSIONING
                .get(&e.config)
                .value(self.config.namespace())
        })
    }

    pub(crate) fn unload(&self, cause: UnloadCause) {
        if let (Some(engine), Some(owner)) = (self.engine.upgrade(), self.this.upgrade()) {
            engine
                .partitions
                .unload(&self.partition, Some(&owner), cause);
        }
    }

    /// Tasks of child partitions may wait for the poller that caused this root to be loaded.
    fn load_children_when_ready(&self) {
        if !self.partition.is_root() {
            return;
        }
        let Some(this) = self.this.upgrade() else {
            return;
        };
        let Some(engine) = self.engine.upgrade() else {
            return;
        };
        let services = engine.services.queues.clone();
        let namespace = self.config.namespace();
        let caller = CallerInfo::background(namespace, caller_type::BACKGROUND_HIGH);
        let closed = self.closed.clone();
        let load = async move {
            if this.initialized().await.is_err() {
                return;
            }
            let scaled = this
                .user_data
                .partition_scale()
                .map_or(0, |scale| scale.read);
            let partitions = match scaled {
                0 => this.config.num_read_partitions() as i32,
                read => read,
            };
            let client = &*services.matching;
            load_children(&this.partition, partitions, client, &this.metrics).await;
        };
        tokio::spawn(scope::background(caller, async move {
            tokio::select! {
                () = closed.cancelled() => {}
                () = load => {}
            }
        }));
    }

    /// Applies the rate limits in the user data.
    pub fn refresh_config(&self) -> Result<()> {
        let data = self.user_data.user_data()?;
        let config = data
            .as_ref()
            .and_then(|d| d.data.as_ref()?.per_type.get(&self.partition.task_type()))
            .and_then(|d| d.config.as_ref());
        self.rates.set_task_queue_config(config);
        Ok(())
    }
}

#[async_trait]
impl ManagedPartition for Manager {
    fn partition(&self) -> &Partition {
        &self.partition
    }
    fn start(&self) {
        if let Some(engine) = self.engine.upgrade()
            && self.partition.task_type() == TaskQueueType::Activity as i32
        {
            let weak = self.this.clone();
            let setting = keys::MATCHING_ENABLE_TASK_QUEUE_CONCURRENCY_LIMITS.get(&engine.config);
            let (_, subscription) = setting.subscribe(self.config.namespace(), move |_| {
                if let Some(manager) = weak.upgrade() {
                    manager.refresh_limiters();
                }
            });
            self.concurrency_limits.get_or_init(|| subscription);
        }
        if let Some(engine) = self.engine.upgrade() {
            self.follow_settings(&engine.config);
        }
        self.user_data.start();
        self.queue().start();
        let mut data = self.user_data.watch_user_data();
        let weak = self.this.clone();
        let closed = self.closed.clone();
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = closed.cancelled() => return,
                    changed = data.changed() => if changed.is_err() { return },
                }
                let Some(m) = weak.upgrade() else { return };
                // Fails only if the partition is closed.
                let _ = m.refresh_config();
                m.queue().user_data_changed();
                let queues: Vec<_> = lock(&m.versions).values().cloned().collect();
                for q in queues {
                    q.user_data_changed();
                }
            }
        });
        self.load_children_when_ready();
        if let (Some(engine), Some(this)) = (self.engine.upgrade(), self.this.upgrade()) {
            this.start_jobs(&engine);
        }
    }
    async fn initialized(&self) -> Result<()> {
        self.user_data.wait_until_initialized().await?;
        self.queue().wait_until_initialized().await
    }
    fn stop(&self, cause: UnloadCause) {
        self.closed.cancel();
        lock(&self.settings).take();
        if let Some(scale) = &self.scale {
            scale.stop();
        }
        let versions = std::mem::take(&mut *lock(&self.versions));
        let queue = self.queue().clone();
        let user_data = self.user_data.clone();
        if let (Some(engine), Some(this)) = (self.engine.upgrade(), self.this.upgrade()) {
            engine.stopping.spawn(async move {
                if let Some(scale) = &this.scale {
                    scale.stopped().await;
                }
                // All save their state before anything waits for jobs, because a job may wait until
                // the partition is loaded again, which waits for the saved state.
                queue.stop(cause).await;
                for q in versions.values() {
                    q.stop(cause).await;
                }
                user_data.stop();
                queue.stopped().await;
                for q in versions.values() {
                    q.stopped().await;
                }
                user_data.stopped().await;
            });
        }
    }
}

#[async_trait]
impl QueueHost for Manager {
    async fn wait_for_user_data_write(&self) -> Result<()> {
        self.user_data.latest_user_data().await.map(|_| ())
    }

    fn unload_queue(&self, queue: Arc<PhysicalQueue>, cause: UnloadCause) {
        if Arc::ptr_eq(self.queue(), &queue) {
            self.unload(cause);
            return;
        }
        let mut versions = lock(&self.versions);
        let key = &queue.key().version;
        if versions.get(key).is_some_and(|q| Arc::ptr_eq(q, &queue)) {
            versions.remove(key);
            if let Some(engine) = self.engine.upgrade() {
                engine.stopping.spawn(async move {
                    queue.stop(cause).await;
                    queue.reprocess_redirected_tasks_after_stop();
                    queue.stopped().await;
                });
            }
        }
    }
    fn start_scale_manager(&self, state: Option<PartitionScaleState>) {
        if let (Some(scale), Some(this)) = (&self.scale, self.this.upgrade()) {
            scale.start(state, this);
        }
    }
    async fn add_spooled_task(&self, task: Task, queue: &PhysicalQueue) -> Result<()> {
        let mut task = task;
        let backlog = &queue.key().version;
        let info = task
            .event_data()
            .ok_or_else(|| Error::internal("missing task event"))?;
        let info_in_backlog = info_in_backlog(info, backlog);
        let route = self.route(&info_in_backlog, None).await?;
        if let Some(spool) = &route.queues.spool
            && spool.to_deployment() != backlog.to_deployment()
        {
            // A pinned activity was taken for an independent one, since no worker of its version
            // had polled for activities yet.
            let spool = self.physical_unmarked(spool.clone()).await?;
            spool.spool_task(info.clone()).await?;
            task.moved();
            return Ok(());
        }
        route.apply(&mut task, Some(backlog));
        // A waiting task gets here again and again, which must not keep an idle partition loaded.
        let target = self.physical_unmarked(route.queues.dispatch).await?;
        target.add_task_to_matcher(&Arc::new(task))
    }
    fn count_queue(&self, _: &QueueVersion, delta: i64) {
        if let Some(engine) = self.engine.upgrade() {
            engine.loaded.fetch_add(delta, Ordering::Relaxed);
        }
    }
    async fn adjusted_stats(&self, queue: &PhysicalQueue) -> TaskQueueStats {
        // Fails only if the partition is closed.
        let Ok(shares) = PartitionStats::capture(self.queue()) else {
            return TaskQueueStats::default();
        };
        let info = queue.describe(Some(&shares), false, false);
        info.task_queue_stats.unwrap_or_default()
    }
}
