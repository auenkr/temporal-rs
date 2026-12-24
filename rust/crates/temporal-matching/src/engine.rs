//! Per-node matching queues and ownership of persistence leases.

use async_trait::async_trait;
use std::collections::HashMap;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, Weak};
use temporal_common::headers::{CallerInfo, caller_type};
use temporal_common::tqid::Partition;
use temporal_dynamicconfig::{Collection, keys};
use temporal_membership::ServiceResolver;
use temporal_proto::temporal::api::enums::v1::TaskQueueType;
use temporal_proto::temporal::api::taskqueue::v1::TaskQueueStats;
use temporal_proto::temporal::server::api::persistence::v1::PartitionScaleState;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

use crate::config::QueueConfig;
use crate::error::{Error, Result};
use crate::fc::client::{
    BatchRequest, BatchResponse, ConcurrencyClient, WaitRequest, WaitResponse,
};
use crate::fc::{self, Readiness};
use crate::fc_manager::FcManager;
use crate::lock;
use crate::partition_engine::{ManagedPartition, PartitionEngine};
use crate::physical_queue::{PhysicalQueue, PhysicalQueueParts, QueueHost};
use crate::queue_key::{QueueKey, QueueVersion};
use crate::rate_limits::RateLimits;
use crate::services::NodeServices;
use crate::task::Task;
use crate::unload::UnloadCause;
use crate::user_data::{UserDataManager, UserDataParts};

struct RemoteSlots;

#[async_trait]
impl ConcurrencyClient for RemoteSlots {
    async fn batch(&self, _: BatchRequest, _: Option<Instant>) -> Result<BatchResponse> {
        Err(Error::unimplemented("matching concurrency reservations"))
    }

    async fn wait(&self, _: WaitRequest) -> Result<WaitResponse> {
        Err(Error::unimplemented("matching concurrency wait"))
    }
}

pub struct Engine {
    pub services: NodeServices,
    pub partitions: PartitionEngine<Manager>,
    config: Arc<Collection>,
    readiness: Arc<Readiness>,
    stopping: TaskTracker,
    pub polls: Mutex<HashMap<String, CancellationToken>>,
    loaded: AtomicI64,
}

impl Engine {
    pub fn new(
        services: NodeServices,
        config: Arc<Collection>,
        resolver: Arc<dyn ServiceResolver>,
    ) -> Arc<Self> {
        let limit = keys::MATCHING_MAX_LOADED_SINGLE_SESSION_QUEUES_GLOBAL.get(&config);
        let partitions = PartitionEngine::new(
            services.queues.namespaces.clone(),
            move || resolver.member_count(),
            move || limit.get(),
        );
        let readiness = Readiness::new(
            services.queues.time.clone(),
            Arc::new(RemoteSlots),
            fc::Config::new(&config),
        );
        Arc::new(Self {
            services,
            partitions,
            config,
            readiness,
            stopping: TaskTracker::new(),
            polls: Mutex::default(),
            loaded: AtomicI64::new(0),
        })
    }

    pub fn start(&self) {
        self.readiness.start();
    }

    pub async fn stop(&self) {
        self.partitions.shutdown();
        self.stopping.close();
        self.stopping.wait().await;
        self.readiness.stop().await;
    }

    pub async fn load(self: &Arc<Self>, partition: &Partition) -> Result<(Arc<Manager>, bool)> {
        self.partitions
            .load(partition, false, |ns| self.build(partition, ns.name()))
            .await
    }

    fn build(self: &Arc<Self>, partition: &Partition, namespace: &str) -> Result<Arc<Manager>> {
        let tq = partition.task_queue();
        let kind = TaskQueueType::try_from(partition.task_type())
            .map_err(|_| Error::invalid_argument("invalid task type"))?;
        let args = (namespace, tq.name(), kind);
        let config = Arc::new(QueueConfig::new(&self.config, namespace, tq));
        let services = self.services.queues.clone();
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
                user_data: Arc::new(user_data),
                rates: rates.clone(),
                scale: Mutex::default(),
            }
        });
        let host: Arc<dyn QueueHost> = manager.clone();
        let fc = FcManager::new(
            partition,
            rates.clone(),
            self.readiness.clone(),
            Box::new(|| Ok(None)),
        );
        let queue = PhysicalQueue::new(PhysicalQueueParts {
            metrics: services.metrics.clone(),
            services,
            config,
            queue: QueueKey::unversioned(partition.clone()),
            is_fair: fair,
            fc: Arc::new(fc),
            rate_limits: rates.clone(),
            user_data: manager.user_data.watch_user_data(),
            host: Arc::downgrade(&host),
        })?;
        let weak = Arc::downgrade(&queue);
        rates.on_change(move || {
            if let Some(queue) = weak.upgrade() {
                queue.refresh_limiters();
            }
        });
        manager.queue.get_or_init(|| queue);
        Ok(manager)
    }
}

pub struct Manager {
    engine: Weak<Engine>,
    this: Weak<Self>,
    partition: Partition,
    queue: OnceLock<Arc<PhysicalQueue>>,
    pub user_data: Arc<UserDataManager>,
    pub rates: Arc<RateLimits>,
    scale: Mutex<Option<PartitionScaleState>>,
}

impl Manager {
    pub fn queue(&self) -> &Arc<PhysicalQueue> {
        self.queue
            .get()
            .expect("queue installed before publication")
    }

    fn unload(&self, cause: UnloadCause) {
        if let (Some(engine), Some(owner)) = (self.engine.upgrade(), self.this.upgrade()) {
            engine
                .partitions
                .unload(&self.partition, Some(&owner), cause);
        }
    }

    pub fn check_config(&self) -> Result<()> {
        let data = self.user_data.user_data()?;
        let data = data.as_ref().and_then(|d| d.data.as_ref());
        let config = data
            .and_then(|d| d.per_type.get(&self.partition.task_type()))
            .and_then(|d| d.config.as_ref());
        if config.is_some_and(|c| c.queue_concurrency_limit.is_some()) {
            return Err(Error::unimplemented("matching concurrency limits"));
        }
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
        self.user_data.start();
        self.queue().start();
    }
    async fn initialized(&self) -> Result<()> {
        self.user_data.wait_until_initialized().await?;
        self.queue().wait_until_initialized().await
    }
    fn stop(&self, cause: UnloadCause) {
        let queue = self.queue().clone();
        let user_data = self.user_data.clone();
        if let Some(engine) = self.engine.upgrade() {
            engine.stopping.spawn(async move {
                queue.stop(cause).await;
                user_data.stop();
                queue.stopped().await;
                user_data.stopped().await;
            });
        }
    }
}

#[async_trait]
impl QueueHost for Manager {
    fn unload_queue(&self, queue: Arc<PhysicalQueue>, cause: UnloadCause) {
        if Arc::ptr_eq(self.queue(), &queue) {
            self.unload(cause);
        }
    }
    fn start_scale_manager(&self, state: Option<PartitionScaleState>) {
        *lock(&self.scale) = state;
    }
    async fn add_spooled_task(&self, task: Task, queue: &PhysicalQueue) -> Result<()> {
        queue.add_task_to_matcher(&Arc::new(task))
    }
    fn count_queue(&self, _: &QueueVersion, delta: i64) {
        if let Some(engine) = self.engine.upgrade() {
            engine.loaded.fetch_add(delta, Ordering::Relaxed);
        }
    }
    async fn adjusted_stats(&self, queue: &PhysicalQueue) -> TaskQueueStats {
        crate::stats::aggregate_stats(&queue.stats_by_priority(true))
    }
}
