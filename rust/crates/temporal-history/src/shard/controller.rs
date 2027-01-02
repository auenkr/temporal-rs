//! Decides which shards this host has (`controller_impl.go`, `context_factory.go`).

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Mutex, PoisonError, RwLock, RwLockReadGuard, RwLockWriteGuard, Weak};
use std::time::Instant;

use async_trait::async_trait;
use futures_util::future::join_all;
use temporal_common::error::ServiceError;
use temporal_common::headers::scope;
use temporal_common::metrics::defs::names;
use temporal_common::metrics::{Handler, TimerDef, defs, tags};
use temporal_common::shard::workflow_shard;
use temporal_membership::{HostInfo, ServiceResolver};
use tokio::sync::{Semaphore, watch};
use tokio::task::{JoinHandle, JoinSet};
use tokio_util::sync::CancellationToken;

use super::context::{CloseCallback, ShardImpl};
use super::ownership::Ownership;
use super::{Config, ShardContext, ShardCount, ShardServices, is_shard_ownership_lost};
use crate::error::{Error, Result};
use crate::time::Duration;

/// How long to wait for a new shard before the controller goes on with others.
const ENGINE_TIMEOUT: Duration = Duration::SECOND;
const MAX_LINGER_TIME: Duration = Duration::MINUTE;

/// The part of a shard that the controller uses.
#[async_trait]
pub trait ControllableShard: Send + Sync + 'static {
    fn id(&self) -> i32;
    fn valid(&self) -> bool;
    /// Waits until the shard is acquired for the first time.
    async fn acquired(&self) -> Result<()>;
    async fn verify_owned(&self) -> Result<()>;
    async fn close(&self);
}

#[async_trait]
impl ControllableShard for ShardImpl {
    fn id(&self) -> i32 {
        self.id
    }

    fn valid(&self) -> bool {
        self.is_valid()
    }

    async fn acquired(&self) -> Result<()> {
        self.wait_for_engine().await.map(drop)
    }

    async fn verify_owned(&self) -> Result<()> {
        self.check_ownership().await
    }

    async fn close(&self) {
        self.finish_stop().await;
    }
}

pub trait ShardFactory: Send + Sync + 'static {
    type Shard: ControllableShard;

    /// Creates a shard, which starts to acquire itself.
    fn create(
        &self,
        shard_id: i32,
        close_callback: CloseCallback<Self::Shard>,
    ) -> Result<Arc<Self::Shard>>;
}

pub struct ShardImplFactory {
    services: Arc<ShardServices>,
    sequence: AtomicI64,
}

impl Controller<ShardImplFactory> {
    pub(crate) fn services(&self) -> &ShardServices {
        &self.factory.services
    }
}

impl ShardImplFactory {
    pub fn new(services: Arc<ShardServices>) -> Self {
        Self {
            services,
            sequence: AtomicI64::new(0),
        }
    }
}

impl ShardFactory for ShardImplFactory {
    type Shard = ShardImpl;

    fn create(
        &self,
        shard_id: i32,
        close_callback: CloseCallback<ShardImpl>,
    ) -> Result<Arc<ShardImpl>> {
        let owner = format!(
            "{}-{}-{}",
            self.services.host_identity,
            self.sequence.fetch_add(1, Ordering::Relaxed) + 1,
            uuid::Uuid::new_v4()
        );
        let shard = ShardImpl::new(shard_id, owner, self.services.clone(), close_callback);
        shard.start();
        Ok(shard)
    }
}

struct Shards<S> {
    by_id: HashMap<i32, Arc<S>>,
    stopped: bool,
}

/// The shards of this host. It loads them when the ring assigns them to it or when a request needs
/// one, and closes them when the ring assigns them to others.
pub struct Controller<F: ShardFactory> {
    me: Weak<Self>,
    config: Config,
    factory: F,
    metrics: Handler,
    ownership: Ownership,
    shards: RwLock<Shards<F::Shard>>,
    /// Addresses of shards that are about to close but still wait for the new owner.
    lingering: Mutex<HashSet<usize>>,
    count: watch::Sender<Option<usize>>,
    /// Whether all shards of this host were acquired once. `false` if the controller stopped before.
    ready: watch::Sender<Option<bool>>,
    /// Ends the latest check for `ready`.
    readiness: Mutex<CancellationToken>,
    stop: CancellationToken,
    tasks: Mutex<Vec<JoinHandle<()>>>,
}

impl<F: ShardFactory> Controller<F> {
    pub fn new(
        config: Config,
        factory: F,
        resolver: Arc<dyn ServiceResolver>,
        host: HostInfo,
        metrics: &Handler,
    ) -> Arc<Self> {
        let metrics = metrics.with_tags(&[tags::operation(names::HISTORY_SHARD_CONTROLLER_SCOPE)]);
        let ownership = Ownership {
            resolver,
            host,
            metrics: metrics.clone(),
        };
        Arc::new_cyclic(|me| Self {
            me: me.clone(),
            config,
            factory,
            metrics,
            ownership,
            shards: RwLock::new(Shards {
                by_id: HashMap::new(),
                stopped: false,
            }),
            lingering: Mutex::default(),
            count: watch::Sender::new(None),
            ready: watch::Sender::new(None),
            readiness: Mutex::default(),
            stop: CancellationToken::new(),
            tasks: Mutex::default(),
        })
    }

    fn read(&self) -> RwLockReadGuard<'_, Shards<F::Shard>> {
        self.shards.read().unwrap_or_else(PoisonError::into_inner)
    }

    fn write(&self) -> RwLockWriteGuard<'_, Shards<F::Shard>> {
        self.shards.write().unwrap_or_else(PoisonError::into_inner)
    }

    /// Follows the membership ring from now on.
    pub fn start(&self) -> Result<()> {
        // Keep registration and publication of the listener tasks together. Otherwise a
        // concurrent stop could remove the listener before start finished registering it.
        let mut tasks = lock(&self.tasks);
        if !tasks.is_empty() || self.read().stopped {
            return Ok(());
        }
        let me = self.me.clone();
        let acquire = move || {
            let controller = me.upgrade();
            async move {
                if let Some(controller) = controller {
                    controller.acquire_shards().await;
                }
            }
        };
        let interval = self.config.acquire_shard_interval.get();
        let started = self.ownership.start(interval, &self.stop, acquire)?;
        tasks.extend(started);
        tracing::info!("Shard controller started");
        Ok(())
    }

    /// Closes all shards.
    pub async fn stop(&self) {
        let tasks = {
            let mut tasks = lock(&self.tasks);
            if tasks.is_empty() {
                return;
            }
            self.write().stopped = true;
            std::mem::take(&mut *tasks)
        };
        self.ready.send_if_modified(|ready| {
            let waiting = ready.is_none();
            if waiting {
                *ready = Some(false);
            }
            waiting
        });
        self.ownership.remove_listener();
        self.stop.cancel();
        join_all(tasks).await;

        let shards = std::mem::take(&mut self.write().by_id);
        join_all(shards.values().map(|shard| shard.close())).await;
        tracing::info!("Shard controller stopped");
    }

    /// Waits until this host has had all of its shards at a time.
    pub async fn initial_shards_acquired(&self) -> Result<()> {
        let mut ready = self.ready.subscribe();
        // The sender lives as long as `self`.
        match ready.wait_for(Option::is_some).await.map(|ready| *ready) {
            Ok(Some(true)) => Ok(()),
            _ => Err(ServiceError::cancelled("context canceled").into()),
        }
    }

    /// The number of shards, including ones that are about to close.
    pub fn shard_count(&self) -> ShardCount {
        self.count.subscribe()
    }

    pub fn shard_ids(&self) -> Vec<i32> {
        self.read().by_id.keys().copied().collect()
    }

    pub fn shard_of_workflow(
        &self,
        namespace_id: &str,
        workflow_id: &str,
    ) -> Result<Arc<F::Shard>> {
        self.shard(workflow_shard(
            namespace_id,
            workflow_id,
            self.config.shard_count,
        ))
    }

    /// The shard if this host has it now. Unlike `shard`, this never loads one.
    pub fn loaded(&self, shard_id: i32) -> Option<Arc<F::Shard>> {
        let shards = self.read();
        let shard = shards.by_id.get(&shard_id);
        shard.filter(|shard| shard.valid()).cloned()
    }

    /// Returns the shard, which may not be acquired yet. Fails if another host should have it.
    pub fn shard(&self, shard_id: i32) -> Result<Arc<F::Shard>> {
        let start = Instant::now();
        let shard = self.get_or_create(shard_id);
        self.record_since(defs::GET_ENGINE_FOR_SHARD_LATENCY, start);
        shard
    }

    fn record_since(&self, timer: TimerDef, start: Instant) {
        timer.with(&self.metrics).record(start.elapsed().into());
    }

    fn get_or_create(&self, shard_id: i32) -> Result<Arc<F::Shard>> {
        if shard_id <= 0 {
            return Err(Error::invalid_argument(
                "shard Id cannot be equal or lower than zero",
            ));
        }
        if shard_id > self.config.shard_count {
            return Err(Error::invalid_argument(
                "shard Id cannot be larger than max shard count",
            ));
        }
        let valid = |shards: &Shards<F::Shard>| {
            let shard = shards.by_id.get(&shard_id);
            shard.filter(|shard| shard.valid()).cloned()
        };
        if let Some(shard) = valid(&self.read()) {
            return Ok(shard);
        }

        let mut shards = self.write();
        if let Some(shard) = valid(&shards) {
            return Ok(shard);
        }
        // The callback of an invalid shard is going to close it.
        self.remove(&mut shards, shard_id, None);
        self.ownership.verify(shard_id)?;
        if shards.stopped {
            let message = format!(
                "ControllerImpl for host '{}' shutting down",
                self.ownership.host.address()
            );
            return Err(ServiceError::unknown(message).into());
        }
        let shard = self.factory.create(shard_id, self.close_callback())?;
        shards.by_id.insert(shard_id, shard.clone());
        defs::SHARD_CONTEXT_CREATED_COUNTER
            .with(&self.metrics)
            .record(1);
        tracing::info!(shard_id, shards = shards.by_id.len(), "Shard created");
        Ok(shard)
    }

    fn close_callback(&self) -> CloseCallback<F::Shard> {
        let me = self.me.clone();
        Arc::new(move |shard| {
            let me = me.clone();
            tokio::spawn(async move {
                match me.upgrade() {
                    Some(controller) => controller.remove_and_close(&shard).await,
                    None => shard.close().await,
                }
            });
        })
    }

    /// Removes the shard, or only `expected` if it is given.
    fn remove(
        &self,
        shards: &mut Shards<F::Shard>,
        shard_id: i32,
        expected: Option<&Arc<F::Shard>>,
    ) -> Option<Arc<F::Shard>> {
        let current = shards.by_id.get(&shard_id)?;
        if expected.is_some_and(|expected| !Arc::ptr_eq(expected, current)) {
            return None;
        }
        let removed = shards.by_id.remove(&shard_id);
        tracing::info!(shard_id, shards = shards.by_id.len(), "Shard removed");
        defs::SHARD_CONTEXT_REMOVED_COUNTER
            .with(&self.metrics)
            .record(1);
        removed
    }

    pub async fn close_shard(&self, shard_id: i32) {
        let start = Instant::now();
        let shard = self.remove(&mut self.write(), shard_id, None);
        if let Some(shard) = shard {
            shard.close().await;
        }
        self.record_since(defs::REMOVE_ENGINE_FOR_SHARD_LATENCY, start);
    }

    async fn remove_and_close(&self, shard: &Arc<F::Shard>) {
        let start = Instant::now();
        defs::SHARD_CONTEXT_CLOSED_COUNTER
            .with(&self.metrics)
            .record(1);
        self.remove(&mut self.write(), shard.id(), Some(shard));
        // Also if another one has replaced it.
        shard.close().await;
        self.record_since(defs::REMOVE_ENGINE_FOR_SHARD_LATENCY, start);
    }

    /// Closes a shard that belongs to another host now, once that host has acquired it. Until then
    /// this host still can process requests. This does not wait, because the new owners of other
    /// shards may wait for this host in the same way.
    fn linger_then_close(self: &Arc<Self>, shard_id: i32) {
        let Some(shard) = self.read().by_id.get(&shard_id).cloned() else {
            return;
        };
        let address = Arc::as_ptr(&shard).addr();
        if !lock(&self.lingering).insert(address) {
            return;
        }
        let me = self.clone();
        scope::spawn(async move {
            me.linger(&*shard).await;
            me.remove_and_close(&shard).await;
            // The shard lives until here, so no other one has its address.
            lock(&me.lingering).remove(&address);
        });
    }

    async fn linger(&self, shard: &F::Shard) {
        let start = tokio::time::Instant::now();
        let limit = self
            .config
            .shard_linger_time_limit
            .get()
            .min(MAX_LINGER_TIME);
        let deadline = start + limit.to_std();
        let qps = self.config.shard_linger_ownership_check_qps.get();
        let interval = if qps > 0 {
            Duration::SECOND / qps
        } else {
            MAX_LINGER_TIME * 2
        };
        let mut next = start;
        while shard.valid() {
            let in_time = next <= deadline
                && tokio::select! {
                    () = self.stop.cancelled() => false,
                    () = tokio::time::sleep_until(next) => true,
                };
            if !in_time {
                tracing::info!(shard_id = shard.id(), "shardLinger: wait timed out");
                defs::SHARD_LINGER_TIMEOUTS.with(&self.metrics).record(1);
                return;
            }
            // The shard becomes invalid if it finds a new owner.
            let _ = shard.verify_owned().await;
            next = (next + interval.to_std()).max(tokio::time::Instant::now());
        }
        defs::SHARD_LINGER_SUCCESS
            .with(&self.metrics)
            .record(start.elapsed().into());
    }

    fn concurrency(&self) -> usize {
        usize::try_from(self.config.acquire_shard_concurrency.get())
            .unwrap_or(0)
            .max(1)
    }

    /// Loads all shards that this host should have, and closes the others.
    pub(super) async fn acquire_shards(self: &Arc<Self>) {
        defs::ACQUIRE_SHARDS_COUNTER.with(&self.metrics).record(1);
        let start = Instant::now();

        // A check that still runs is about shards that may not belong to this host any more.
        let readiness = CancellationToken::new();
        std::mem::replace(&mut *lock(&self.readiness), readiness.clone()).cancel();

        let count = self.config.shard_count;
        // Hosts start at different shards, so that not all want the same ones first.
        let offset = (uuid::Uuid::new_v4().as_u128() % count.max(1) as u128) as i32;
        let limit = Arc::new(Semaphore::new(self.concurrency()));
        let mut tasks = JoinSet::new();
        for index in 0..count {
            let permit = tokio::select! {
                () = self.stop.cancelled() => break,
                permit = limit.clone().acquire_owned() => permit,
            };
            let me = self.clone();
            // The offset can make the sum too large for an i32.
            let shard_id = ((i64::from(index) + i64::from(offset)) % i64::from(count)) as i32 + 1;
            tasks.spawn(async move {
                let _permit = permit;
                me.acquire_or_close(shard_id).await.then_some(shard_id)
            });
        }
        let owned: Vec<i32> = tasks.join_all().await.into_iter().flatten().collect();

        let loaded = self.read().by_id.len();
        defs::NUM_SHARDS_GAUGE
            .with(&self.metrics)
            .record(loaded as f64);
        self.count.send_replace(Some(loaded));
        self.record_since(defs::ACQUIRE_SHARDS_LATENCY, start);

        // Before this host has joined the ring it owns nothing.
        let pending = self.ready.borrow().is_none();
        if pending && !owned.is_empty() {
            let me = self.clone();
            scope::spawn(async move {
                let ready = tokio::select! {
                    () = readiness.cancelled() => false,
                    () = me.stop.cancelled() => false,
                    ready = me.all_ready(&owned) => ready,
                };
                if ready {
                    me.ready.send_if_modified(|ready| {
                        let waiting = ready.is_none();
                        if waiting {
                            *ready = Some(true);
                        }
                        waiting
                    });
                }
            });
        }
    }

    /// Returns whether this host should have the shard.
    async fn acquire_or_close(self: &Arc<Self>, shard_id: i32) -> bool {
        if let Err(error) = self.ownership.verify(shard_id) {
            if is_shard_ownership_lost(&error) {
                if self.config.shard_linger_time_limit.get() > Duration::ZERO {
                    self.linger_then_close(shard_id);
                } else {
                    self.close_shard(shard_id).await;
                }
            }
            return false;
        }
        match self.shard(shard_id) {
            Ok(shard) => {
                // The shard goes on by itself if it takes longer.
                tokio::select! {
                    () = self.stop.cancelled() => {}
                    _ = tokio::time::timeout(ENGINE_TIMEOUT.to_std(), shard.acquired()) => {}
                }
            }
            Err(error) => {
                defs::GET_ENGINE_FOR_SHARD_ERROR_COUNTER
                    .with(&self.metrics)
                    .record(1);
                tracing::error!(shard_id, %error, "Unable to create history shard context");
            }
        }
        true
    }

    async fn all_ready(self: &Arc<Self>, shard_ids: &[i32]) -> bool {
        let limit = Arc::new(Semaphore::new(self.concurrency()));
        let mut tasks = JoinSet::new();
        for shard_id in shard_ids.iter().copied() {
            let (me, limit) = (self.clone(), limit.clone());
            tasks.spawn(async move {
                let _permit = limit.acquire_owned().await;
                let shard = me.shard(shard_id)?;
                shard.acquired().await?;
                shard.verify_owned().await
            });
        }
        let results = tasks.join_all().await;
        let ready = results.iter().filter(|result| result.is_ok()).count();
        let total = shard_ids.len();
        if ready < total {
            tracing::info!(ready, total, "initial shards not ready");
        } else {
            tracing::info!(total, "initial shards ready");
        }
        ready == total
    }
}

fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}
