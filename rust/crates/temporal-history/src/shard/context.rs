//! The state of a shard, and how it takes range IDs (`context_impl.go`).

use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};

use temporal_common::backoff::Retrier;
use temporal_common::clock::RealTimeSource;
use temporal_common::headers::{CallerInfo, caller_type, scope};
use temporal_common::locks::PrioritySemaphore;
use temporal_common::metrics::defs::names;
use temporal_common::metrics::{defs, tags};
use temporal_persistence::tasks::{Category, CategoryType};
use temporal_persistence::{PersistenceError, Stored};
use temporal_proto::temporal::server::api::persistence::v1::ShardInfo;
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;

use super::business_id::BusinessIdLimiters;
use super::handover::HandoverTracker;
use super::keys::{TaskKeys, definitely_failed};
use super::util::trim_shard_info;
use super::{Engine, Finalizer, SCHEDULED_TASK_MIN_PRECISION, ShardServices, TaskMap, keys};
use super::{ShardContext, is_shard_ownership_lost};
use crate::constants::EMPTY_VERSION;
use crate::error::{Error, Result};
use crate::events::EventCache;
use crate::tasks::{Task, TaskKind, WorkflowKey};
use crate::time::{EPOCH, Time, ZERO, add, sub, time_value};

/// Called when a shard finds that it must stop. Must not block. The receiver removes the shard and
/// calls [`ShardImpl::finish_stop`].
pub(super) type CloseCallback<S> = Arc<dyn Fn(Arc<S>) + Send + Sync>;

/// The life of a shard. It only goes forward, except between `Acquiring` and `Acquired`.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(super) enum Phase {
    Initialized,
    /// A task tries to take a range ID. Requests fail with a retryable error.
    Acquiring,
    Acquired,
    /// Requests fail, and the close callback has been called.
    Stopping,
    Stopped,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum StopReason {
    Unspecified,
    OwnershipLost,
}

pub(super) enum Request {
    Acquire,
    /// With the engine if it is the first time.
    Acquired(Option<Arc<dyn Engine>>),
    /// The result of a write is unknown.
    Lost,
    Stop(StopReason),
    FinishStop,
}

impl Request {
    fn name(&self) -> &'static str {
        match self {
            Self::Acquire => "acquire",
            Self::Acquired(_) => "acquired",
            Self::Lost => "lost",
            Self::Stop(_) => "stop",
            Self::FinishStop => "finish stop",
        }
    }
}

/// What this shard knows about another cluster.
pub(super) struct RemoteCluster {
    pub(super) current_time: Time,
    /// By shard of the other cluster: the last replication task it has, and its time.
    pub(super) acked: HashMap<i32, (i64, Time)>,
}

impl Default for RemoteCluster {
    fn default() -> Self {
        Self {
            current_time: ZERO,
            acked: HashMap::new(),
        }
    }
}

pub(super) struct State {
    pub(super) phase: Phase,
    pub(super) stop_reason: StopReason,
    /// `false` until `info` comes from the database.
    loaded: bool,
    /// Changes only while the gate is held.
    pub(super) info: Stored<ShardInfo>,
    pub(super) keys: TaskKeys,
    pub(super) last_updated: Time,
    pub(super) tasks_completed: usize,
    pub(super) remote_clusters: HashMap<String, RemoteCluster>,
    pub(super) handover: HandoverTracker,
    /// A task is going to take a new range ID because this one is nearly used up.
    renewing: bool,
}

/// The holder of the gate of a shard: no write can get keys meanwhile.
pub(super) type Gate<'a> = tokio::sync::MutexGuard<'a, ()>;

pub struct ShardImpl {
    pub(super) me: Weak<Self>,
    pub(super) id: i32,
    pub(super) owner: String,
    pub(super) services: Arc<ShardServices>,
    close_callback: CloseCallback<Self>,
    /// Cancelled once the shard stops.
    pub(super) lifecycle: CancellationToken,
    /// Limits the number of writes.
    pub(super) io: PrioritySemaphore,
    /// Held while a write gets its range ID and keys, but not while it runs, and during the whole
    /// renewal of the range ID. Take it before `state`.
    pub(super) gate: tokio::sync::Mutex<()>,
    state: Mutex<State>,
    engine: watch::Sender<Option<Arc<dyn Engine>>>,
    pub(super) finalizer: Finalizer,
    pub(super) event_cache: Arc<EventCache>,
    pub(super) business_id_limiters: BusinessIdLimiters,
    metrics_started: std::sync::Once,
}

impl ShardImpl {
    /// Call [`Self::start`] then.
    pub(super) fn new(
        id: i32,
        owner: String,
        services: Arc<ShardServices>,
        close_callback: CloseCallback<Self>,
    ) -> Arc<Self> {
        let config = &services.config;
        let concurrency = if services.serialize_writes {
            1
        } else {
            usize::try_from(config.shard_io_concurrency.get()).unwrap_or(0).max(1)
        };
        // The first update of the shard info comes soon, so that queues make progress even if
        // shards often move.
        let last_updated = add(
            sub_duration(
                services.time_source.now(),
                config.shard_update_min_interval.get(),
            ),
            config.shard_first_update_interval.get(),
        );
        let event_cache = services.host_event_cache.clone().unwrap_or_else(|| {
            Arc::new(EventCache::new(
                Arc::new(services.execution_manager.clone()),
                services.time_source.clone(),
                services.metrics.clone(),
                config.events_cache_max_size_bytes.get(),
                config.events_cache_ttl.get(),
                false,
            ))
        });
        let state = State {
            phase: Phase::Initialized,
            stop_reason: StopReason::Unspecified,
            loaded: false,
            info: Stored::default(),
            keys: TaskKeys::new(config.range_size_bits),
            last_updated,
            tasks_completed: 0,
            remote_clusters: HashMap::new(),
            handover: HandoverTracker::default(),
            renewing: false,
        };
        let business_id_limiters = BusinessIdLimiters::new(config, services.time_source.clone());
        let finalizer = Finalizer::new(services.metrics.clone());
        Arc::new_cyclic(|me| Self {
            me: me.clone(),
            id,
            owner,
            services,
            close_callback,
            lifecycle: CancellationToken::new(),
            io: PrioritySemaphore::new(concurrency),
            gate: tokio::sync::Mutex::new(()),
            state: Mutex::new(state),
            engine: watch::Sender::new(None),
            finalizer,
            event_cache,
            business_id_limiters,
            metrics_started: std::sync::Once::new(),
        })
    }

    /// Never hold it while waiting.
    pub(super) fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub(super) fn start(&self) {
        // It cannot fail in the first state, and does nothing in the others.
        let _ = self.transition(Request::Acquire);
    }

    /// Stops the shard for good, with its engine and all resources registered with the finalizer.
    pub async fn finish_stop(&self) {
        // The engine cannot be set any more after this.
        let _ = self.transition(Request::FinishStop);
        // The engine has a reference to the shard.
        let engine = self.engine.send_replace(None);
        if let Some(engine) = engine {
            engine.stop().await;
            tracing::info!(shard_id = self.id, "Shard engine stopped");
        }
        let timeout = self.services.config.shard_finalizer_timeout.get();
        self.finalizer.run(timeout).await;
    }

    pub(super) fn closed_error(&self) -> PersistenceError {
        PersistenceError::ShardOwnershipLost {
            shard_id: self.id,
            msg: "shard closed".to_owned(),
        }
    }

    /// Fails unless the shard is acquired (`errorByState`).
    pub(super) fn check_acquired(&self, state: &State) -> Result<()> {
        match state.phase {
            Phase::Initialized | Phase::Acquiring => Err(status_unknown()),
            Phase::Acquired => Ok(()),
            Phase::Stopping | Phase::Stopped => Err(self.closed_error().into()),
        }
    }

    #[cfg(test)]
    pub(super) fn stopped_for_ownership_lost(&self) -> bool {
        let state = self.state();
        state.phase >= Phase::Stopping && state.stop_reason == StopReason::OwnershipLost
    }

    pub(super) fn transition(&self, request: Request) -> Result<()> {
        self.transition_locked(&mut self.state(), request)
    }

    pub(super) fn transition_locked(&self, state: &mut State, request: Request) -> Result<()> {
        use Phase as P;
        use Request as R;
        let from = state.phase;
        match (from, request) {
            (P::Initialized, R::Acquire) | (P::Acquired, R::Lost) => {
                state.phase = P::Acquiring;
                if let Some(me) = self.me.upgrade() {
                    let caller = CallerInfo::system(caller_type::BACKGROUND_HIGH);
                    tokio::spawn(scope::background(caller, me.acquire()));
                }
            }
            (P::Acquiring, R::Acquire | R::Lost)
            | (P::Acquired, R::Acquire)
            | (P::Stopping, R::Stop(_))
            | (P::Stopped, R::Stop(_) | R::FinishStop) => {}
            (P::Acquiring, R::Acquired(engine)) => {
                let has_engine = self.engine.borrow().is_some();
                match engine {
                    Some(engine) if !has_engine => {
                        self.engine.send_replace(Some(engine));
                    }
                    None if has_engine => {}
                    _ => return Err(Error::internal("shard acquired without exactly one engine")),
                }
                state.phase = P::Acquired;
            }
            (P::Initialized | P::Acquiring | P::Acquired, R::Stop(reason)) => {
                state.phase = P::Stopping;
                state.stop_reason = reason;
                self.lifecycle.cancel();
                if let Some(me) = self.me.upgrade() {
                    let callback = self.close_callback.clone();
                    // Not here, because the state is locked.
                    tokio::spawn(async move { callback(me) });
                }
            }
            (_, R::FinishStop) => {
                state.phase = P::Stopped;
                self.lifecycle.cancel();
            }
            (_, request) => {
                tracing::warn!(
                    shard_id = self.id,
                    state = ?from,
                    request = request.name(),
                    "invalid state transition request"
                );
                return Err(Error::internal("invalid state transition request"));
            }
        }
        if state.phase != from {
            tracing::info!(shard_id = self.id, ?from, to = ?state.phase, "Shard state changed");
        }
        Ok(())
    }

    /// Reacts to an error of a write that ended (`handleWriteError`).
    pub(super) async fn handle_write_error(&self, range_id: i64, error: &PersistenceError) {
        // Not during a renewal, which may make the error irrelevant.
        let _gate = self.gate.lock().await;
        self.handle_write_error_locked(range_id, error);
    }

    /// With the gate held.
    fn handle_write_error_locked(&self, range_id: i64, error: &PersistenceError) {
        let mut state = self.state();
        if state.info.range_id != range_id || state.phase >= Phase::Stopping {
            return;
        }
        let request = match error {
            PersistenceError::ShardOwnershipLost { .. } => Request::Stop(StopReason::OwnershipLost),
            error if definitely_failed(error) => return,
            // The write may still reach the database. A new range ID prevents that: afterwards
            // reads see it, or it never happens.
            _ => Request::Lost,
        };
        // It fails only in states in which there is nothing to do.
        let _ = self.transition_locked(&mut state, request);
    }

    /// Runs a call of the shard itself, which ends if the shard stops.
    pub(super) async fn shard_io<T>(
        &self,
        call: impl Future<Output = Result<T, PersistenceError>>,
    ) -> Result<T, PersistenceError> {
        let timeout = self.services.config.shard_io_timeout.get();
        let caller = CallerInfo::system(caller_type::BACKGROUND_HIGH);
        tokio::select! {
            biased;
            () = self.lifecycle.cancelled() => Err(PersistenceError::cancelled()),
            result = tokio::time::timeout(timeout.to_std(), scope::with_caller(caller, call)) => {
                result.unwrap_or_else(|_| {
                    Err(PersistenceError::DeadlineExceeded("shard IO timeout".to_owned()))
                })
            }
        }
    }

    /// Takes the next range ID. All writes with the current one end before, and later ones cannot
    /// succeed. `stealing` if the shard may have had another owner, which is only for information.
    pub(super) async fn renew_range(&self, _gate: &Gate<'_>, stealing: bool) -> Result<()> {
        let drained = self.state().keys.drained();
        drained.await;

        let mut info = self.trimmed_info();
        let previous = info.range_id;
        info.range_id += 1;
        if stealing {
            info.stolen_since_renew += 1;
        }
        let write = self.services.shard_manager.update_shard(&mut info, previous);
        if let Err(error) = self.shard_io(write).await {
            tracing::error!(
                shard_id = self.id,
                previous_range_id = previous,
                %error,
                "Persistent store operation failure: update shard"
            );
            self.handle_write_error_locked(previous, &error);
            return Err(error.into());
        }
        tracing::info!(shard_id = self.id, range_id = info.range_id, "Range updated for shard");
        let mut state = self.state();
        state.keys.set_range_id(info.range_id);
        state.info = info;
        Ok(())
    }

    /// The info as it is written to the database.
    pub(super) fn trimmed_info(&self) -> Stored<ShardInfo> {
        let mut info = self.state().info.clone();
        self.trim(&mut info);
        info
    }

    pub(super) fn trim(&self, info: &mut ShardInfo) {
        let separate_flag = self
            .services
            .config
            .enable_separate_replication_enable_flag
            .get();
        let clusters = self.services.clusters.all_cluster_info();
        trim_shard_info(info, &clusters, separate_flag);
    }

    /// Takes a new range ID in the background if few task IDs are left, so that
    /// `generate_task_ids`, which cannot wait, does not run out of them.
    pub(super) fn renew_early(&self, state: &mut State) {
        let few = (1_usize << self.services.config.range_size_bits) >> 4;
        if state.keys.remaining_ids() < few {
            self.renew_in_background(state);
        }
    }

    pub(super) fn renew_in_background(&self, state: &mut State) {
        if state.renewing {
            return;
        }
        let Some(me) = self.me.upgrade() else {
            return;
        };
        state.renewing = true;
        let range_id = state.info.range_id;
        tokio::spawn(async move {
            let gate = me.gate.lock().await;
            let needed = {
                let mut state = me.state();
                state.renewing = false;
                state.phase == Phase::Acquired && state.info.range_id == range_id
            };
            if needed {
                // The error is logged and handled.
                let _ = me.renew_range(&gate, false).await;
            }
        });
    }

    async fn load_info(&self, ownership_changed: &mut bool) -> Result<()> {
        if self.state().loaded {
            return Ok(());
        }
        let load = self.services.shard_manager.get_or_create_shard(self.id, None);
        let mut info = self.shard_io(load).await.inspect_err(|error| {
            tracing::error!(shard_id = self.id, %error, "Failed to load shard");
        })?;
        *ownership_changed = info.owner != self.owner;
        self.trim(&mut info);
        info.owner.clone_from(&self.owner);

        // Queues have read up to here. New tasks must not be earlier.
        let read_time = info
            .queue_states
            .iter()
            .filter(|(id, _)| {
                self.services
                    .categories
                    .get(**id)
                    .is_some_and(|category| category.category_type == CategoryType::Scheduled)
            })
            .filter_map(|(_, state)| state.exclusive_reader_high_watermark.as_ref())
            .map(|watermark| time_value(watermark.fire_time.as_ref()))
            .fold(EPOCH, Time::max);
        let clusters = self.services.clusters.all_cluster_info();
        let current = self.services.clusters.current_cluster_name();
        let remote_clusters = clusters
            .into_iter()
            .filter(|(name, cluster)| cluster.enabled && name != current)
            .map(|(name, _)| {
                let cluster = RemoteCluster {
                    current_time: read_time,
                    ..Default::default()
                };
                (name, cluster)
            })
            .collect();

        let mut state = self.state();
        state.info = info;
        state.remote_clusters = remote_clusters;
        state
            .keys
            .advance_min_scheduled_time(keys::truncate(add(read_time, SCHEDULED_TASK_MIN_PRECISION)));
        state.loaded = true;
        Ok(())
    }

    /// Takes a range ID, for the first time or after a write with unknown result, and tries again
    /// for some minutes. That is cheaper than to load the shard again.
    async fn acquire(self: Arc<Self>) {
        let policy = self.services.config.acquire_retry_policy;
        let mut retrier = Retrier::new(policy, Arc::new(RealTimeSource));
        let mut ownership_changed = false;
        let error = loop {
            let Err(error) = self.try_acquire(&mut ownership_changed).await else {
                return;
            };
            let retryable = !self.lifecycle.is_cancelled() && !is_shard_ownership_lost(&error);
            tracing::error!(shard_id = self.id, %error, retryable, "Error acquiring shard");
            if !retryable {
                break error;
            }
            let Some(delay) = retrier.next_delay(&error) else {
                break error;
            };
            tokio::select! {
                () = self.lifecycle.cancelled() => break error,
                () = tokio::time::sleep(delay.to_std()) => {}
            }
        };
        tracing::error!(shard_id = self.id, %error, "Couldn't acquire shard");
        let reason = if is_shard_ownership_lost(&error) {
            StopReason::OwnershipLost
        } else {
            StopReason::Unspecified
        };
        let _ = self.transition(Request::Stop(reason));
    }

    async fn try_acquire(self: &Arc<Self>, ownership_changed: &mut bool) -> Result<()> {
        if !self.is_valid() {
            return Err(self.closed_error().into());
        }
        self.load_info(ownership_changed).await?;
        let previous_update = time_value(self.state().info.update_time.as_ref());
        {
            let gate = self.gate.lock().await;
            self.renew_range(&gate, true).await?;
        }
        tracing::info!(shard_id = self.id, "Acquired shard");

        // The engine starts before the shard accepts requests. So namespaces that are being handed
        // over are known before the first write.
        let mut new_engine = None;
        let has_engine = self.engine.borrow().is_some();
        if !has_engine {
            if *ownership_changed {
                let latency = sub(self.services.time_source.now(), previous_update);
                defs::SHARD_CONTEXT_ACQUISITION_LATENCY
                    .with(&self.services.metrics)
                    .record_with(latency, &[tags::operation(names::SHARD_INFO_SCOPE)]);
            }
            let factory = &self.services.engine_factory;
            new_engine = Some(factory.create_engine(self.clone()).await);
        }
        if let Err(error) = self.transition(Request::Acquired(new_engine.clone())) {
            // The shard stopped meanwhile.
            if let Some(engine) = new_engine {
                engine.stop().await;
            }
            return Err(error);
        }

        self.notify_all_queues();
        self.metrics_started.call_once(|| {
            tokio::spawn(self.clone().monitor_queue_metrics());
        });
        self.resolve_pending_handovers();
        Ok(())
    }

    pub(super) fn current_engine(&self) -> Option<Arc<dyn Engine>> {
        self.engine.borrow().clone()
    }

    pub(super) fn notify(&self, tasks: &TaskMap) {
        if tasks.values().all(Vec::is_empty) {
            return;
        }
        match self.current_engine() {
            Some(engine) => engine.notify_new_tasks(tasks),
            None => tracing::warn!(
                shard_id = self.id,
                "tried to notify queue processor when engine is not ready"
            ),
        }
    }

    /// Makes the queues read again, because all tasks of the previous range are visible now.
    fn notify_all_queues(&self) {
        let now = self.services.time_source.now();
        let tasks = self
            .services
            .categories
            .iter()
            .map(|category| (category, vec![fake_task(category, now)]))
            .collect();
        self.notify(&tasks);
    }

    fn resolve_pending_handovers(&self) {
        let task_id = {
            let mut state = self.state();
            if self.check_acquired(&state).is_err() {
                // The shard comes here again when it is acquired again.
                return;
            }
            let task_id = self.max_replication_task_id(&mut state);
            state.handover.resolve_pending(task_id);
            task_id
        };
        self.notify_replication_queue(task_id);
    }

    pub(super) fn max_replication_task_id(&self, state: &mut State) -> i64 {
        self.high_watermark(state, Category::REPLICATION).task_id - 1
    }

    /// The other cluster never acknowledges more than the last task that the queue was notified
    /// of, and here it should get to this one, which need not exist.
    pub(super) fn notify_replication_queue(&self, task_id: i64) {
        let mut task = fake_task(Category::REPLICATION, EPOCH);
        task.task_id = task_id;
        self.notify(&TaskMap::from([(Category::REPLICATION, vec![task])]));
    }

    /// Waits for the engine (`GetEngine`).
    pub(super) async fn wait_for_engine(&self) -> Result<Arc<dyn Engine>> {
        let mut engine = self.engine.subscribe();
        tokio::select! {
            biased;
            engine = engine.wait_for(Option::is_some) => {
                if let Ok(engine) = engine && let Some(engine) = &*engine {
                    return Ok(engine.clone());
                }
            }
            () = self.lifecycle.cancelled() => {}
        }
        Err(self.closed_error().into())
    }
}

fn sub_duration(t: Time, d: crate::time::Duration) -> Time {
    add(t, -d)
}

fn fake_task(category: Category, visibility_time: Time) -> Task {
    let kind = TaskKind::Fake {
        version: EMPTY_VERSION,
        category,
    };
    Task::new(WorkflowKey::default(), visibility_time, kind)
}

/// `ErrShardStatusUnknown`
pub(super) fn status_unknown() -> Error {
    Error::unavailable("shard status unknown")
}
