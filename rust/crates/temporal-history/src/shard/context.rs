//! The state of a shard, and how it takes range IDs (`context_impl.go`).

use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};

use async_trait::async_trait;
use bytes::Bytes;
use temporal_common::backoff::Retrier;
use temporal_common::clock::RealTimeSource;
use temporal_common::headers::{CallerInfo, caller_type, scope};
use temporal_common::locks::PrioritySemaphore;
use temporal_common::metrics::defs::names;
use temporal_common::metrics::{defs, tags};
use temporal_common::quotas::RateLimiter;
use temporal_namespace::Namespace;
use temporal_persistence::manager::execution::{
    ConflictResolveWorkflowExecutionRequest, CreateWorkflowExecutionRequest,
    GetCurrentExecutionResponse, GetWorkflowExecutionResponse, SetWorkflowExecutionRequest,
    UpdateWorkflowExecutionRequest,
};
use temporal_persistence::manager::history::{
    AppendHistoryNodesRequest, AppendRawHistoryNodesRequest,
};
use temporal_persistence::manager::history_branch::new_history_branch;
use temporal_persistence::tasks::{Category, CategoryType, Key};
use temporal_persistence::types::{
    GetHistoryTasksRequest, GetHistoryTasksResponse, WorkflowKeyRequest,
};
use temporal_persistence::{PersistenceError, Stored};
use temporal_proto::temporal::api::history::v1::HistoryEvent;
use temporal_proto::temporal::server::api::clock::v1::VectorClock;
use temporal_proto::temporal::server::api::historyservice::v1::{
    HandoverNamespaceInfo, ShardReplicationStatusPerCluster,
};
use temporal_proto::temporal::server::api::persistence::v1::{
    QueueReaderState, QueueState, ShardInfo,
};
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;

use super::business_id::BusinessIdLimiters;
use super::handover::HandoverTracker;
use super::keys::{TaskKeys, definitely_failed};
use super::util::trim_shard_info;
use super::{
    AddTasksRequest, DeleteWorkflowExecution, ShardContext, Written, WrittenConflictResolve,
    WrittenUpdate, is_shard_ownership_lost,
};
use super::{Engine, Finalizer, SCHEDULED_TASK_MIN_PRECISION, ShardServices, TaskMap, keys};
use crate::constants::EMPTY_VERSION;
use crate::error::{Error, Result};
use crate::events::{EventCache, EventKey};
use crate::tasks::{DeleteStage, Task, TaskKind, WorkflowKey};
use crate::time::{Duration, EPOCH, Time, ZERO, add, sub, time_value};
use crate::workflow::mutable_state::Shard;

/// Called when a shard finds that it must stop. Must not block. The receiver removes the shard and
/// calls [`ShardImpl::finish_stop`].
pub type CloseCallback<S> = Arc<dyn Fn(Arc<S>) + Send + Sync>;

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
    reader_policy: std::result::Result<Option<super::RequiredReaders>, &'static str>,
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

fn reader_policy(
    id: i32,
    services: &ShardServices,
) -> std::result::Result<Option<super::RequiredReaders>, &'static str> {
    let Some(value) = std::env::var_os("TEMPORAL_HISTORY_REQUIRED_READER") else {
        return Ok(None);
    };
    let invalid = "invalid required reader: expected new|existing:cluster:shard or new|existing:cluster:all:target_count";
    let mut fields = value.to_str().ok_or(invalid)?.split(':');
    let new = match fields.next() {
        Some("new") => true,
        Some("existing") => false,
        _ => return Err(invalid),
    };
    let cluster: i64 = fields.next().ok_or(invalid)?.parse().map_err(|_| invalid)?;
    if !(1..=i64::from(i32::MAX)).contains(&cluster) || cluster == services.clusters.cluster_id() {
        return Err(invalid);
    }
    let source = services.config.shard_count;
    let target_count = match fields.next().ok_or(invalid)? {
        "all" => {
            let target = fields.next().ok_or(invalid)?.parse().map_err(|_| invalid)?;
            if !matches!((source, target), (2, 4) | (4, 2)) {
                return Err(invalid);
            }
            target
        }
        value => {
            let shard = value.parse::<i32>().map_err(|_| invalid)?;
            if !(1..=source).contains(&shard) || fields.next().is_some() {
                return Err(invalid);
            }
            if shard != id {
                return Ok(None);
            }
            source
        }
    };
    if fields.next().is_some() {
        return Err(invalid);
    }
    let ids = temporal_common::shard::map_shard(source, target_count, id)
        .into_iter()
        .map(|target| super::replication_reader_id(cluster, target))
        .collect();
    Ok(Some(super::RequiredReaders {
        cluster,
        target_count,
        ids,
        tiered: services.config.replication_tiered.get(),
        new,
    }))
}

impl ShardImpl {
    /// Call [`Self::start`] then.
    pub(super) fn new(
        id: i32,
        owner: String,
        services: Arc<ShardServices>,
        close_callback: CloseCallback<Self>,
    ) -> Arc<Self> {
        let reader_policy = reader_policy(id, &services);
        let config = &services.config;
        let concurrency = if services.serialize_writes {
            1
        } else {
            usize::try_from(config.shard_io_concurrency.get())
                .unwrap_or(0)
                .max(1)
        };
        // The first update of the shard info comes soon, so that queues make progress even if
        // shards often move.
        let last_updated = add(
            add(
                services.time_source.now(),
                -config.shard_update_min_interval.get(),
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
            reader_policy,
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
        let write = self
            .services
            .shard_manager
            .update_shard(&mut info, previous);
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
        tracing::info!(
            shard_id = self.id,
            range_id = info.range_id,
            "Range updated for shard"
        );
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
        let required: Vec<_> = self
            .required_readers()
            .into_iter()
            .flat_map(|policy| &policy.ids)
            .filter_map(|id| {
                let queue = info.queue_states.get(&Category::REPLICATION.id)?;
                Some((*id, queue.reader_states.get(id)?.clone()))
            })
            .collect();
        trim_shard_info(info, &clusters, separate_flag);
        for (id, reader) in required {
            info.queue_states
                .entry(Category::REPLICATION.id)
                .or_default()
                .reader_states
                .insert(id, reader);
        }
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
        let policy = self
            .reader_policy
            .as_ref()
            .map_err(|msg| Error::invalid_argument(*msg))?
            .as_ref();
        let initial = policy.filter(|policy| policy.new).map(|policy| {
            let mut info = ShardInfo::default();
            let queue = info
                .queue_states
                .entry(Category::REPLICATION.id)
                .or_default();
            for &reader in &policy.ids {
                let mut initial = crate::handler::replication_checkpoint(1);
                if policy.tiered {
                    initial.scopes.resize(3, initial.scopes[0].clone());
                }
                queue.reader_states.insert(reader, initial);
            }
            info
        });
        let load = self
            .services
            .shard_manager
            .get_or_create_shard(self.id, initial);
        let mut info = self.shard_io(load).await.inspect_err(|error| {
            tracing::error!(shard_id = self.id, %error, "Failed to load shard");
        })?;
        if let Some(policy) = policy {
            let limit = info
                .range_id
                .checked_add(1)
                .and_then(|range| range.checked_mul(1_i64 << self.services.config.range_size_bits))
                .ok_or_else(|| Error::unavailable("invalid reader range"))?;
            for &reader in &policy.ids {
                super::required_cursor(&info, reader, [limit; 3], policy.tiered)?;
            }
        }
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
        state.keys.advance_min_scheduled_time(keys::truncate(add(
            read_time,
            SCHEDULED_TASK_MIN_PRECISION,
        )));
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
            if self.services.clusters.is_global_namespace_enabled() {
                tokio::spawn(self.clone().monitor_replication_cleanup());
            }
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

#[async_trait]
impl ShardContext for ShardImpl {
    async fn wait_for_shutdown(&self) {
        self.lifecycle.cancelled().await;
    }

    fn shard_id(&self) -> i32 {
        self.id
    }

    fn required_readers(&self) -> Option<&super::RequiredReaders> {
        self.reader_policy.as_ref().ok()?.as_ref()
    }

    fn owner(&self) -> &str {
        &self.owner
    }

    fn range_id(&self) -> i64 {
        self.state().info.range_id
    }

    fn is_valid(&self) -> bool {
        self.state().phase < Phase::Stopping
    }

    fn services(&self) -> &ShardServices {
        &self.services
    }

    fn event_cache(&self) -> &Arc<EventCache> {
        &self.event_cache
    }

    fn finalizer(&self) -> &Finalizer {
        &self.finalizer
    }

    async fn engine(&self) -> Result<Arc<dyn Engine>> {
        self.wait_for_engine().await
    }

    async fn assert_ownership(&self) -> Result<()> {
        self.check_ownership().await
    }

    fn unload_for_ownership_lost(&self) {
        let _ = self.transition(Request::Stop(StopReason::OwnershipLost));
    }

    async fn create_workflow_execution(
        &self,
        request: CreateWorkflowExecutionRequest<Task>,
    ) -> Result<Written> {
        self.create(request).await
    }

    async fn update_workflow_execution(
        &self,
        request: UpdateWorkflowExecutionRequest<Task>,
    ) -> Result<WrittenUpdate> {
        self.update(request).await
    }

    async fn conflict_resolve_workflow_execution(
        &self,
        request: ConflictResolveWorkflowExecutionRequest<Task>,
    ) -> Result<WrittenConflictResolve> {
        self.conflict_resolve(request, false).await
    }

    async fn publish_reset_signal(
        &self,
        request: ConflictResolveWorkflowExecutionRequest<Task>,
    ) -> Result<WrittenConflictResolve> {
        self.conflict_resolve(request, true).await
    }

    async fn set_workflow_execution(
        &self,
        request: SetWorkflowExecutionRequest<Task>,
    ) -> Result<()> {
        self.set(request).await
    }

    async fn add_tasks(&self, request: AddTasksRequest) -> Result<()> {
        self.add(request).await
    }

    fn add_memory_task(&self, task: Task) -> Result<()> {
        let engine = self.current_engine().ok_or_else(status_unknown)?;
        engine.notify_new_tasks(&TaskMap::from([(task.category(), vec![task])]));
        Ok(())
    }

    async fn delete_workflow_execution(
        &self,
        request: DeleteWorkflowExecution,
        stage: &mut DeleteStage,
    ) -> Result<()> {
        self.delete(request, stage).await
    }

    async fn append_history_events(
        &self,
        namespace_id: &str,
        request: AppendHistoryNodesRequest,
    ) -> Result<usize> {
        self.append_history(namespace_id, request).await
    }

    async fn append_raw_history_events(
        &self,
        request: AppendRawHistoryNodesRequest,
    ) -> Result<usize> {
        self.append_raw_history(request).await
    }

    async fn get_current_execution(
        &self,
        request: WorkflowKeyRequest,
    ) -> Result<GetCurrentExecutionResponse> {
        self.current_execution(request).await
    }

    async fn get_workflow_execution(
        &self,
        request: WorkflowKeyRequest,
    ) -> Result<GetWorkflowExecutionResponse> {
        self.workflow_execution(request).await
    }

    async fn get_history_tasks(
        &self,
        request: GetHistoryTasksRequest,
    ) -> Result<GetHistoryTasksResponse> {
        self.history_tasks(request).await
    }

    fn queue_exclusive_high_read_watermark(&self, category: Category) -> Key {
        self.high_watermark(&mut self.state(), category)
    }

    fn queue_state(&self, category: Category) -> Option<QueueState> {
        self.state().info.queue_states.get(&category.id).cloned()
    }

    async fn set_queue_state(
        &self,
        category: Category,
        tasks_completed: usize,
        queue: QueueState,
    ) -> Result<()> {
        self.update_info(tasks_completed, move |info| {
            info.queue_states.insert(category.id, queue);
        })
        .await
    }

    async fn update_replication_queue_reader_state(
        &self,
        reader_id: i64,
        reader: QueueReaderState,
    ) -> Result<()> {
        self.update_reader_state(reader_id, reader).await
    }

    fn replicator_dlq_ack_level(&self, source_cluster: &str) -> i64 {
        let state = self.state();
        let level = state.info.replication_dlq_ack_level.get(source_cluster);
        level.copied().unwrap_or(-1)
    }

    async fn update_replicator_dlq_ack_level(
        &self,
        source_cluster: &str,
        ack_level: i64,
    ) -> Result<()> {
        self.update_dlq_ack_level(source_cluster, ack_level).await
    }

    fn current_time(&self, cluster: &str) -> Time {
        if cluster == self.services.clusters.current_cluster_name() {
            return self.services.time_source.now();
        }
        let state = self.state();
        let remote = state.remote_clusters.get(cluster);
        remote.map_or(ZERO, |remote| remote.current_time)
    }

    fn set_current_time(&self, cluster: &str, time: Time) {
        assert!(
            cluster != self.services.clusters.current_cluster_name(),
            "Cannot set current time for current cluster"
        );
        let mut state = self.state();
        let remote = state.remote_clusters.entry(cluster.to_owned()).or_default();
        remote.current_time = remote.current_time.max(time);
    }

    fn update_remote_cluster_info(&self, cluster: &str, ack_task_id: i64, ack_time: Time) {
        self.set_acked(cluster, ack_task_id, ack_time);
    }

    fn update_remote_reader_info(
        &self,
        reader_id: i64,
        ack_task_id: i64,
        ack_time: Time,
    ) -> Result<()> {
        self.set_reader_acked(reader_id, ack_task_id, ack_time)
    }

    fn replication_status(
        &self,
        clusters: &[String],
    ) -> (
        HashMap<String, ShardReplicationStatusPerCluster>,
        HashMap<String, HandoverNamespaceInfo>,
    ) {
        self.cluster_status(clusters)
    }

    fn update_handover_namespace(&self, namespace: &Namespace, deleted: bool) {
        self.update_handover(namespace, deleted);
    }

    fn business_id_reuse_rate_limiter(
        &self,
        namespace: &str,
        business_id: &str,
        archetype_id: u32,
    ) -> Option<Arc<dyn RateLimiter>> {
        self.business_id_limiters
            .get(&self.services.config, namespace, business_id, archetype_id)
    }
}

impl Shard for ShardImpl {
    fn now(&self) -> Time {
        self.services.time_source.now()
    }

    /// Fails with a retryable error if the range has too few IDs left. The shard takes a new one
    /// in the background then, normally long before. Go waits for it here.
    fn generate_task_ids(&self, count: usize) -> Result<Vec<i64>> {
        let mut state = self.state();
        self.check_acquired(&state)?;
        match state.keys.generate_ids(count) {
            Some(ids) => {
                self.renew_early(&mut state);
                Ok(ids)
            }
            None => {
                self.renew_in_background(&mut state);
                Err(status_unknown())
            }
        }
    }

    fn new_vector_clock(&self) -> Result<VectorClock> {
        let clock = self.generate_task_ids(1)?[0];
        Ok(self.vector_clock(clock))
    }

    fn current_vector_clock(&self) -> VectorClock {
        let clock = self.state().keys.peek_id();
        self.vector_clock(clock)
    }

    fn add_speculative_workflow_task_timeout_task(&self, task: Task) -> Result<()> {
        self.add_memory_task(task)
    }

    fn cache_event(&self, workflow: &WorkflowKey, event: &HistoryEvent) {
        let key = EventKey {
            namespace_id: workflow.namespace_id.clone(),
            workflow_id: workflow.workflow_id.clone(),
            run_id: workflow.run_id.clone(),
            event_id: event.event_id,
            version: event.version,
            shard_uuid: self.owner.clone(),
        };
        self.event_cache.put(key, Arc::new(event.clone()));
    }

    fn current_cluster_name(&self) -> String {
        self.services.clusters.current_cluster_name().to_owned()
    }

    fn cluster_name_for_failover_version(&self, is_global: bool, version: i64) -> String {
        self.services
            .clusters
            .cluster_name_for_failover_version(is_global, version)
    }

    fn is_version_from_same_cluster(&self, a: i64, b: i64) -> bool {
        self.services.clusters.is_version_from_same_cluster(a, b)
    }

    fn new_history_branch(
        &self,
        workflow: &WorkflowKey,
        _run_timeout: Duration,
        _execution_timeout: Duration,
        _retention: Duration,
    ) -> Result<Bytes> {
        // The SQL and Cassandra stores do not use the timeouts.
        Ok(new_history_branch(workflow.run_id.as_str(), None, Vec::new()).into())
    }

    fn random(&self) -> f64 {
        const BITS: u32 = 53;
        let random = uuid::Uuid::new_v4().as_u128() & ((1 << BITS) - 1);
        random as f64 / (1_u64 << BITS) as f64
    }
}

impl ShardImpl {
    fn vector_clock(&self, clock: i64) -> VectorClock {
        VectorClock {
            shard_id: self.id,
            clock,
            cluster_id: self.services.clusters.cluster_id(),
        }
    }
}
