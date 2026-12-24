//! A physical queue: a backlog and a matcher, with what is measured about them. Port of
//! `physical_task_queue_manager.go`.
//!
//! The queue owns its backlog and matcher, which call it back through [`Link`]. The partition owns
//! the queue, which calls it back through [`QueueHost`]. Both of these references are weak.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU8, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration as StdDuration;

use async_trait::async_trait;
use rand::SeedableRng;
use rand::rngs::StdRng;
use temporal_common::go::Duration;
use temporal_common::headers::{CallerInfo, caller_type, scope};
use temporal_common::metrics::{Handler, defs, tags};
use temporal_common::quotas::{DynamicRateLimiter, RateLimiter};
use temporal_proto::temporal::api::common::v1::{Priority, WorkflowExecution};
use temporal_proto::temporal::api::deployment::v1::Deployment;
use temporal_proto::temporal::api::enums::v1::{
    ResourceExhaustedCause, ResourceExhaustedScope, TaskQueueType, VersioningBehavior,
};
use temporal_proto::temporal::api::taskqueue::v1::{
    PollerInfo, PollerScalingDecision, TaskQueueStats,
};
use temporal_proto::temporal::api::workflowservice::v1::DescribeTaskQueueResponse as DescribeResponse;
use temporal_proto::temporal::server::api::deployment::v1::WorkerDeploymentVersion;
use temporal_proto::temporal::server::api::enums::v1::TaskSource;
use temporal_proto::temporal::server::api::historyservice::v1::UnbindSessionRequest;
use temporal_proto::temporal::server::api::matchingservice::v1::{
    DescribeTaskQueueResponse, DispatchNexusTaskResponse, QueryWorkflowResponse,
};
use temporal_proto::temporal::server::api::persistence::v1::{
    AllocatedTaskInfo, DeploymentData, PartitionScaleState, TaskInfo,
};
use temporal_proto::temporal::server::api::taskqueue::v1::{
    InternalTaskQueueStatus, PhysicalTaskQueueInfo,
};
use temporal_worker_versioning::{capabilities, deployment_data, version};
use tokio::sync::{oneshot, watch};
use tokio::time::{Instant, timeout};
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

use crate::backlog::{BacklogHost, BacklogManager, BacklogParts, CounterFactory};
use crate::call::CallContext;
use crate::clock::{NANOS_PER_SECOND, proto_nanos, unix_nanos};
use crate::config::QueueConfig;
use crate::counter::HybridCounter;
use crate::error::{Error, ErrorKind, Result};
use crate::fairness::WeightOverrides;
use crate::fc_manager::FcManager;
use crate::forwarder::Forwarder;
use crate::liveness::Liveness;
use crate::lock;
use crate::matcher::{Matcher, MatcherHost, MatcherParts, Offered, RemotePriorityBacklog};
use crate::matcher_data::{PollMatch, SyncMatchOutcome};
use crate::poll::PollMetadata;
use crate::poller_history::PollerHistory;
use crate::queue_key::{QueueKey, QueueVersion};
use crate::rate_limits::RateLimits;
use crate::scale_manager::merge_scale_states;
use crate::services::Services;
use crate::stats::{adjusted_stats, aggregate_stats, merge_stats};
use crate::task::{DropReason, Task, TaskResponse};
use crate::task_tracker::TaskTracker as RateTracker;
use crate::unload::UnloadCause;
use crate::user_data::{UserDataState, task_queue_closed};
use crate::validator::{HistoryValidator, is_expired};

/// For a single request to the database or to another service.
pub const IO_TIMEOUT: StdDuration = StdDuration::from_secs(5);

/// How long polls wait after the registration of their version has failed.
const REGISTRATION_BACKOFF: Duration = Duration::from_secs(5);

/// The rate limit of pollers that do not have one.
pub const DEFAULT_DISPATCH_RPS: f64 = 100_000.0;

/// Decisions are counted in millionths, which are divided by the number of pollers.
const DECISION_TOKENS: i64 = 1_000_000;

const RATE_BUCKET: StdDuration = StdDuration::from_secs(5);
const RATE_INTERVAL: StdDuration = StdDuration::from_secs(30);

fn version_not_ready() -> Error {
    Error::unavailable(
        "task queue is not ready to process polls from this deployment version, try again shortly",
    )
}

/// The partition of a physical queue.
#[async_trait]
pub trait QueueHost: Send + Sync {
    /// Wait for the partition owner to publish any pending user data write.
    async fn wait_for_user_data_write(&self) -> Result<()>;

    /// Starts to unload the queue. May be called more than once.
    fn unload_queue(&self, queue: Arc<PhysicalQueue>, cause: UnloadCause);

    /// Called once for the unversioned queue of a root partition, before it is initialized.
    fn start_scale_manager(&self, state: Option<PartitionScaleState>);

    /// Adds a task from the backlog of `queue` to the matcher where it belongs now.
    async fn add_spooled_task(&self, task: Task, queue: &PhysicalQueue) -> Result<()>;

    /// Changes the gauge of loaded physical queues.
    fn count_queue(&self, version: &QueueVersion, delta: i64);

    /// The statistics of the queue with its share of the tasks that wait in the unversioned queue.
    async fn adjusted_stats(&self, queue: &PhysicalQueue) -> TaskQueueStats;
}

/// Shared by all versions in one partition describe request.
pub struct PartitionStats {
    unversioned: BTreeMap<i32, TaskQueueStats>,
    versions: deployment_data::VersioningInfo,
}

impl PartitionStats {
    pub fn capture(default_queue: &PhysicalQueue) -> Result<Self> {
        let unversioned = default_queue.stats_by_priority(true);
        let versions = default_queue
            .deployment_data(|data| deployment_data::VersioningInfo::new(Some(data)))?;
        Ok(Self {
            unversioned,
            versions,
        })
    }
}

/// What a physical queue needs.
pub struct PhysicalQueueParts {
    pub services: Arc<Services>,
    pub config: Arc<QueueConfig>,
    pub queue: QueueKey,
    /// Whether new tasks go to the tables with fairness.
    pub is_fair: bool,
    pub fc: Arc<FcManager>,
    pub rate_limits: Arc<RateLimits>,
    /// Of the partition.
    pub user_data: watch::Receiver<UserDataState>,
    pub host: Weak<dyn QueueHost>,
    /// With the tags of the partition.
    pub metrics: Handler,
}

/// What the number of pollers depends on of a task that a poller got.
#[derive(Debug, Clone, Copy)]
pub struct PolledTask {
    is_from_backlog: bool,
    /// In unix nanoseconds.
    created: i64,
}

impl PolledTask {
    /// For a task from another partition, about which nothing is known.
    pub fn unknown(now: i64) -> Self {
        Self {
            is_from_backlog: false,
            created: now,
        }
    }
}

impl From<&Task> for PolledTask {
    fn from(task: &Task) -> Self {
        Self {
            is_from_backlog: task.source == TaskSource::DbBacklog,
            // A task without a time counts as old, as in Go.
            created: task.create_time().map_or(0, |time| proto_nanos(&time)),
        }
    }
}

/// The rates of one priority. They start together, so that they can be compared.
struct Rates {
    added: RateTracker,
    dispatched: RateTracker,
    /// Tasks that were added here and got a poller at once.
    sync_matched: RateTracker,
}

struct Trackers {
    by_priority: BTreeMap<i32, Rates>,
    rate_limited: RateTracker,
    concurrency_limited: RateTracker,
}

impl Rates {
    fn new(now: i64) -> Self {
        Self {
            added: new_tracker(now),
            dispatched: new_tracker(now),
            sync_matched: new_tracker(now),
        }
    }
}

fn new_tracker(now: i64) -> RateTracker {
    RateTracker::new(now, RATE_BUCKET, RATE_INTERVAL)
}

/// What the history of pollers remembers.
struct PolledWith(Arc<PollMetadata>);

/// The backlog in the other tables, which is there until it is empty.
struct Draining {
    backlog: Arc<BacklogManager>,
    stop: CancellationToken,
}

const INITIALIZED: u8 = 0;
const STARTED: u8 = 1;
const STOPPED: u8 = 2;

pub struct PhysicalQueue {
    this: Weak<Self>,
    parts: PhysicalQueueParts,
    metrics: Handler,
    caller: CallerInfo,
    status: AtomicU8,
    /// Canceled when the queue has stopped.
    stop: CancellationToken,
    tasks: TaskTracker,
    backlog: Arc<BacklogManager>,
    draining: Mutex<Option<Draining>>,
    matcher: Arc<Matcher>,
    liveness: Mutex<Option<Liveness>>,
    pollers: Mutex<PollerHistory<PolledWith>>,
    current_polls: AtomicI64,
    trackers: Mutex<Trackers>,
    scaling_limiter: DynamicRateLimiter,
    /// Lets one poll at a time register its version.
    registration: tokio::sync::Mutex<()>,
    has_version_monitor: AtomicBool,
}

/// Counts a poll as long as it runs.
struct PendingPoll<'a>(&'a PhysicalQueue);

impl<'a> PendingPoll<'a> {
    fn new(queue: &'a PhysicalQueue) -> Self {
        queue.count_poll(1);
        Self(queue)
    }
}

impl Drop for PendingPoll<'_> {
    fn drop(&mut self) {
        self.0.count_poll(-1);
    }
}

/// What building a backlog needs, before and after the queue exists.
struct BacklogContext<'a> {
    parts: &'a PhysicalQueueParts,
    metrics: &'a Handler,
    caller: &'a CallerInfo,
    tasks: &'a TaskTracker,
    host: Arc<Link>,
}

impl BacklogContext<'_> {
    fn build(
        &self,
        is_fair: bool,
        is_draining: bool,
        stop: CancellationToken,
    ) -> Arc<BacklogManager> {
        let config = self.parts.config.clone();
        let services = &self.parts.services;
        let store = if is_fair {
            &services.fair_task_store
        } else {
            &services.task_store
        };
        let counters = config.clone();
        let new_counter: CounterFactory = Arc::new(move || {
            Box::new(HybridCounter::new(
                counters.fairness_counter(),
                StdRng::from_os_rng(),
            ))
        });
        BacklogManager::new(BacklogParts {
            config,
            queue: self.parts.queue.clone(),
            is_draining,
            new_counter: is_fair.then_some(new_counter),
            store: store.clone(),
            host: self.host.clone(),
            metrics: self.metrics.clone(),
            time: services.time.clone(),
            lease_turns: services.lease_turns.clone(),
            stop,
            tasks: self.tasks.clone(),
            caller: self.caller.clone(),
        })
    }
}

impl PhysicalQueue {
    pub fn new(parts: PhysicalQueueParts) -> Result<Arc<Self>> {
        let config = parts.config.clone();
        let services = parts.services.clone();
        let deployment = parts.queue.version.to_deployment().unwrap_or_default();
        let breakdown = config.breakdown_metrics_by_build_id();
        let metrics = parts.metrics.with_tags(&[
            tags::operation(defs::names::MATCHING_TASK_QUEUE_MGR_SCOPE),
            tags::worker_version(&parts.queue.version.metric_tag(), breakdown),
            tags::worker_deployment_name(&deployment.series_name, breakdown),
            tags::worker_deployment_build_id(&deployment.build_id, breakdown),
        ]);
        let caller = CallerInfo::background(config.namespace(), caller_type::BACKGROUND_HIGH);
        let (stop, tasks) = (CancellationToken::new(), TaskTracker::new());
        let now = unix_nanos(&*services.time);

        // Each queue has its own, so that their limits do not interfere.
        let forwarder = if parts.queue.partition.is_child() {
            Some(Forwarder::new(
                config.clone(),
                parts.queue.clone(),
                services.matching.clone(),
                services.time.clone(),
            )?)
        } else {
            None
        };
        let validator = HistoryValidator::new(
            config.clone(),
            &*services.current_cluster,
            services.namespaces.clone(),
            services.history.clone(),
            services.time.clone(),
        );
        let decisions = config.clone();
        let decision_rate =
            move || decisions.poller_scaling_decisions_per_second() * DECISION_TOKENS as f64;

        Ok(Arc::new_cyclic(|this: &Weak<Self>| {
            let link = Arc::new(Link(this.clone()));
            let context = BacklogContext {
                parts: &parts,
                metrics: &metrics,
                caller: &caller,
                tasks: &tasks,
                host: link.clone(),
            };
            let backlog = context.build(parts.is_fair, false, stop.clone());
            let matcher = Matcher::new(MatcherParts {
                config: config.clone(),
                partition: parts.queue.partition.clone(),
                forwarder,
                client: services.matching.clone(),
                validator: Some(Arc::new(validator)),
                fc: parts.fc.clone(),
                metrics: metrics.clone(),
                host: link,
                time: services.time.clone(),
                stop: stop.clone(),
                tasks: tasks.clone(),
                caller: caller.clone(),
            });
            Self {
                this: this.clone(),
                metrics,
                caller,
                status: AtomicU8::new(INITIALIZED),
                stop,
                tasks,
                backlog,
                draining: Mutex::default(),
                matcher,
                liveness: Mutex::default(),
                pollers: Mutex::new(PollerHistory::new(config.poller_history_ttl().to_std())),
                current_polls: AtomicI64::new(0),
                trackers: Mutex::new(Trackers {
                    by_priority: BTreeMap::new(),
                    rate_limited: new_tracker(now),
                    concurrency_limited: new_tracker(now),
                }),
                scaling_limiter: DynamicRateLimiter::outgoing(decision_rate),
                registration: tokio::sync::Mutex::default(),
                has_version_monitor: AtomicBool::new(false),
                parts,
            }
        }))
    }

    fn advance(&self, from: u8, to: u8) -> bool {
        let changed = self
            .status
            .compare_exchange(from, to, Ordering::SeqCst, Ordering::SeqCst);
        changed.is_ok()
    }

    /// Gets the lease of the queue in the background, and starts to match.
    pub fn start(&self) {
        if !self.advance(INITIALIZED, STARTED) {
            return;
        }
        let (config, this) = (self.parts.config.clone(), self.this.clone());
        let on_idle = move || {
            if let Some(queue) = this.upgrade() {
                queue.unload(UnloadCause::Idle);
            }
        };
        let ttl = move || config.max_task_queue_idle_time().to_std();
        *lock(&self.liveness) = Some(Liveness::start(ttl, on_idle));
        self.backlog.start();
        self.matcher.start();
        tracing::info!(
            queue = self.parts.queue.persistence_name(),
            "started physical queue"
        );
        defs::TASK_QUEUE_STARTED_COUNTER
            .with(&self.metrics)
            .record(1);
        self.count_queue(1);
    }

    /// Stops the queue, after a last update of the database. It stays in its partition, which
    /// calls this when it unloads the queue. Others call [`Self::unload`].
    pub async fn stop(&self, cause: UnloadCause) {
        if !self.advance(STARTED, STOPPED) {
            return;
        }
        // While requests to the database are still possible.
        self.backlog.stop().await;
        if let Some(draining) = self.draining_backlog() {
            draining.stop().await;
        }
        self.matcher.stop();
        *lock(&self.liveness) = None;
        self.stop.cancel();
        self.tasks.close();
        // Later than the last task that was written, whose job might set the gauges again.
        self.backlog.clear_gauges();
        tracing::info!(
            queue = self.parts.queue.persistence_name(),
            cause = cause.as_str(),
            "stopped physical queue"
        );
        defs::TASK_QUEUE_STOPPED_COUNTER
            .with(&self.metrics)
            .record(1);
        self.count_queue(-1);
    }

    /// Waits until all jobs have ended after [`Self::stop`].
    pub async fn stopped(&self) {
        self.tasks.wait().await;
    }

    /// Asks the partition to unload this queue.
    pub fn unload(&self, cause: UnloadCause) {
        if let (Some(host), Some(this)) = (self.parts.host.upgrade(), self.this.upgrade()) {
            host.unload_queue(this, cause);
        }
    }

    pub fn is_stopped(&self) -> bool {
        self.stop.is_cancelled()
    }

    pub fn key(&self) -> &QueueKey {
        &self.parts.queue
    }

    fn count_queue(&self, delta: i64) {
        if let Some(host) = self.parts.host.upgrade() {
            host.count_queue(&self.parts.queue.version, delta);
        }
    }

    fn spawn(&self, job: impl Future<Output = ()> + Send + 'static) {
        self.tasks
            .spawn(scope::background(self.caller.clone(), job));
    }

    fn draining_backlog(&self) -> Option<Arc<BacklogManager>> {
        let draining = lock(&self.draining);
        draining.as_ref().map(|draining| draining.backlog.clone())
    }

    /// Waits until tasks can be written, which is after the leases of all tables are taken.
    pub async fn wait_until_initialized(&self) -> Result<()> {
        self.backlog.wait_until_initialized().await?;
        if let Some(draining) = self.draining_backlog() {
            draining.wait_until_initialized().await?;
        }
        Ok(())
    }

    /// Changes the scale state, which is written now with `sync`, or else with the next update.
    pub async fn update_scale_state(&self, state: PartitionScaleState, sync: bool) -> Result<()> {
        if !sync {
            self.backlog.set_scale_state(Some(state));
            return Ok(());
        }
        let update = self.backlog.update_scale_state(Some(state));
        match timeout(IO_TIMEOUT, update).await {
            Ok(result) => Ok(result?),
            Err(_) => Err(Error::deadline_exceeded(
                "timeout while writing scale state",
            )),
        }
    }

    pub fn mark_alive(&self) {
        if let Some(liveness) = &*lock(&self.liveness) {
            liveness.mark_alive();
        }
    }

    /// Writes a task to the backlog.
    pub async fn spool_task(&self, task: TaskInfo) -> Result<()> {
        self.mark_alive();
        Ok(self.backlog.spool_task(task).await?)
    }

    pub fn record_task_add(&self, result: &str, forwarded: bool, behavior: VersioningBehavior) {
        defs::TASKS_ADDED_COUNTER.with(&self.metrics).record_with(
            1,
            &[
                tags::task_add_result(result),
                tags::forwarded(forwarded),
                tags::versioning_behavior(behavior),
            ],
        );
    }

    fn count_poll(&self, delta: i64) {
        let polls = self.current_polls.fetch_add(delta, Ordering::SeqCst) + delta;
        defs::PENDING_POLLS.with(&self.metrics).record(polls as f64);
    }

    /// Waits for a task until the request ends. `None` if there is none.
    pub async fn poll(
        &self,
        metadata: Arc<PollMetadata>,
        call: CallContext,
    ) -> Result<Option<PollMatch>> {
        self.mark_alive();
        let _pending = PendingPoll::new(self);
        let services = &self.parts.services;
        let namespace_id = self.parts.queue.partition.namespace_id();
        let namespace = services.namespaces.by_id(namespace_id).await?;
        if self.parts.config.enable_deployment_versions() {
            self.ensure_registered(&metadata, &call).await?;
        }
        if !namespace.is_active_in(&services.current_cluster) {
            return Ok(self.matcher.poll_for_query(metadata, call).await);
        }
        loop {
            let polled = self.matcher.poll(metadata.clone(), call.clone()).await?;
            let matched = match polled {
                None => return Ok(None),
                Some(PollMatch::Task(matched)) => matched,
                Some(started) => {
                    if metadata.forwarded_from.is_empty() {
                        // The other partition did not tell the priority.
                        self.count(0, |rates| &mut rates.dispatched);
                    }
                    return Ok(Some(started));
                }
            };
            let task = matched.task().clone();
            // Readers skip expired tasks, but this one may have expired in the matcher. History
            // would reject it too, but later.
            let expired = |info| is_expired(info, &*services.time);
            if task.event().is_some_and(|info| expired(info)) {
                matched.discard(DropReason::ExpiredMemory);
                continue;
            }
            let priority = priority_key(&task);
            if metadata.forwarded_from.is_empty() {
                // On the partition that got the poll from the worker.
                self.count(priority, |rates| &mut rates.dispatched);
            }
            if task.source == TaskSource::History && !task.is_forwarded() {
                // On the partition that got the task from history.
                self.count(priority, |rates| &mut rates.sync_matched);
            }
            return Ok(Some(PollMatch::Task(matched)));
        }
    }

    /// The number of tasks in memory.
    pub fn backlog_count_hint(&self) -> i64 {
        let draining = self.draining_backlog();
        self.backlog.backlog_count_hint() + draining.map_or(0, |d| d.backlog_count_hint())
    }

    /// Adds a task of a backlog to the matcher.
    pub fn add_task_to_matcher(&self, task: &Arc<Task>) -> Result<()> {
        self.matcher.add_task(task)
    }

    /// Looks for the right queue of all tasks again.
    pub fn user_data_changed(&self) {
        self.matcher.reprocess_all_tasks();
    }

    pub fn refresh_limiters(&self) {
        self.matcher.refresh_limiters();
    }

    /// See [`Matcher::reprocess_redirected_tasks_after_stop`].
    pub fn reprocess_redirected_tasks_after_stop(&self) {
        self.matcher.reprocess_redirected_tasks_after_stop();
    }

    pub fn update_remote_priority_backlogs(
        &self,
        backlogs: std::collections::HashSet<RemotePriorityBacklog>,
    ) {
        self.matcher.update_remote_priority_backlogs(backlogs);
    }

    /// See [`Matcher::offer`]. Go can skip this with a failpoint for tests, which is not ported.
    pub async fn try_sync_match(
        &self,
        task: Arc<Task>,
        reply: oneshot::Receiver<TaskResponse>,
        call: CallContext,
    ) -> Offered {
        if !task.is_forwarded() {
            self.mark_alive();
            self.count(priority_key(&task), |rates| &mut rates.added);
        }
        self.matcher.offer(task, reply, call).await
    }

    /// See [`Matcher::offer_query`].
    pub async fn dispatch_query(
        &self,
        task: Arc<Task>,
        reply: oneshot::Receiver<TaskResponse>,
        call: CallContext,
    ) -> Result<Option<Box<QueryWorkflowResponse>>> {
        if !task.is_forwarded() {
            self.count(priority_key(&task), |rates| &mut rates.added);
        }
        self.matcher.offer_query(task, reply, call).await
    }

    /// See [`Matcher::offer_nexus_task`].
    pub async fn dispatch_nexus_task(
        &self,
        task: Arc<Task>,
        reply: oneshot::Receiver<TaskResponse>,
        call: CallContext,
    ) -> Result<Option<Box<DispatchNexusTaskResponse>>> {
        if !task.is_forwarded() {
            // Nexus tasks have no priorities.
            self.count(0, |rates| &mut rates.added);
        }
        self.matcher.offer_nexus_task(task, reply, call).await
    }

    pub fn update_poller(&self, identity: &str, metadata: Arc<PollMetadata>) {
        let now = unix_nanos(&*self.parts.services.time);
        lock(&self.pollers).update(now, identity, PolledWith(metadata));
    }

    pub fn remove_poller(&self, identity: &str) {
        lock(&self.pollers).remove(identity);
    }

    /// The workers that polled in the last few minutes, latest first.
    pub fn pollers(&self) -> Vec<PollerInfo> {
        let now = unix_nanos(&*self.parts.services.time);
        let mut history = lock(&self.pollers);
        let pollers = history.pollers(now, i64::MIN);
        let pollers = pollers.map(|(identity, time, PolledWith(metadata))| {
            let task_queue = metadata.task_queue_metadata.as_ref();
            let rps = task_queue.and_then(|metadata| metadata.max_tasks_per_second);
            PollerInfo {
                identity: identity.to_owned(),
                last_access_time: Some(prost_types::Timestamp {
                    seconds: time.div_euclid(NANOS_PER_SECOND),
                    nanos: time.rem_euclid(NANOS_PER_SECOND) as i32,
                }),
                rate_per_second: rps.unwrap_or(DEFAULT_DISPATCH_RPS),
                worker_version_capabilities: metadata.worker_version_capabilities.clone(),
                deployment_options: metadata.deployment_options.clone(),
            }
        });
        pollers.collect()
    }

    /// Whether there is a poll now, or was one after `earliest` in unix nanoseconds.
    pub fn has_poller_after(&self, earliest: i64) -> bool {
        if self.current_polls.load(Ordering::SeqCst) > 0 {
            return true;
        }
        let now = unix_nanos(&*self.parts.services.time);
        lock(&self.pollers).pollers(now, earliest).next().is_some()
    }

    /// For the first version of the describe API. It does not know of two backlogs, so what is
    /// drained is only in [`Self::internal_status`].
    pub fn legacy_describe(&self, include_status: bool) -> DescribeTaskQueueResponse {
        let status = include_status.then(|| {
            let mut status = self.backlog.status();
            status.rate_per_second = self.parts.rate_limits.effective_rps().0;
            status
        });
        DescribeTaskQueueResponse {
            desc_response: Some(DescribeResponse {
                pollers: self.pollers(),
                task_queue_status: status,
                ..Default::default()
            }),
        }
    }

    /// The per-version portion of DescribeTaskQueuePartition.
    pub fn describe(
        &self,
        stats: Option<&PartitionStats>,
        report_pollers: bool,
        internal_status: bool,
    ) -> PhysicalTaskQueueInfo {
        let mut info = PhysicalTaskQueueInfo::default();
        if report_pollers {
            info.pollers = self.pollers();
        }
        if let Some(stats) = stats {
            let adjusted = adjusted_stats(
                self.key(),
                self.stats_by_priority(true),
                &stats.unversioned,
                &stats.versions,
            );
            info.task_queue_stats = Some(aggregate_stats(&adjusted));
            info.task_queue_stats_by_priority_key = adjusted.into_iter().collect();
        }
        if internal_status {
            info.internal_task_queue_status = self.internal_status();
        }
        info
    }

    pub fn stats_by_priority(&self, include_rates: bool) -> BTreeMap<i32, TaskQueueStats> {
        let mut stats = self.backlog.stats_by_priority();
        if let Some(draining) = self.draining_backlog() {
            for (priority, from) in draining.stats_by_priority() {
                merge_stats(stats.entry(priority).or_default(), &from);
            }
        }
        if include_rates {
            let now = unix_nanos(&*self.parts.services.time);
            let mut trackers = lock(&self.trackers);
            for (priority, rates) in &mut trackers.by_priority {
                let stats = stats.entry(*priority).or_default();
                stats.tasks_add_rate = rates.added.rate(now);
                stats.tasks_dispatch_rate = rates.dispatched.rate(now);
            }
            let is_limited = trackers.rate_limited.rate(now) > 0.0;
            for stats in stats.values_mut() {
                stats.rate_limiting_active = is_limited;
            }
        }
        stats
    }

    /// See [`FcManager::grant_eager_tokens`].
    pub fn grant_eager_tokens(&self, priority: Option<Priority>, requested: i32) -> i32 {
        self.parts.fc.grant_eager_tokens(priority, requested)
    }

    /// The highest priority with a backlog that is old enough to matter.
    pub fn non_negligible_backlog_priority(&self) -> Option<i32> {
        let draining = self.draining_backlog();
        let draining = draining.and_then(|d| d.non_negligible_backlog_priority());
        let active = self.backlog.non_negligible_backlog_priority();
        active.into_iter().chain(draining).min()
    }

    /// The state of the subqueues of all tables.
    pub fn internal_status(&self) -> Vec<InternalTaskQueueStatus> {
        let mut statuses = self.backlog.internal_status();
        if let Some(draining) = self.draining_backlog() {
            let draining = draining.internal_status().into_iter();
            statuses.extend(draining.map(|status| InternalTaskQueueStatus {
                draining: true,
                ..status
            }));
        }
        statuses
    }

    /// The workflow whose session the only worker of this queue has, or empty.
    pub fn exclusive_worker_workflow_id(&self) -> String {
        self.backlog.exclusive_worker_workflow_id()
    }

    /// Makes the session of a workflow the only one of this queue.
    pub async fn assign_exclusive_worker(&self, workflow_id: &str) -> Result<()> {
        Ok(self.backlog.assign_exclusive_worker(workflow_id).await?)
    }

    /// Moves the workflows of a session worker that is gone back to their normal queue. Returns
    /// whether the backlog is empty now.
    pub async fn drain_session_worker_queue(&self) -> bool {
        let unbind = |info: Arc<AllocatedTaskInfo>| async move { self.unbind_session(&info).await };
        let is_drained = || {
            let statuses = self.backlog.internal_status();
            statuses.iter().all(|status| status.backlog_drained)
        };
        let drain = self.matcher.drain_session_worker_queue(unbind, is_drained);
        scope::background(self.caller.clone(), drain).await
    }

    async fn unbind_session(&self, task: &AllocatedTaskInfo) -> Result<()> {
        let task = task.data.clone().unwrap_or_default();
        let request = UnbindSessionRequest {
            namespace_id: task.namespace_id,
            execution: Some(WorkflowExecution {
                workflow_id: task.workflow_id,
                run_id: task.run_id,
            }),
            worker_queue: self.parts.queue.partition.rpc_name(),
        };
        let deadline = Some(Instant::now() + IO_TIMEOUT);
        self.parts
            .services
            .history
            .unbind_session(request, deadline)
            .await
    }

    /// Counts a task with a priority key, or with 0 if that is not known.
    fn count(&self, priority: i32, tracker: impl Fn(&mut Rates) -> &mut RateTracker) {
        self.count_n(priority, 1, tracker);
    }

    fn count_n(&self, priority: i32, n: i32, tracker: impl Fn(&mut Rates) -> &mut RateTracker) {
        let priority = match priority {
            0 => self.parts.config.default_priority_key(),
            priority => priority,
        };
        let now = unix_nanos(&*self.parts.services.time);
        let mut trackers = lock(&self.trackers);
        let rates = trackers.by_priority.entry(priority);
        tracker(rates.or_insert_with(|| Rates::new(now))).inc(now, n);
    }

    /// The rates at which tasks are added and sync matched, over all priorities.
    fn add_and_sync_match_rates(&self) -> (f32, f32) {
        let now = unix_nanos(&*self.parts.services.time);
        let mut trackers = lock(&self.trackers);
        let rates = trackers.by_priority.values_mut();
        rates.fold((0.0, 0.0), |(added, matched), rates| {
            let matched = matched + rates.sync_matched.rate(now);
            (added + rates.added.rate(now), matched)
        })
    }

    /// Tells the worker that polled since `poll_start`, in unix nanoseconds, whether to use more
    /// or fewer pollers.
    pub async fn poller_scaling_decision(
        &self,
        poll_start: i64,
        task: PolledTask,
    ) -> Option<PollerScalingDecision> {
        let stats = async {
            match self.parts.host.upgrade() {
                Some(host) => host.adjusted_stats(self).await,
                None => TaskQueueStats::default(),
            }
        };
        self.decide_on_pollers(poll_start, task, stats).await
    }

    async fn decide_on_pollers(
        &self,
        poll_start: i64,
        task: PolledTask,
        stats: impl Future<Output = TaskQueueStats>,
    ) -> Option<PollerScalingDecision> {
        use defs::names::*;
        let decision = |delta| {
            Some(PollerScalingDecision {
                poll_request_delta_suggestion: delta,
            })
        };
        let config = &self.parts.config;
        let time = &self.parts.services.time;
        let waited = Duration(unix_nanos(&**time).saturating_sub(poll_start));
        // Sync matched tasks usually arrive within milliseconds, so this poller was idle. The wait
        // for a task from the backlog is rather that for the database.
        if waited >= config.poller_scaling_wait_time() && !task.is_from_backlog {
            self.record_decision(POLLER_SCALE_DECISION_DOWN, POLLER_SCALE_REASON_IDLE);
            return decision(-1);
        }

        // Decide more often if there are more pollers.
        let pollers = lock(&self.pollers).count().max(1) as i64;
        let tokens = DECISION_TOKENS / pollers;
        if !self.scaling_limiter.allow_n(time.now(), tokens) {
            self.record_decision(POLLER_SCALE_DECISION_HOLD, POLLER_SCALE_REASON_RATE_LIMITED);
            return None;
        }

        let stats = stats.await;
        if stats.rate_limiting_active {
            // More pollers would not help.
            self.record_decision(
                POLLER_SCALE_DECISION_HOLD,
                POLLER_SCALE_REASON_TASK_QUEUE_RATE_LIMITED,
            );
            return None;
        }

        let partition = &self.parts.queue.partition;
        let reason = if self.are_tasks_delayed(&stats, task) {
            POLLER_SCALE_REASON_DELAY
        } else if partition.supports_partitions() && !partition.is_root() {
            // Only the root sees all tasks. Queues without partitions do too.
            return None;
        } else if self.are_tasks_added_faster(&stats) {
            POLLER_SCALE_REASON_RATIO
        } else {
            return None;
        };
        self.record_decision(POLLER_SCALE_DECISION_UP, reason);
        decision(1)
    }

    fn record_decision(&self, decision: &'static str, reason: &'static str) {
        if self.parts.config.enable_poller_scaling_decision_metrics() {
            let tags = [tags::poller_scale_decision(decision), tags::reason(reason)];
            defs::POLLER_SCALE_DECISION_COUNTER
                .with(&self.metrics)
                .record_with(1, &tags);
        }
    }

    /// Whether tasks take too long to get to a worker.
    fn are_tasks_delayed(&self, stats: &TaskQueueStats, task: PolledTask) -> bool {
        let config = &self.parts.config;
        let limit = config.poller_scaling_backlog_age_scale_up().as_nanos();
        if config.use_signals_v2_for_poller_scaling() {
            let now = unix_nanos(&*self.parts.services.time);
            return now.saturating_sub(task.created) > limit;
        }
        let age = stats.approximate_backlog_age.unwrap_or_default();
        let age = age.seconds.saturating_mul(NANOS_PER_SECOND) + i64::from(age.nanos);
        stats.approximate_backlog_count > 0 && age > limit
    }

    /// Whether tasks are added faster than they are dispatched.
    fn are_tasks_added_faster(&self, stats: &TaskQueueStats) -> bool {
        let config = &self.parts.config;
        let (added, dispatched) = if config.use_signals_v2_for_poller_scaling() {
            self.add_and_sync_match_rates()
        } else {
            (stats.tasks_add_rate, stats.tasks_dispatch_rate)
        };
        // This is true without any dispatched task, but not without added ones, which is NaN.
        let ratio = f64::from(added) / f64::from(dispatched);
        ratio > config.poller_scaling_task_add_to_dispatch_ratio()
    }

    fn deployment_data<T>(&self, f: impl FnOnce(&DeploymentData) -> T) -> Result<T> {
        let state = self.parts.user_data.borrow();
        if state.is_closed {
            return Err(task_queue_closed());
        }
        let task_type = self.parts.queue.partition.task_type();
        Ok(match deployment_data_in(&state, task_type) {
            Some(data) => f(data),
            None => f(&DeploymentData::default()),
        })
    }

    async fn is_registered(&self, version: &WorkerDeploymentVersion) -> Result<bool> {
        let host = self.parts.host.upgrade().ok_or_else(task_queue_closed)?;
        host.wait_for_user_data_write().await?;
        self.deployment_data(|data| deployment_data::has_version(data, version))
    }

    /// Makes sure that the user data has the deployment version of a poller, which the workflow of
    /// the version writes there.
    async fn ensure_registered(&self, metadata: &PollMetadata, call: &CallContext) -> Result<()> {
        let deployment = capabilities::deployment(
            metadata.worker_version_capabilities.as_ref(),
            metadata.deployment_options.as_ref(),
        )?;
        let Some(deployment) = deployment else {
            return Ok(());
        };
        // Such as the queues for commands to workers.
        if !self.parts.queue.partition.supports_versioning() {
            return Ok(());
        }
        let version = version::from_deployment(&deployment);
        if self.is_registered(&version).await? {
            return Ok(());
        }
        let _turn = tokio::select! {
            biased;
            error = call.ended() => return Err(error),
            turn = self.registration.lock() => turn,
        };
        // Another poll may have registered it in the meantime.
        if self.is_registered(&version).await? {
            return Ok(());
        }
        if let Err(error) = self.register(&deployment, call).await {
            if !matches!(
                error.kind(),
                ErrorKind::Cancelled | ErrorKind::DeadlineExceeded
            ) {
                // The other polls wait for their turn, so this limits the rate of all of them.
                self.parts.services.time.sleep(REGISTRATION_BACKOFF).await;
            }
            return Err(error);
        }

        let task_type = self.parts.queue.partition.task_type();
        let mut user_data = self.parts.user_data.clone();
        let has_arrived = user_data.wait_for(|state| {
            let data = deployment_data_in(state, task_type);
            state.is_closed || data.is_some_and(|data| deployment_data::has_version(data, &version))
        });
        tokio::select! {
            biased;
            state = has_arrived => match state {
                Ok(state) if !state.is_closed => Ok(()),
                _ => Err(task_queue_closed()),
            },
            error = call.ended() => {
                self.start_version_monitor();
                tracing::warn!(
                    deployment = deployment.series_name,
                    build_id = deployment.build_id,
                    "deployment version is not in the user data yet"
                );
                Err(error)
            }
        }
    }

    async fn register(&self, deployment: &Deployment, call: &CallContext) -> Result<()> {
        let config = &self.parts.config;
        let limit = config.max_versions_in_task_queue();
        let count = self.deployment_data(deployment_data::count_versions)?;
        // One more is allowed, because the deployment may then delete old versions.
        if count as i64 > limit {
            defs::WORKER_DEPLOYMENT_LIMIT_EXCEEDED
                .with(&self.parts.services.metrics)
                .record_with(
                    1,
                    &[
                        tags::namespace(config.namespace()),
                        tags::worker_deployment_limit_type(
                            defs::names::WORKER_DEPLOYMENT_LIMIT_VERSIONS_PER_TASK_QUEUE,
                        ),
                    ],
                );
            return Err(Error::resource_exhausted(
                ResourceExhaustedCause::WorkerDeploymentLimits,
                ResourceExhaustedScope::Namespace,
                format!(
                    "exceeding maximum number of Deployment Versions in this task queue (limit = {limit})"
                ),
            ));
        }
        let task_queue = self.parts.queue.partition.task_queue();
        let namespace = &self.parts.services.namespaces;
        let namespace = namespace.by_id(task_queue.namespace_id()).await?;
        let registration = self.parts.services.deployments.register_task_queue_worker(
            &namespace,
            deployment,
            task_queue.name(),
            self.task_type(),
            call.deadline,
        );
        let result = tokio::select! {
            biased;
            result = registration => result,
            error = call.ended() => Err(error),
        };
        result.map_err(|error| match error.kind() {
            ErrorKind::Cancelled | ErrorKind::DeadlineExceeded => error,
            ErrorKind::ResourceExhausted(detail)
                if detail.cause() == ResourceExhaustedCause::WorkerDeploymentLimits =>
            {
                error
            }
            // Others are of no use for the worker.
            _ => {
                tracing::error!(%error, "could not register a deployment version");
                version_not_ready()
            }
        })
    }

    fn task_type(&self) -> TaskQueueType {
        TaskQueueType::try_from(self.parts.queue.partition.task_type())
            .unwrap_or(TaskQueueType::Unspecified)
    }

    /// Counts how often the version of this queue is still missing in the user data, unless that is
    /// done already.
    fn start_version_monitor(&self) {
        if self.has_version_monitor.swap(true, Ordering::SeqCst) {
            return;
        }
        let Some(this) = self.this.upgrade() else {
            return;
        };
        self.spawn(async move {
            let stop = this.stop.clone();
            stop.run_until_cancelled(this.monitor_version()).await;
            this.has_version_monitor.store(false, Ordering::SeqCst);
        });
    }

    async fn monitor_version(&self) {
        let (config, time) = (&self.parts.config, &self.parts.services.time);
        let version = self.parts.queue.version.to_deployment_version();
        let version = version.unwrap_or_default();
        time.sleep(config.deployment_version_monitor_grace_period())
            .await;
        let interval = config.deployment_version_monitor_interval();
        // An error means that the partition is unloaded.
        while let Ok(false) = self.is_registered(&version).await {
            tracing::error!(
                deployment = version.deployment_name,
                build_id = version.build_id,
                "deployment version is missing in the user data"
            );
            defs::DEPLOYMENT_VERSION_MISSING_FROM_USER_DATA
                .with(&self.metrics)
                .record(1);
            time.sleep(interval).await;
        }
    }

    /// Reads the other tables too, until they are empty.
    fn set_up_draining(&self) {
        let context = BacklogContext {
            parts: &self.parts,
            metrics: &self.metrics,
            caller: &self.caller,
            tasks: &self.tasks,
            host: Arc::new(Link(self.this.clone())),
        };
        let stop = self.stop.child_token();
        let backlog = context.build(!self.parts.is_fair, true, stop.clone());
        {
            let mut draining = lock(&self.draining);
            if draining.is_some() {
                tracing::error!("draining of a queue was set up twice");
                return;
            }
            *draining = Some(Draining {
                backlog: backlog.clone(),
                stop,
            });
        }
        tracing::info!(
            queue = self.parts.queue.persistence_name(),
            "draining other tables"
        );
        backlog.start();
    }

    async fn finish_draining(&self) {
        let Some(Draining { backlog, stop }) = lock(&self.draining).take() else {
            return;
        };
        let update = self.backlog.set_other_has_tasks(false);
        match timeout(IO_TIMEOUT, update).await {
            Ok(Ok(())) => {}
            // It has changed in memory, and is written with the next update.
            Ok(Err(error)) => tracing::warn!(%error, "could not write that a queue is drained"),
            Err(_) => tracing::warn!("timeout while writing that a queue is drained"),
        }
        backlog.final_deletion().await;
        backlog.stop().await;
        stop.cancel();
        tracing::info!(
            queue = self.parts.queue.persistence_name(),
            "drained other tables"
        );
    }

    /// The scale state is in the metadata of the queue, which each kind of table has its own of.
    /// After a switch, that of the active table can be old or missing, so it is merged with the
    /// other one. No partition with a backlog is forgotten, because
    ///
    /// - the draining backlog sets `other_has_tasks` in its table, so the first load after a switch
    ///   comes here,
    /// - the state in the active table does not change before the lease of the other table is
    ///   taken, since the scale manager is not started, and
    /// - the merged state is in memory before the other table is drained, so it is written no later
    ///   than that `other_has_tasks` is false in the active table.
    fn start_scale_manager(&self, state: Option<PartitionScaleState>, is_draining: bool) {
        let state = if is_draining {
            let now = unix_nanos(&*self.parts.services.time);
            let active = self.backlog.scale_state();
            match merge_scale_states(active.as_ref(), state.as_ref(), now) {
                Some(merged) => {
                    self.backlog.set_scale_state(Some(merged.clone()));
                    Some(merged)
                }
                None => active,
            }
        } else {
            state
        };
        if let Some(host) = self.parts.host.upgrade() {
            host.start_scale_manager(state);
        }
    }

    #[cfg(test)]
    pub(crate) fn backlog(&self) -> &Arc<BacklogManager> {
        &self.backlog
    }
}

fn priority_key(task: &Task) -> i32 {
    task.priority().map_or(0, |priority| priority.priority_key)
}

/// The deployment data of one type of task queue.
pub fn deployment_data_in(state: &UserDataState, task_type: i32) -> Option<&DeploymentData> {
    let data = state.data.as_ref()?.data.as_ref()?;
    data.per_type.get(&task_type)?.deployment_data.as_ref()
}

/// How the backlog and the matcher call their queue. They do not outlive it for long.
struct Link(Weak<PhysicalQueue>);

#[async_trait]
impl BacklogHost for Link {
    fn unload(&self, cause: UnloadCause) {
        if let Some(queue) = self.0.upgrade() {
            queue.unload(cause);
        }
    }

    fn start_scale_manager(&self, state: Option<PartitionScaleState>, is_draining: bool) {
        if let Some(queue) = self.0.upgrade() {
            queue.start_scale_manager(state, is_draining);
        }
    }

    fn set_up_draining(&self) {
        if let Some(queue) = self.0.upgrade() {
            queue.set_up_draining();
        }
    }

    fn finished_draining(&self) {
        if let Some(queue) = self.0.upgrade() {
            let this = queue.clone();
            queue.spawn(async move { this.finish_draining().await });
        }
    }

    async fn add_spooled_task(&self, task: Task) -> Result<()> {
        let queue = self.0.upgrade().ok_or_else(task_queue_closed)?;
        let host = queue.parts.host.upgrade().ok_or_else(task_queue_closed)?;
        host.add_spooled_task(task, &queue).await
    }

    async fn unbind_session(&self, task: &AllocatedTaskInfo) -> Result<()> {
        let queue = self.0.upgrade().ok_or_else(task_queue_closed)?;
        queue.unbind_session(task).await
    }

    fn fairness_weights(&self) -> Arc<WeightOverrides> {
        let queue = self.0.upgrade();
        queue.map_or_else(Arc::default, |queue| {
            queue.parts.rate_limits.weight_overrides()
        })
    }
}

#[async_trait]
impl MatcherHost for Link {
    fn on_blocked(&self, reason: SyncMatchOutcome) {
        let Some(queue) = self.0.upgrade() else {
            return;
        };
        let now = unix_nanos(&*queue.parts.services.time);
        let mut trackers = lock(&queue.trackers);
        match reason {
            SyncMatchOutcome::RateLimited => trackers.rate_limited.inc(now, 1),
            // Not reported anywhere yet, as in Go.
            SyncMatchOutcome::ConcurrencyLimited => trackers.concurrency_limited.inc(now, 1),
            _ => {}
        }
    }

    fn mark_alive(&self) {
        if let Some(queue) = self.0.upgrade() {
            queue.mark_alive();
        }
    }

    fn exclusive_worker_workflow_id(&self) -> String {
        let queue = self.0.upgrade();
        queue.map_or_else(String::new, |queue| queue.exclusive_worker_workflow_id())
    }

    async fn assign_exclusive_worker(&self, workflow_id: &str) -> Result<()> {
        let queue = self.0.upgrade().ok_or_else(task_queue_closed)?;
        queue.assign_exclusive_worker(workflow_id).await
    }
}

#[cfg(test)]
mod tests;
