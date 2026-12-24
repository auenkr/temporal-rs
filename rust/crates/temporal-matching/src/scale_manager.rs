//! Changes the number of partitions of a task queue. Port of `scale_manager.go`.
//!
//! It runs on the root partition only. One job owns the state and calls the [`PartitionScaler`],
//! which decides on the number. The state is in the metadata of the unversioned queue, and what the
//! other partitions and the clients need of it in the ephemeral data.

use std::collections::BTreeSet;
use std::sync::atomic::{AtomicI32, AtomicI64, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use prost::bytes::Bytes;
use temporal_common::backoff::jitter;
use temporal_common::go::Duration;
use temporal_common::headers::{CallerInfo, scope};
use temporal_common::metrics::{Handler, Tag, defs, tags};
use temporal_common::tqid::Partition;
use temporal_dynamicconfig::keys::PartitionScaleManagerSettings;
use temporal_proto::temporal::api::enums::v1::WorkerDeploymentVersionStatus as VersionStatus;
use temporal_proto::temporal::api::taskqueue::v1::TaskQueueVersionSelection;
use temporal_proto::temporal::server::api::matchingservice::v1::{
    DescribeTaskQueuePartitionRequest, DescribeTaskQueuePartitionResponse,
};
use temporal_proto::temporal::server::api::persistence::v1::{DeploymentData, PartitionScaleState};
use temporal_proto::temporal::server::api::taskqueue::v1::task_queue_partition::PartitionId;
use temporal_proto::temporal::server::api::taskqueue::v1::{
    InternalTaskQueueStatus, PartitionScaleInfo, TaskQueuePartition,
};
use temporal_worker_versioning::version;
use tokio::sync::Notify;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

use crate::bits::BitSet;
use crate::clock::{NANOS_PER_SECOND, TimeSource, unix_nanos};
use crate::compact8;
use crate::error::Result;
use crate::lock;
use crate::partition_scaler::{Decision, Input, PartitionScaler};
use crate::physical_queue::IO_TIMEOUT;

/// What the scale manager uses of its partition and of other partitions.
#[async_trait]
pub trait ScaleHost: Send + Sync {
    /// Changes the state in the metadata of the unversioned queue, and writes it with `sync`.
    async fn update_scale_state(&self, state: PartitionScaleState, sync: bool) -> Result<()>;

    /// Tells the other partitions how many there are.
    fn set_partition_scale(&self, info: PartitionScaleInfo);

    /// The versions of the task queue. Fails if they are unknown.
    fn deployment_data(&self) -> Result<DeploymentData>;

    async fn describe_partition(
        &self,
        request: DescribeTaskQueuePartitionRequest,
        deadline: Option<Instant>,
    ) -> Result<DescribeTaskQueuePartitionResponse>;
}

pub struct ScaleManagerParts {
    pub partition: Partition,
    pub scaler: Box<dyn PartitionScaler>,
    pub settings: Box<dyn Fn() -> PartitionScaleManagerSettings + Send + Sync>,
    /// The number of write partitions in the dynamic config.
    pub write_partitions: Box<dyn Fn() -> i32 + Send + Sync>,
    pub emit_gauges: Box<dyn Fn() -> bool + Send + Sync>,
    pub metrics: Handler,
    pub time: Arc<dyn TimeSource>,
    pub caller: CallerInfo,
}

/// What the job shares with those who add tasks.
struct Shared {
    /// Fixed when the partition is loaded.
    batch_size: i64,
    /// Estimated tasks on all partitions since the last call of the scaler.
    batch: AtomicI64,
    /// The number of write partitions if they are managed, or 0.
    current_write: AtomicI32,
    wakeup: Notify,
}

impl Shared {
    fn new(batch_size: i32) -> Self {
        Self {
            batch_size: batch_size.into(),
            batch: AtomicI64::new(0),
            current_write: AtomicI32::new(0),
            wakeup: Notify::new(),
        }
    }

    /// Returns whether there is enough for a batch.
    fn add(&self, estimate: i64) -> bool {
        // The estimate grows with the number of partitions, so it can replace an unknown number.
        let partitions = match self.current_write.load(Ordering::SeqCst) {
            write if write > 0 => write.into(),
            _ => estimate,
        };
        let batch = self.batch.fetch_add(estimate, Ordering::SeqCst) + estimate;
        batch >= partitions * self.batch_size
    }
}

pub struct ScaleManager {
    shared: Arc<Shared>,
    /// Taken by the start.
    parts: Mutex<Option<ScaleManagerParts>>,
    stop: CancellationToken,
    tasks: TaskTracker,
}

impl ScaleManager {
    pub fn new(parts: ScaleManagerParts) -> Self {
        Self {
            shared: Arc::new(Shared::new((parts.settings)().batch_size)),
            parts: Mutex::new(Some(parts)),
            stop: CancellationToken::new(),
            tasks: TaskTracker::new(),
        }
    }

    /// Called when the metadata of the unversioned queue is loaded. Only the first call counts.
    pub fn start(&self, state: Option<PartitionScaleState>, host: Arc<dyn ScaleHost>) {
        let Some(parts) = lock(&self.parts).take() else {
            return;
        };
        let caller = parts.caller.clone();
        let mut worker = Worker::new(parts, self.shared.clone(), host);
        worker.set_state(state, &(worker.parts.settings)());
        let stop = self.stop.clone();
        self.tasks.spawn(scope::background(caller, async move {
            stop.run_until_cancelled(worker.run()).await;
            // So that the maximum over all nodes is right.
            worker.parts.record_gauges(-1, -1, -1);
        }));
        self.tasks.close();
    }

    pub fn stop(&self) {
        self.stop.cancel();
        if let Some(parts) = lock(&self.parts).take() {
            parts.record_gauges(-1, -1, -1);
            self.tasks.close();
        }
    }

    /// Waits until the job has ended after [`Self::stop`].
    pub async fn stopped(&self) {
        self.tasks.wait().await;
    }

    /// Records tasks that were added to this partition, multiplied by how many partitions there are.
    pub fn added_tasks(&self, estimate: i64) {
        if self.shared.add(estimate) {
            self.shared.wakeup.notify_one();
        }
    }
}

impl ScaleManagerParts {
    fn now(&self) -> i64 {
        unix_nanos(&*self.time)
    }

    fn record_gauges(&self, read: i32, write: i32, target: i32) {
        if (self.emit_gauges)() {
            for (gauge, value) in [
                (defs::PARTITION_SCALE_READ, read),
                (defs::PARTITION_SCALE_WRITE, write),
                (defs::PARTITION_SCALE_TARGET, target),
            ] {
                gauge.with(&self.metrics).record(value.into());
            }
        }
    }

    fn count_event(&self, is_shadow: bool) {
        let tag = Tag::new(tags::SCALER_SHADOW_MODE, is_shadow.to_string());
        defs::PARTITION_SCALE_EVENTS
            .with(&self.metrics)
            .record_with(1, &[tag]);
    }
}

/// The job, with the state that only it uses.
struct Worker {
    parts: ScaleManagerParts,
    shared: Arc<Shared>,
    host: Arc<dyn ScaleHost>,
    state: Option<PartitionScaleState>,
    /// The scaler is not called before this time.
    next_decision: Option<i64>,
    /// The next time to report a decision that is not applied.
    next_shadow_report: Option<i64>,
    last_shadow_target: i32,
}

impl Worker {
    fn new(parts: ScaleManagerParts, shared: Arc<Shared>, host: Arc<dyn ScaleHost>) -> Self {
        Self {
            parts,
            shared,
            host,
            state: None,
            next_decision: None,
            next_shadow_report: None,
            last_shadow_target: 0,
        }
    }

    async fn run(&mut self) {
        let time = self.parts.time.clone();
        let shared = self.shared.clone();
        let interval = |worker: &Self| {
            let settings = (worker.parts.settings)();
            time.sleep(jitter(settings.background_interval, 0.05))
        };
        let mut timer = interval(self);
        loop {
            tokio::select! {
                () = shared.wakeup.notified() => self.call_scaler().await,
                () = &mut timer => {
                    timer = interval(self);
                    // Also without tasks, so that the number of partitions can go down.
                    self.call_scaler().await;
                    self.update_backlog_and_drain_state().await;
                }
            }
        }
    }

    fn target(&self) -> i32 {
        self.state.as_ref().map_or(0, |state| state.target)
    }

    /// Calls the scaler with the tasks since the last call, and applies its decision.
    async fn call_scaler(&mut self) {
        let now = self.parts.now();
        if self.next_decision.is_some_and(|next| now < next) {
            return;
        }
        let settings = (self.parts.settings)();
        // Decisions are only reported, not applied.
        let is_shadow = !settings.enabled;
        if is_shadow && self.target() != 0 {
            self.release(&settings).await;
        }

        let tasks = self.shared.batch.swap(0, Ordering::SeqCst);
        let state = self.state.clone().unwrap_or_default();
        let decision = self.parts.scaler.on_tasks(
            now,
            Input {
                num_tasks: i32::try_from(tasks).unwrap_or(i32::MAX),
                current_target: state.target,
                backlog_counts: &state.backlog_counts,
                private_state: state.private_scaler_state.as_ref(),
            },
        );
        let (target, backlog_cap, private_state, reason) = match decision {
            Decision::NoChange => return,
            Decision::Disable { reason } => (0, 0, None, reason),
            Decision::Target {
                partitions,
                backlog_cap,
                private_state,
                reason,
            } => (partitions, backlog_cap, private_state, reason),
        };
        let backlog_cap = i32::from(compact8::encode(backlog_cap.into()));
        let has_leftovers = !state.backlog_state.is_empty()
            || !state.backlog_counts.is_empty()
            || state.backlog_cap != 0
            || state.private_scaler_state.is_some();
        if target == state.target
            && backlog_cap == state.backlog_cap
            && !(target == 0 && has_leftovers)
        {
            return;
        }

        let previous = info_of(self.state.as_ref(), &settings);
        let previous_target = state.target;
        let mut new = PartitionScaleState {
            target,
            max_target: state.max_target.max(target),
            target_version: self.parts.now(),
            backlog_cap,
            private_scaler_state: private_state,
            ..state
        };
        if target == 0 {
            // From now on only the dynamic config counts. Tasks in other partitions than those that
            // it reads stay there until they time out.
            new.backlog_state.clear();
            new.backlog_counts = Bytes::new();
            new.backlog_cap = 0;
            new.private_scaler_state = None;
        }
        // All partitions that may have a backlog. At first these are also those of the dynamic
        // config.
        let mut backlogged = target;
        if previous_target == 0 && target > 0 {
            backlogged = backlogged.max((self.parts.write_partitions)());
        }
        let mut bits = BitSet(std::mem::take(&mut new.backlog_state));
        for partition in 0..backlogged {
            bits.set(partition);
        }
        new.backlog_state = bits.0;
        let max_target = new.max_target;

        if is_shadow {
            let interval = settings.shadow_mode_log_interval;
            let now = self.parts.now();
            if interval <= Duration::ZERO
                || self.next_shadow_report.is_some_and(|next| now < next)
                || self.last_shadow_target == target
                || target <= 0
            {
                // This event shows that it still runs.
                self.parts.count_event(true);
                return;
            }
            // No partitions to read and write means that the target is not applied.
            self.parts.record_gauges(0, 0, target);
            self.next_shadow_report = Some(now.saturating_add(interval.as_nanos()));
            self.last_shadow_target = target;
        } else {
            // It must be written before it has an effect.
            if let Err(error) = self.host.update_scale_state(new.clone(), true).await {
                tracing::error!(%error, "could not write a new number of partitions");
                return;
            }
            self.set_state(Some(new), &settings);
        }

        let cooldown = NANOS_PER_SECOND as f32 / settings.max_rate;
        let cooldown = if cooldown.is_finite() {
            cooldown as i64
        } else {
            0
        };
        self.next_decision = Some(self.parts.now().saturating_add(cooldown));

        if target == 0 {
            tracing::info!(
                previous.read,
                previous.write,
                reason,
                "disabled managed scaling"
            );
        } else {
            tracing::info!(
                target,
                previous_target,
                max_target,
                reason,
                is_shadow,
                "new target"
            );
        }
        self.parts.count_event(is_shadow);
    }

    /// Goes back to the number of write partitions in the dynamic config when the scaler is no longer
    /// in control. The read partitions stay until they are drained. Later decisions start from there.
    async fn release(&mut self, settings: &PartitionScaleManagerSettings) {
        let Some(state) = &self.state else {
            return;
        };
        let previous_target = state.target;
        let new = PartitionScaleState {
            target: 0,
            private_scaler_state: None,
            target_version: self.parts.now(),
            ..state.clone()
        };
        if let Err(error) = self.host.update_scale_state(new.clone(), true).await {
            tracing::error!(%error, "could not release the number of partitions");
            return;
        }
        self.set_state(Some(new), settings);
        tracing::info!(previous_target, "released managed scale state to baseline");
    }

    /// Lets a state take effect, which has to be in the metadata of the queue already.
    fn set_state(
        &mut self,
        state: Option<PartitionScaleState>,
        settings: &PartitionScaleManagerSettings,
    ) {
        let previous = info_of(self.state.as_ref(), settings);
        self.state = state;
        let info = info_of(self.state.as_ref(), settings);
        self.shared
            .current_write
            .store(info.write, Ordering::SeqCst);
        self.parts
            .record_gauges(info.read, info.write, self.target());
        if info != previous {
            self.host.set_partition_scale(info);
        }
    }

    /// Asks all partitions for their backlog, and stops to read those above the target that have
    /// none left.
    async fn update_backlog_and_drain_state(&mut self) {
        let settings = (self.parts.settings)();
        let read = read_count(self.state.as_ref());
        if !settings.enabled || read == 0 {
            return;
        }
        let Ok(versions) = self
            .host
            .deployment_data()
            .map(|d| versions_to_describe(&d))
        else {
            return;
        };
        let mut new = self.state.clone().unwrap_or_default();
        let since_target = self.parts.now().saturating_sub(new.target_version);
        let can_drain = new.target > 0 && since_target >= settings.drain_buffer_time.as_nanos();
        let info = info_of(self.state.as_ref(), &settings);
        let mut counts = new.backlog_counts.to_vec();
        counts.resize(read as usize, 0);
        let mut bits = BitSet(std::mem::take(&mut new.backlog_state));
        let (mut drained, mut has_changed) = (Vec::new(), false);

        for (id, count) in (0..read).zip(&mut counts) {
            let request = self.describe_request(id, &versions);
            let deadline = Some(Instant::now() + IO_TIMEOUT);
            // Without an answer, the last known count stays.
            let Ok(response) = self.host.describe_partition(request, deadline).await else {
                continue;
            };
            let updated = compact8::update(total_backlog(&response), *count);
            has_changed |= updated != *count;
            *count = updated;
            if can_drain && id >= new.target && bits.get(id) && is_drained(&response, &info) {
                drained.push(id);
            }
        }

        if !has_changed && drained.is_empty() {
            return;
        }
        for id in &drained {
            bits.clear(*id);
        }
        new.backlog_counts = counts.into();
        new.backlog_state = bits.0;
        // Drained partitions must be written before that has an effect. Counts can wait for the
        // next update.
        let sync = !drained.is_empty();
        if let Err(error) = self.host.update_scale_state(new.clone(), sync).await {
            tracing::error!(%error, "could not write the state of partitions");
            return;
        }
        if sync {
            let read = read_count(Some(&new));
            tracing::info!(?drained, info.write, info.read, read, "drained partitions");
        }
        self.set_state(Some(new), &settings);
    }

    fn describe_request(&self, id: i32, versions: &[String]) -> DescribeTaskQueuePartitionRequest {
        let partition = &self.parts.partition;
        DescribeTaskQueuePartitionRequest {
            namespace_id: partition.namespace_id().to_owned(),
            task_queue_partition: Some(TaskQueuePartition {
                task_queue: partition.task_queue().name().to_owned(),
                task_queue_type: partition.task_type(),
                partition_id: Some(PartitionId::NormalPartitionId(id)),
            }),
            versions: Some(TaskQueueVersionSelection {
                build_ids: versions.to_vec(),
                unversioned: true,
                // In case that the user data is old.
                all_active: true,
            }),
            report_internal_task_queue_status: true,
            only_if_loaded: true,
            ..Default::default()
        }
    }
}

/// All versions that may have a backlog, also if they are not loaded.
///
/// These are not the drained ones, and not deleted ones. Whoever deletes a version by force gives up
/// its tasks, so these must not keep a partition forever.
fn versions_to_describe(data: &DeploymentData) -> Vec<String> {
    let is_drained = |status| status == i32::from(VersionStatus::Drained);
    let mut versions = BTreeSet::new();
    for data in &data.versions {
        if let Some(version) = &data.version
            && !version.deployment_name.is_empty()
            && !version.build_id.is_empty()
            && !is_drained(data.status)
        {
            versions.insert(version::to_string_v32(Some(version)));
        }
    }
    for (deployment, data) in &data.deployments_data {
        for (build_id, version) in &data.versions {
            if !version.deleted && !is_drained(version.status) {
                versions.insert(version::build_id_to_string_v32(deployment, build_id));
            }
        }
    }
    versions.into_iter().collect()
}

fn statuses(
    response: &DescribeTaskQueuePartitionResponse,
) -> impl Iterator<Item = &InternalTaskQueueStatus> {
    let versions = response.versions_info_internal.values();
    let queues = versions.filter_map(|version| version.physical_task_queue_info.as_ref());
    queues.flat_map(|queue| &queue.internal_task_queue_status)
}

fn total_backlog(response: &DescribeTaskQueuePartitionResponse) -> i64 {
    statuses(response)
        .map(|status| status.approximate_backlog_count)
        .sum()
}

/// Whether a partition has no tasks and knows that it gets no new ones. It knows that if it has the
/// current state. Its version tells it from an earlier one with the same numbers.
fn is_drained(response: &DescribeTaskQueuePartitionResponse, info: &PartitionScaleInfo) -> bool {
    let key = |info: &PartitionScaleInfo| (info.version, info.read, info.write);
    let is_current = response.scale_info.as_ref().map(key) == Some(key(info));
    is_current && statuses(response).all(|status| status.backlog_drained)
}

/// How many partitions may have tasks.
fn read_count(state: Option<&PartitionScaleState>) -> i32 {
    state.map_or(0, |state| {
        state.target.max(BitSet(state.backlog_state.clone()).len())
    })
}

/// What other nodes need to know of the state.
fn info_of(
    state: Option<&PartitionScaleState>,
    settings: &PartitionScaleManagerSettings,
) -> PartitionScaleInfo {
    let read = read_count(state);
    let no_state = PartitionScaleState::default();
    let state = state.unwrap_or(&no_state);
    // Only a few partitions stop to take tasks at the same time.
    let shrink = (read as f32 * settings.shrink_ratio) as i32;
    let shrink = shrink.min(settings.shrink_delta).max(1);
    PartitionScaleInfo {
        read,
        write: state.target.max(read - shrink),
        backlog_counts: state.backlog_counts.clone(),
        backlog_cap: state.backlog_cap,
        version: state.target_version,
    }
}

/// Merges the state in the metadata of the active table with that of the other one, after a switch
/// between queues with and without fairness. `None` if the active state stays as it is.
///
/// Each can be old or missing. All partitions with a backlog in either of them are kept, and the
/// rest comes from the one that changed last. Its version becomes `now`, so that no partition is
/// drained before all of them know the new state.
pub fn merge_scale_states(
    active: Option<&PartitionScaleState>,
    other: Option<&PartitionScaleState>,
    now: i64,
) -> Option<PartitionScaleState> {
    let other = other?;
    let no_state = PartitionScaleState::default();
    let current = active.unwrap_or(&no_state);
    let (newer, older) = if other.target_version > current.target_version {
        (other, current)
    } else {
        (current, other)
    };
    let mut merged = newer.clone();
    merged.max_target = merged.max_target.max(older.max_target);
    let bits = BitSet(std::mem::take(&mut merged.backlog_state));
    merged.backlog_state = bits.union(&BitSet(older.backlog_state.clone())).0;
    if Some(&merged) == active {
        return None;
    }
    merged.target_version = now;
    Some(merged)
}

#[cfg(test)]
mod tests;
