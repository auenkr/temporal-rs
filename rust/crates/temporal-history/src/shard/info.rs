//! The persistent state of queues, metrics about it, and what other clusters have
//! (`context_impl.go`).

use std::collections::HashMap;
use std::sync::Arc;

use prost::Message;
use temporal_common::backoff::jitter;
use temporal_common::go::Duration;
use temporal_common::headers::{CallerInfo, caller_type, scope};
use temporal_common::metrics::defs::names;
use temporal_common::metrics::{defs, tags};
use temporal_common::shard::map_shard;
use temporal_namespace::Namespace;
use temporal_persistence::tasks::{Category, CategoryType, Key};
use temporal_persistence::types::GetHistoryTasksRequest;
use temporal_proto::temporal::server::api::historyservice::v1::{
    HandoverNamespaceInfo, ShardReplicationStatusPerCluster,
};
use temporal_proto::temporal::server::api::persistence::v1::{QueueReaderState, ShardInfo};

use super::context::{ShardImpl, State};
use super::util::{cluster_shard_of_reader, min_task_key};
use crate::error::{Error, Result};
use crate::tasks::serialization;
use crate::time::{EPOCH, Time, add, sub, to_proto_timestamp};

const QUEUE_METRICS_INTERVAL: Duration = Duration::from_mins(5);
const QUEUE_METRICS_JITTER: f64 = 0.15;
const WARN_IMMEDIATE_LAG: i64 = 3_000_000;
const WARN_SCHEDULED_LAG: Duration = Duration::from_mins(30);

/// Tasks that an immediate queue has not finished.
struct Backlog {
    category: Category,
    min: Key,
    max: Key,
}

impl ShardImpl {
    pub(super) fn high_watermark(&self, state: &mut State, category: Category) -> Key {
        let now = self.services.time_source.now();
        let max_shift = self.services.config.timer_processor_max_time_shift.get();
        state
            .keys
            .exclusive_reader_high_watermark(category, now, max_shift)
    }

    /// Changes the shard info in memory, and writes it if the last time was long ago or many tasks
    /// were completed since.
    pub(super) async fn update_info(
        &self,
        tasks_completed: usize,
        update: impl FnOnce(&mut ShardInfo) + Send,
    ) -> Result<()> {
        let config = &self.services.config;
        let metrics = &self.services.metrics;
        // Prepared under the lock, in a block, because guards must not live while waiting.
        let (mut info, range_id, previous) = {
            let _gate = self.gate.lock().await;
            let mut state = self.state();
            self.check_acquired(&state)?;
            state.tasks_completed += tasks_completed;
            update(&mut state.info);
            state.info.stolen_since_renew = 0;

            let now = self.services.time_source.now();
            let too_early = add(state.last_updated, config.shard_update_min_interval.get()) > now;
            // 0 means that only the time counts.
            let min_tasks = usize::try_from(config.shard_update_min_tasks_completed.get());
            let enough_tasks = min_tasks.is_ok_and(|min| min > 0 && state.tasks_completed >= min);
            if too_early && !enough_tasks {
                return Ok(());
            }

            let previous = (state.last_updated, state.tasks_completed);
            defs::TASKS_COMPLETED_PER_SHARD_INFO_UPDATE
                .with(metrics)
                .record(state.tasks_completed as i64);
            defs::TIME_BETWEEN_SHARD_INFO_UPDATES
                .with(metrics)
                .record(sub(now, state.last_updated));
            state.last_updated = now;
            state.tasks_completed = 0;
            (state.info.clone(), state.info.range_id, previous)
        };
        self.trim(&mut info);
        defs::SHARD_INFO_SIZE
            .with(metrics)
            .record(info.encoded_len() as i64);
        for (id, queue) in &info.queue_states {
            if let Some(category) = self.services.categories.get(*id) {
                let size = queue.encoded_len() as i64;
                let tags = [tags::task_category(category.name)];
                defs::QUEUE_STATE_SIZE
                    .with(metrics)
                    .record_with(size, &tags);
                defs::QUEUE_STATE_SIZE_TOTAL
                    .with(metrics)
                    .record_with(size, &tags);
            }
        }

        // If the caller goes away here, the next update comes later. Nothing is lost.
        let _permit = self.acquire_io().await?;
        let write = self
            .services
            .shard_manager
            .update_shard(&mut info, range_id);
        if let Err(error) = self.shard_io(write).await {
            {
                let mut state = self.state();
                (state.last_updated, state.tasks_completed) = previous;
            }
            self.handle_write_error(range_id, &error).await;
            return Err(error.into());
        }
        Ok(())
    }

    pub(super) async fn update_reader_state(
        &self,
        reader_id: i64,
        reader: QueueReaderState,
    ) -> Result<()> {
        self.update_info(0, move |info| {
            let queue = info
                .queue_states
                .entry(Category::REPLICATION.id)
                .or_default();
            queue.reader_states.insert(reader_id, reader);
        })
        .await
    }

    pub(super) async fn update_dlq_ack_level(&self, cluster: &str, ack_level: i64) -> Result<()> {
        self.update_info(0, |info| {
            info.replication_dlq_ack_level
                .insert(cluster.to_owned(), ack_level);
        })
        .await?;
        let tags = [
            tags::operation(names::REPLICATION_DLQ_STATS_SCOPE),
            tags::target_cluster(cluster),
            tags::instance(&self.id.to_string()),
        ];
        defs::REPLICATION_DLQ_ACK_LEVEL_GAUGE
            .with(&self.services.metrics)
            .record_with(ack_level as f64, &tags);
        Ok(())
    }

    /// The shards of another cluster that have the workflows of this one.
    fn remote_shards(&self, cluster: &str) -> Vec<i32> {
        let clusters = self.services.clusters.all_cluster_info();
        let count = |name| clusters.get(name).map_or(0, |info| info.shard_count);
        let current = count(self.services.clusters.current_cluster_name());
        map_shard(current, count(cluster), self.id)
    }

    pub(super) fn set_acked(&self, cluster: &str, task_id: i64, time: Time) {
        let shards = self.remote_shards(cluster);
        let mut state = self.state();
        let remote = state.remote_clusters.entry(cluster.to_owned()).or_default();
        for shard in shards {
            remote.acked.insert(shard, (task_id, time));
        }
    }

    pub(super) fn set_reader_acked(&self, reader_id: i64, task_id: i64, time: Time) -> Result<()> {
        let (cluster_id, shard) = cluster_shard_of_reader(reader_id);
        let cluster = self
            .services
            .clusters
            .cluster_name_for_cluster_id(cluster_id)
            .ok_or_else(|| Error::internal(format!("unknown cluster ID: {cluster_id}")))?;
        let mut state = self.state();
        let remote = state.remote_clusters.entry(cluster).or_default();
        remote.acked.insert(shard, (task_id, time));
        Ok(())
    }

    pub(super) fn cluster_status(
        &self,
        names: &[String],
    ) -> (
        HashMap<String, ShardReplicationStatusPerCluster>,
        HashMap<String, HandoverNamespaceInfo>,
    ) {
        let clusters = self.services.clusters.all_cluster_info();
        let state = self.state();
        let status = clusters
            .keys()
            .filter(|name| names.is_empty() || names.contains(name))
            .filter_map(|name| {
                let remote = state.remote_clusters.get(name)?;
                let acked = self.remote_shards(name).into_iter().map(|shard| {
                    // 0 for a shard that acknowledged nothing.
                    remote.acked.get(&shard).copied().unwrap_or((0, EPOCH))
                });
                let (task_id, time) = acked.min_by_key(|(task_id, _)| *task_id)?;
                let time = if crate::time::is_zero(time) {
                    EPOCH
                } else {
                    time
                };
                let status = ShardReplicationStatusPerCluster {
                    acked_task_id: task_id,
                    acked_task_visibility_time: Some(to_proto_timestamp(time)),
                };
                Some((name.clone(), status))
            })
            .collect();
        (status, state.handover.namespaces())
    }

    pub(super) fn update_handover(&self, namespace: &Namespace, deleted: bool) {
        let current = self.services.clusters.current_cluster_name();
        let task_id = {
            let mut state = self.state();
            let task_id = self
                .check_acquired(&state)
                .is_ok()
                .then(|| self.max_replication_task_id(&mut state));
            let notify = state.handover.update(namespace, deleted, current, task_id);
            task_id.filter(|_| notify)
        };
        if let Some(task_id) = task_id {
            self.notify_replication_queue(task_id);
        }
    }

    /// Runs until the shard stops.
    pub(super) async fn monitor_queue_metrics(self: Arc<Self>) {
        loop {
            let interval = jitter(QUEUE_METRICS_INTERVAL, QUEUE_METRICS_JITTER);
            tokio::select! {
                () = self.lifecycle.cancelled() => return,
                () = tokio::time::sleep(interval.to_std()) => {}
            }
            self.emit_queue_metrics().await;
        }
    }

    pub(super) async fn emit_queue_metrics(&self) {
        let metrics = self
            .services
            .metrics
            .with_tags(&[tags::operation(names::SHARD_INFO_SCOPE)]);
        let backlogs = self.emit_lag(&metrics);
        if !self.services.config.emit_immediate_queue_backlog_age.get() {
            return;
        }
        for backlog in backlogs {
            if self.lifecycle.is_cancelled() {
                return;
            }
            if let Some(oldest) = self.oldest_task_time(&backlog).await {
                let age = sub(self.services.time_source.now(), oldest).max(Duration::ZERO);
                defs::SHARD_INFO_IMMEDIATE_QUEUE_BACKLOG_AGE
                    .with(&metrics)
                    .record_with(age, &[tags::task_category(backlog.category.name)]);
            }
        }
    }

    /// Returns the immediate queues that have a backlog.
    fn emit_lag(&self, metrics: &temporal_common::metrics::Handler) -> Vec<Backlog> {
        let info = self.trimmed_info();
        let log = self.services.config.emit_shard_lag_log.get();
        let warn = |category: Category, ack: Key| {
            tracing::warn!(
                shard_id = self.id,
                category = category.name,
                ack_level = ?ack,
                "Shard queue lag exceeds warn threshold."
            );
        };
        let mut backlogs = Vec::new();
        for (id, queue) in &info.queue_states {
            let Some(category) = self.services.categories.get(*id) else {
                continue;
            };
            let Some(min) = min_task_key(queue) else {
                continue;
            };
            let max = self.high_watermark(&mut self.state(), category);
            let tags = [tags::task_category(category.name)];
            match category.category_type {
                CategoryType::Immediate => {
                    let lag = max.task_id - min.task_id;
                    if log && lag > WARN_IMMEDIATE_LAG {
                        warn(category, min);
                    }
                    defs::SHARD_INFO_IMMEDIATE_QUEUE_LAG_HISTOGRAM
                        .with(metrics)
                        .record_with(lag, &tags);
                    if lag > 0 {
                        backlogs.push(Backlog { category, min, max });
                    }
                }
                CategoryType::Scheduled => {
                    let lag = sub(max.fire_time, min.fire_time);
                    if log && lag > WARN_SCHEDULED_LAG {
                        warn(category, min);
                    }
                    defs::SHARD_INFO_SCHEDULED_QUEUE_LAG_TIMER
                        .with(metrics)
                        .record_with(lag, &tags);
                }
            }
        }
        backlogs
    }

    /// The keys of immediate tasks have no time, so the task itself has to be read.
    async fn oldest_task_time(&self, backlog: &Backlog) -> Option<Time> {
        let request = GetHistoryTasksRequest {
            shard_id: self.id,
            task_category: backlog.category,
            inclusive_min_task_key: backlog.min,
            exclusive_max_task_key: backlog.max,
            batch_size: 1,
            next_page_token: Vec::new(),
        };
        // A metric is less important than anything else.
        let caller = CallerInfo::system(caller_type::PREEMPTABLE);
        let manager = &self.services.execution_manager;
        let read = scope::with_caller(caller, manager.get_history_tasks(&request));
        let warn = |error: &dyn std::fmt::Display| {
            tracing::warn!(
                shard_id = self.id,
                category = backlog.category.name,
                %error,
                "Failed to read oldest task for backlog age metric"
            );
        };
        let response = match self.shard_io(read).await {
            Ok(response) => response,
            Err(error) => {
                if !error.is_cancelled() {
                    warn(&error);
                }
                return None;
            }
        };
        let blob = &response.tasks.first()?.blob;
        let task = serialization::deserialize(backlog.category, blob)
            .inspect_err(|error| warn(error))
            .ok()?;
        // Without a time the age would be that of the epoch.
        Some(task.visibility_time).filter(|time| *time > EPOCH)
    }
}
