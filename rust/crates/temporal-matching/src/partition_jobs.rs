//! What a loaded partition does in the background besides its queues: it tells sticky queues about
//! its backlog, and records the backlog of each version.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::Arc;

use temporal_common::backoff::jitter;
use temporal_common::go::Duration;
use temporal_common::metrics::{defs, tags};
use temporal_common::tqid::PartitionKind;
use temporal_proto::temporal::api::enums::v1::{TaskQueueKind, TaskQueueType};
use temporal_proto::temporal::api::taskqueue::v1::TaskQueueStats;
use temporal_proto::temporal::server::api::taskqueue::v1::EphemeralData;
use temporal_worker_versioning::version;

use crate::clock::TimeSource;
use crate::engine::{Engine, Manager};
use crate::error::Result;
use crate::matcher::RemotePriorityBacklog;
use crate::partition_engine::ManagedPartition;
use crate::physical_queue::{PartitionStats, PhysicalQueue};
use crate::queue_key::QueueVersion;

fn age_nanos(stats: &TaskQueueStats) -> i64 {
    let age = stats.approximate_backlog_age.unwrap_or_default();
    age.seconds
        .saturating_mul(1_000_000_000)
        .saturating_add(age.nanos.into())
}

/// The priorities whose backlog is older than `negligible_age`, one bit for each.
fn backlog_levels(stats: &BTreeMap<i32, TaskQueueStats>, negligible_age: Duration) -> i64 {
    let old = stats
        .iter()
        .filter(|(priority, stats)| {
            (0..64).contains(*priority) && age_nanos(stats) > negligible_age.as_nanos()
        })
        .map(|(priority, _)| 1_i64 << priority);
    old.fold(0, |levels, level| levels | level)
}

/// The backlogs of all partitions, by the version of their queue.
fn remote_backlogs(data: &EphemeralData) -> HashMap<QueueVersion, HashSet<RemotePriorityBacklog>> {
    let mut all = HashMap::<_, HashSet<_>>::new();
    for partition in &data.partition {
        for of_version in &partition.version {
            let version = of_version.version.as_ref();
            let version = version.map_or_else(QueueVersion::default, |v| {
                QueueVersion::deployment(&v.deployment_name, &v.build_id)
            });
            let levels = of_version.backlog_priority_levels;
            let backlogs = (0..64_i32)
                .filter(|priority| (levels >> priority) & 1 != 0)
                .map(|priority| RemotePriorityBacklog {
                    partition: partition.partition,
                    priority,
                });
            all.entry(version).or_default().extend(backlogs);
        }
    }
    all
}

/// Waits for about `interval` and returns true, or for a minute if it is zero, which disables a job.
async fn next_round(time: &dyn TimeSource, interval: Duration) -> bool {
    if interval.is_zero() {
        time.sleep(Duration::MINUTE).await;
        return false;
    }
    time.sleep(jitter(interval, 0.05)).await;
    true
}

/// A version, as in the response of DescribeTaskQueuePartition, and a priority.
type Series = (String, i32);

impl Manager {
    /// The jobs end when the partition is unloaded.
    pub(crate) fn start_jobs(self: &Arc<Self>, engine: &Engine) {
        let partition = &self.partition;
        let time = engine.services.queues.time.clone();
        if matches!(partition.partition_kind(), PartitionKind::Sticky(_)) {
            let this = self.clone();
            self.start_job(engine, async move { this.follow_remote_backlogs().await });
        }
        if partition.kind() == TaskQueueKind::Normal
            && partition.task_type() == TaskQueueType::Workflow as i32
        {
            let (this, time) = (self.clone(), time.clone());
            let job = async move { this.report_backlog_levels(&*time).await };
            self.start_job(engine, job);
        }
        let this = self.clone();
        let stop = self.closed.clone();
        engine.stopping.spawn(async move {
            // Only this job writes the gauges, so none can be left behind by another one.
            let mut recorded = BTreeSet::new();
            let job = this.record_logical_backlog(&*time, &mut recorded);
            stop.run_until_cancelled(job).await;
            this.clear_logical_backlog(&recorded);
        });
    }

    fn start_job(&self, engine: &Engine, job: impl Future<Output = ()> + Send + 'static) {
        let stop = self.closed.clone();
        engine.stopping.spawn(async move {
            stop.run_until_cancelled(job).await;
        });
    }

    /// A sticky queue forwards polls to the partitions with a backlog of higher priority than its
    /// own tasks.
    async fn follow_remote_backlogs(&self) {
        let mut data = self.user_data.watch_ephemeral_data();
        if self.initialized().await.is_err() {
            return;
        }
        loop {
            let current = data.borrow_and_update().clone();
            if let Some(data) = current.as_ref().and_then(|current| current.data.as_ref()) {
                let mut backlogs = remote_backlogs(data);
                for queue in self.all_queues() {
                    let of_version = backlogs.remove(&queue.key().version).unwrap_or_default();
                    queue.update_remote_priority_backlogs(of_version);
                }
            }
            if data.changed().await.is_err() {
                return;
            }
        }
    }

    async fn report_backlog_levels(&self, time: &dyn TimeSource) {
        if self.initialized().await.is_err() {
            return;
        }
        let mut reported = HashMap::new();
        loop {
            if !next_round(time, self.config.ephemeral_data_update_interval()).await {
                continue;
            }
            let levels = self.backlog_levels();
            if levels != reported {
                self.user_data.set_backlog_priorities(levels.clone());
                reported = levels;
            }
        }
    }

    /// Only of worker deployments and the unversioned queue, and only if there is a backlog.
    fn backlog_levels(&self) -> HashMap<QueueVersion, i64> {
        let negligible_age = self.config.backlog_negligible_age();
        self.all_queues()
            .into_iter()
            .filter(|queue| {
                let version = &queue.key().version;
                match version {
                    QueueVersion::Unversioned => true,
                    QueueVersion::Deployment { .. } => version.is_versioned(),
                    _ => false,
                }
            })
            .map(|queue| {
                let levels = backlog_levels(&queue.stats_by_priority(false), negligible_age);
                (queue.key().version.clone(), levels)
            })
            .filter(|(_, levels)| *levels != 0)
            .collect()
    }

    async fn record_logical_backlog(&self, time: &dyn TimeSource, recorded: &mut BTreeSet<Series>) {
        if self.initialized().await.is_err() {
            return;
        }
        loop {
            if !next_round(time, self.config.backlog_metrics_emit_interval()).await {
                continue;
            }
            let config = &self.config;
            if !config.breakdown_metrics_by_task_queue() || !config.breakdown_metrics_by_partition()
            {
                continue;
            }
            // Fails only if the partition is closed.
            let Ok(all) = self.logical_backlog() else {
                continue;
            };
            for ((version, priority), stats) in &all {
                self.set_logical_backlog(
                    version,
                    *priority,
                    stats.approximate_backlog_count as f64,
                    age_nanos(stats) as f64 / 1e9,
                );
            }
            let current: BTreeSet<_> = all.into_keys().collect();
            self.clear_logical_backlog(recorded.difference(&current));
            *recorded = current;
        }
    }

    /// The backlog as in DescribeTaskQueue: the current and the ramping version have their share of
    /// the unversioned queue.
    fn logical_backlog(&self) -> Result<BTreeMap<Series, TaskQueueStats>> {
        let shares = PartitionStats::capture(self.queue())?;
        let mut all = BTreeMap::new();
        for queue in self.all_queues() {
            let version = &queue.key().version;
            // Would overwrite the unversioned queue, which has the tasks of version sets.
            if version.described() != *version {
                continue;
            }
            let key = version.describe_key();
            // Otherwise all versions have the same tag, and would overwrite each other.
            if !key.is_empty() && !self.config.breakdown_metrics_by_build_id() {
                continue;
            }
            let info = queue.describe(Some(&shares), false, false);
            for (priority, stats) in info.task_queue_stats_by_priority_key {
                all.insert((key.clone(), priority), stats);
            }
        }
        Ok(all)
    }

    fn clear_logical_backlog<'a>(&self, all: impl IntoIterator<Item = &'a Series>) {
        for (version, priority) in all {
            self.set_logical_backlog(version, *priority, 0.0, 0.0);
        }
    }

    fn set_logical_backlog(&self, version: &str, priority: i32, count: f64, age_seconds: f64) {
        let by_build_id = self.config.breakdown_metrics_by_build_id();
        let (deployment, build_id) = version.split_once(version::DELIMITER).unwrap_or_default();
        let tags = [
            tags::worker_version(version, by_build_id),
            tags::worker_deployment_name(deployment, by_build_id),
            tags::worker_deployment_build_id(build_id, by_build_id),
            tags::matching_task_priority(priority),
        ];
        defs::APPROXIMATE_BACKLOG_COUNT
            .with(&self.metrics)
            .record_with(count, &tags);
        defs::APPROXIMATE_BACKLOG_AGE_SECONDS
            .with(&self.metrics)
            .record_with(age_seconds, &tags);
    }

    /// The unversioned queue and the loaded queues of versions.
    fn all_queues(&self) -> Vec<Arc<PhysicalQueue>> {
        let mut all = vec![self.queue().clone()];
        all.extend(self.versioned_queues());
        all
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use temporal_proto::temporal::server::api::deployment::v1::WorkerDeploymentVersion;
    use temporal_proto::temporal::server::api::taskqueue::v1::ephemeral_data::{
        ByPartition, ByVersion,
    };

    fn aged(seconds: i64) -> TaskQueueStats {
        TaskQueueStats {
            approximate_backlog_age: Some(prost_types::Duration { seconds, nanos: 0 }),
            ..Default::default()
        }
    }

    #[test]
    fn levels_of_old_backlogs() {
        let stats = [(1, aged(6)), (2, aged(5)), (3, aged(60)), (64, aged(60))].into();
        assert_eq!(backlog_levels(&stats, Duration::from_secs(5)), 0b1010);
        let none = [(3, TaskQueueStats::default())].into();
        assert_eq!(backlog_levels(&none, Duration::ZERO), 0);
    }

    #[test]
    fn backlogs_by_version() {
        let version = |name: &str, build_id: &str| WorkerDeploymentVersion {
            deployment_name: name.into(),
            build_id: build_id.into(),
        };
        let partition = |partition, version, backlog_priority_levels| ByPartition {
            partition,
            version: vec![ByVersion {
                version,
                backlog_priority_levels,
            }],
        };
        let data = EphemeralData {
            partition: vec![
                partition(0, None, 0b1010),
                partition(2, None, 0b10),
                partition(1, Some(version("d", "b")), i64::MIN),
            ],
            ..Default::default()
        };
        let backlog = |partition, priority| RemotePriorityBacklog {
            partition,
            priority,
        };
        let want = HashMap::from([
            (
                QueueVersion::Unversioned,
                HashSet::from([backlog(0, 1), backlog(0, 3), backlog(2, 1)]),
            ),
            (
                QueueVersion::deployment("d", "b"),
                HashSet::from([backlog(1, 63)]),
            ),
        ]);
        assert_eq!(remote_backlogs(&data), want);
    }
}
