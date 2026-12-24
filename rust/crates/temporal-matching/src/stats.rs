//! Adds up the statistics of task queues. Port of `common/taskqueue/stats.go`.

use std::collections::{BTreeMap, HashSet};

use temporal_proto::temporal::api::taskqueue::v1::{PollerInfo, TaskQueueStats};

/// Adds counts and rates, and keeps the higher age.
pub fn merge_stats(into: &mut TaskQueueStats, from: &TaskQueueStats) {
    into.approximate_backlog_count += from.approximate_backlog_count;
    let age = |stats: &TaskQueueStats| {
        let age = stats.approximate_backlog_age.unwrap_or_default();
        (age.seconds, age.nanos)
    };
    let (seconds, nanos) = age(into).max(age(from));
    into.approximate_backlog_age = Some(prost_types::Duration { seconds, nanos });
    into.tasks_add_rate += from.tasks_add_rate;
    into.tasks_dispatch_rate += from.tasks_dispatch_rate;
    into.rate_limiting_active |= from.rate_limiting_active;
}

/// The statistics of all priorities together.
pub fn aggregate_stats(stats: &BTreeMap<i32, TaskQueueStats>) -> TaskQueueStats {
    let mut result = TaskQueueStats {
        approximate_backlog_age: Some(prost_types::Duration::default()),
        ..Default::default()
    };
    for stats in stats.values() {
        merge_stats(&mut result, stats);
    }
    result
}

/// Keeps the first poller of each identity.
pub fn dedup_pollers(mut pollers: Vec<PollerInfo>) -> Vec<PollerInfo> {
    let mut seen = HashSet::new();
    pollers.retain(|poller| seen.insert(poller.identity.clone()));
    pollers
}

/// Split one priority as in Go's splitTaskQueueStatsByRampPercentage.
/// Each deployment must see even a fractional task, so round both shares up.
pub fn split_stats(input: &TaskQueueStats, percent: f32) -> (TaskQueueStats, TaskQueueStats) {
    let share = |pct: f32, add, dispatch| {
        let count = (input.approximate_backlog_count as f64 * f64::from(pct) / 100.0).ceil();
        let age = input.approximate_backlog_age.unwrap_or_default();
        TaskQueueStats {
            approximate_backlog_count: (count as i64).max(0),
            approximate_backlog_age: Some(if count > 0.0 { age } else { Default::default() }),
            tasks_add_rate: add,
            tasks_dispatch_rate: dispatch,
            rate_limiting_active: input.rate_limiting_active,
        }
    };
    let add = input.tasks_add_rate * percent / 100.0;
    let dispatch = input.tasks_dispatch_rate * percent / 100.0;
    (
        share(
            100.0 - percent,
            input.tasks_add_rate - add,
            input.tasks_dispatch_rate - dispatch,
        ),
        share(percent, add, dispatch),
    )
}

fn subtract(into: &mut TaskQueueStats, share: &TaskQueueStats) {
    into.approximate_backlog_count =
        (into.approximate_backlog_count - share.approximate_backlog_count).max(0);
    into.tasks_add_rate = (into.tasks_add_rate - share.tasks_add_rate).max(0.0);
    into.tasks_dispatch_rate = (into.tasks_dispatch_rate - share.tasks_dispatch_rate).max(0.0);
    if into.approximate_backlog_count == 0 {
        into.approximate_backlog_age = Some(Default::default());
    }
}

/// Attribute the default queue's backlog before aggregating DescribeTaskQueuePartition stats.
/// A ramp to unversioned leaves its share on the default queue.
pub fn adjusted_stats(
    key: &crate::queue_key::QueueKey,
    mut physical: BTreeMap<i32, TaskQueueStats>,
    unversioned: &BTreeMap<i32, TaskQueueStats>,
    info: &temporal_worker_versioning::deployment_data::VersioningInfo,
) -> BTreeMap<i32, TaskQueueStats> {
    for stats in physical.values_mut() {
        stats.approximate_backlog_age.get_or_insert_default();
    }
    if !key.partition.supports_versioning() {
        return physical;
    }
    let version = key.version.to_deployment_version();
    let ramping = info.is_ramping && info.ramp_percentage > 0.0;
    for (&priority, input) in unversioned {
        let (current, ramp) = if ramping {
            split_stats(input, info.ramp_percentage)
        } else {
            (input.clone(), TaskQueueStats::default())
        };
        if version.is_none() {
            if let Some(stats) = physical.get_mut(&priority) {
                if info.current.is_some() {
                    subtract(stats, &current);
                }
                if ramping && info.ramping.is_some() {
                    subtract(stats, &ramp);
                }
            }
        } else if version == info.current {
            merge_stats(physical.entry(priority).or_default(), &current);
        } else if ramping && version == info.ramping {
            merge_stats(physical.entry(priority).or_default(), &ramp);
        }
    }
    physical
}

#[cfg(test)]
mod tests {
    use super::*;

    fn stats(count: i64, seconds: i64, add: f32, dispatch: f32) -> TaskQueueStats {
        TaskQueueStats {
            approximate_backlog_count: count,
            approximate_backlog_age: Some(prost_types::Duration { seconds, nanos: 0 }),
            tasks_add_rate: add,
            tasks_dispatch_rate: dispatch,
            ..Default::default()
        }
    }

    #[test]
    fn merges() {
        let mut into = stats(10, 100, 5.0, 3.0);
        merge_stats(&mut into, &stats(20, 50, 2.0, 1.0));
        assert_eq!(into, stats(30, 100, 7.0, 4.0));

        let limited = TaskQueueStats {
            rate_limiting_active: true,
            ..Default::default()
        };
        let all = BTreeMap::from([(1, into), (3, limited)]);
        let want = TaskQueueStats {
            rate_limiting_active: true,
            ..stats(30, 100, 7.0, 4.0)
        };
        assert_eq!(aggregate_stats(&all), want);
        assert_eq!(aggregate_stats(&BTreeMap::new()), stats(0, 0, 0.0, 0.0));
    }

    #[test]
    fn attributes_each_priority_and_keeps_unversioned_ramp() {
        use crate::queue_key::{QueueKey, QueueVersion};
        use temporal_common::tqid::TaskQueueFamily;
        use temporal_proto::temporal::api::enums::v1::TaskQueueType;
        use temporal_worker_versioning::deployment_data::VersioningInfo;

        let queue = TaskQueueFamily::unchecked("ns", "q").task_queue(TaskQueueType::Workflow);
        let current = QueueVersion::deployment("service", "one");
        let mut info = VersioningInfo::new(None);
        info.current = current.to_deployment_version();
        info.is_ramping = true;
        info.ramp_percentage = 50.0;
        let source = BTreeMap::from([(1, stats(1, 7, 4.0, 2.0)), (2, stats(3, 9, 6.0, 4.0))]);
        let key = QueueKey::new(queue.root_partition(), current);
        let pinned = BTreeMap::from([(1, stats(2, 12, 1.0, 1.0))]);
        let result = adjusted_stats(&key, pinned, &source, &info);
        assert_eq!(result[&1], stats(3, 12, 3.0, 2.0));
        assert_eq!(result[&2], stats(2, 9, 3.0, 2.0));
        let default = QueueKey::unversioned(queue.root_partition());
        let remaining = adjusted_stats(&default, source.clone(), &source, &info);
        assert_eq!(remaining[&1], stats(0, 0, 2.0, 1.0));
        assert_eq!(remaining[&2], stats(1, 9, 3.0, 2.0));
        info.ramping = QueueVersion::deployment("service", "two").to_deployment_version();
        let remaining = adjusted_stats(&default, source.clone(), &source, &info);
        assert_eq!(aggregate_stats(&remaining), stats(0, 0, 0.0, 0.0));
        let sticky = QueueKey::unversioned(queue.sticky_partition("sticky"));
        assert_eq!(
            adjusted_stats(&sticky, source.clone(), &source, &info),
            source
        );
    }

    #[test]
    fn deduplicates_pollers() {
        let poller = |identity: &str, rate| PollerInfo {
            identity: identity.to_owned(),
            rate_per_second: rate,
            ..Default::default()
        };
        let pollers = vec![poller("a", 1.0), poller("b", 2.0), poller("a", 3.0)];
        let want = vec![poller("a", 1.0), poller("b", 2.0)];
        assert_eq!(dedup_pollers(pollers), want);
    }
}
