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
