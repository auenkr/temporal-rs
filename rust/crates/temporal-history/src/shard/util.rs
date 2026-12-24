//! Conversions of keys and queue states (`context_util.go`).

use std::collections::BTreeMap;

use temporal_namespace::cluster::ClusterInformation;
use temporal_persistence::tasks::{Category, Key};
use temporal_proto::temporal::server::api::persistence::v1 as pb;

use crate::time::{time_value, to_proto_timestamp};

pub fn from_persistence_task_key(key: &pb::TaskKey) -> Key {
    Key::new(time_value(key.fire_time.as_ref()), key.task_id)
}

pub fn to_persistence_task_key(key: Key) -> pb::TaskKey {
    pb::TaskKey {
        fire_time: Some(to_proto_timestamp(key.fire_time)),
        task_id: key.task_id,
    }
}

/// The reader of the replication queue that serves a shard of another cluster.
pub fn replication_reader_id(cluster_id: i64, shard_id: i32) -> i64 {
    (cluster_id << 32) + i64::from(shard_id)
}

/// The cluster and shard of a reader of the replication queue.
pub fn cluster_shard_of_reader(reader_id: i64) -> (i64, i32) {
    (reader_id >> 32, reader_id as i32)
}

/// The key of the first task that a queue has not finished.
pub(super) fn min_task_key(state: &pb::QueueState) -> Option<Key> {
    let watermark = state.exclusive_reader_high_watermark.as_ref();
    let readers = state.reader_states.values().flat_map(|reader| {
        // Only the first scope: replication readers have one for each priority, and the lag is
        // that of the first.
        let scope = reader.scopes.first().and_then(|scope| scope.range.as_ref());
        let groups = reader.predicate_groups.iter().flat_map(|g| &g.ranges);
        scope
            .into_iter()
            .chain(groups)
            .filter_map(|range| range.inclusive_min.as_ref())
    });
    watermark
        .into_iter()
        .chain(readers)
        .map(from_persistence_task_key)
        .min()
}

/// Removes the state of replication to clusters that are gone or not enabled.
pub(super) fn trim_shard_info(
    info: &mut pb::ShardInfo,
    clusters: &BTreeMap<String, ClusterInformation>,
    separate_replication_flag: bool,
) {
    let Some(state) = info.queue_states.get_mut(&Category::REPLICATION.id) else {
        return;
    };
    state.reader_states.retain(|reader_id, _| {
        let (cluster_id, _) = cluster_shard_of_reader(*reader_id);
        clusters
            .values()
            .find(|cluster| cluster.initial_failover_version == cluster_id)
            .is_some_and(|cluster| cluster.is_replication_enabled(separate_replication_flag))
    });
    if state.reader_states.is_empty() {
        info.queue_states.remove(&Category::REPLICATION.id);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn range(min: i64, max: i64) -> pb::QueueSliceRange {
        pb::QueueSliceRange {
            inclusive_min: Some(to_persistence_task_key(Key::immediate(min))),
            exclusive_max: Some(to_persistence_task_key(Key::immediate(max))),
        }
    }

    fn reader(scopes: &[(i64, i64)], group: &[(i64, i64)]) -> pb::QueueReaderState {
        let ranges: Vec<_> = group.iter().map(|&(min, max)| range(min, max)).collect();
        let groups = (!ranges.is_empty()).then(|| pb::QueueSlicePredicateGroup {
            ranges,
            ..Default::default()
        });
        pb::QueueReaderState {
            scopes: scopes
                .iter()
                .map(|&(min, max)| pb::QueueSliceScope {
                    range: Some(range(min, max)),
                    ..Default::default()
                })
                .collect(),
            predicate_groups: groups.into_iter().collect(),
        }
    }

    fn queue(watermark: i64, readers: Vec<pb::QueueReaderState>) -> pb::QueueState {
        pb::QueueState {
            exclusive_reader_high_watermark: Some(to_persistence_task_key(Key::immediate(
                watermark,
            ))),
            reader_states: (0..).zip(readers).collect(),
            ..Default::default()
        }
    }

    #[test]
    fn min_key_of_a_queue() {
        let cases = [
            // Only the first scope counts.
            (9000, vec![reader(&[(3000, 4000), (4000, 5000)], &[])], 3000),
            (9000, vec![reader(&[(5000, 9000), (3000, 9000)], &[])], 5000),
            // All ranges of groups count.
            (9000, vec![reader(&[], &[(5000, 6000), (2000, 3000)])], 2000),
            (9000, vec![reader(&[(4000, 5000)], &[(1000, 2000)])], 1000),
            (
                9000,
                vec![reader(&[], &[]), reader(&[(3000, 4000)], &[])],
                3000,
            ),
            (500, vec![reader(&[(3000, 4000)], &[])], 500),
        ];
        for (watermark, readers, expected) in cases {
            let state = queue(watermark, readers);
            assert_eq!(min_task_key(&state), Some(Key::immediate(expected)));
        }
        assert_eq!(min_task_key(&pb::QueueState::default()), None);
    }

    #[test]
    fn reader_ids() {
        for (cluster, shard) in [(1, 1), (123_456, 654_321), (i64::from(i32::MAX), i32::MAX)] {
            let id = replication_reader_id(cluster, shard);
            assert_eq!(cluster_shard_of_reader(id), (cluster, shard));
        }
    }

    #[test]
    fn trims_replication_to_other_clusters() {
        let cluster = |id, enabled, replication_enabled| {
            let mut info = ClusterInformation::default();
            info.initial_failover_version = id;
            info.enabled = enabled;
            info.replication_enabled = replication_enabled;
            info
        };
        let clusters = BTreeMap::from([
            ("on".to_owned(), cluster(1, true, true)),
            ("off".to_owned(), cluster(2, false, true)),
            ("separate".to_owned(), cluster(3, true, false)),
        ]);
        let info = |clusters: &[i64]| {
            let readers = clusters
                .iter()
                .map(|id| (replication_reader_id(*id, 1), reader(&[], &[])));
            let replication = pb::QueueState {
                reader_states: readers.collect(),
                ..Default::default()
            };
            pb::ShardInfo {
                queue_states: [
                    (Category::REPLICATION.id, replication),
                    (1, queue(1, vec![])),
                ]
                .into_iter()
                .collect(),
                ..Default::default()
            }
        };
        let trimmed = |before: &[i64], separate| {
            let mut info = info(before);
            trim_shard_info(&mut info, &clusters, separate);
            info
        };
        assert_eq!(trimmed(&[1, 2, 3, 4], false), info(&[1, 3]));
        assert_eq!(trimmed(&[1, 2, 3, 4], true), info(&[1]));
        let none = trimmed(&[2, 4], false);
        assert_eq!(none.queue_states.keys().collect::<Vec<_>>(), [&1]);
    }
}
