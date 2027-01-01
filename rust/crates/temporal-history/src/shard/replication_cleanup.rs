//! Replication task cleanup (Go task_processor_manager.go).

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use temporal_common::backoff::jitter;
use temporal_common::shard::map_shard;
use temporal_namespace::cluster::ClusterInformation;
use temporal_persistence::tasks::{Category, Key};
use temporal_persistence::types::RangeCompleteHistoryTasksRequest;
use temporal_proto::temporal::server::api::persistence::v1 as pb;

use super::{ShardContext, ShardImpl, replication_reader_id};
use crate::error::Result;

// The first unread task is excluded. A missing reader cannot be treated as caught up.
fn boundary(
    current: &str,
    clusters: &BTreeMap<String, ClusterInformation>,
    shard: i32,
    info: &pb::ShardInfo,
    mut high: i64,
) -> Option<i64> {
    let count = clusters.get(current)?.shard_count;
    if !(1..=count).contains(&shard) {
        return None;
    }
    for (name, peer) in clusters {
        if name == current || !peer.enabled {
            continue;
        }
        let target = peer.shard_count;
        if target <= 0 || (count % target != 0 && target % count != 0) {
            return None;
        }
        let queue = info.queue_states.get(&Category::REPLICATION.id)?;
        for id in map_shard(count, target, shard) {
            let reader = replication_reader_id(peer.initial_failover_version, id);
            let state = queue.reader_states.get(&reader)?;
            let range = state.scopes.first()?.range.as_ref()?;
            high = high.min(range.inclusive_min.as_ref()?.task_id);
        }
    }
    Some(high)
}

impl ShardImpl {
    pub(super) async fn monitor_replication_cleanup(self: Arc<Self>) {
        let config = &self.services.config;
        let mut completed = 1;
        loop {
            let interval = jitter(
                config.replication_cleanup_interval.value(self.id),
                config.replication_cleanup_jitter.value(self.id),
            );
            tokio::select! {
                () = self.lifecycle.cancelled() => return,
                () = tokio::time::sleep(interval.to_std().max(Duration::from_millis(1))) => {}
            }
            tokio::select! {
                () = self.lifecycle.cancelled() => return,
                result = tokio::time::timeout(Duration::from_secs(5), self.cleanup_replication(completed)) => {
                    match result {
                        Ok(Ok(next)) => completed = next,
                        Ok(Err(error)) => tracing::warn!(shard_id = self.id, %error, "Replication cleanup failed"),
                        Err(_) => tracing::warn!(shard_id = self.id, "Replication cleanup timed out"),
                    }
                }
            }
        }
    }

    async fn cleanup_replication(&self, completed: i64) -> Result<i64> {
        let metadata = &self.services.clusters;
        let current = metadata.current_cluster_name();
        let clusters = metadata.all_cluster_info();
        let (range, high) = {
            let mut state = self.state();
            self.check_acquired(&state)?;
            let high = self.high_watermark(&mut state, Category::REPLICATION);
            let next = boundary(current, &clusters, self.id, &state.info, high.task_id);
            let Some(next) = next.filter(|id| *id > completed) else {
                return Ok(completed);
            };
            (state.info.range_id, next)
        };

        // Reader updates may still be throttled. Never remove a task needed after restart.
        let load = self
            .services
            .shard_manager
            .get_or_create_shard(self.id, None);
        let durable = self.shard_io(load).await?;
        if durable.range_id != range || durable.owner != self.owner {
            return Ok(completed);
        }
        let clusters = metadata.all_cluster_info();
        let high = if let Some(reader) = self.required_reader() {
            let cursor = durable.queue_states.get(&Category::REPLICATION.id)
                .and_then(|queue| queue.reader_states.get(&reader))
                .and_then(|state| state.scopes.first())
                .and_then(|scope| scope.range.as_ref())
                .and_then(|range| range.inclusive_min.as_ref());
            high.min(cursor.map_or(0, |key| key.task_id))
        } else {
            high
        };
        let next = boundary(current, &clusters, self.id, &durable, high);
        let Some(next) = next.filter(|id| *id > completed) else {
            return Ok(completed);
        };
        {
            let state = self.state();
            self.check_acquired(&state)?;
            if state.info.range_id != range {
                return Ok(completed);
            }
        }
        let request = RangeCompleteHistoryTasksRequest {
            shard_id: self.id,
            task_category: Category::REPLICATION,
            inclusive_min_task_key: Key::MIN,
            exclusive_max_task_key: Key::immediate(next),
            batch_size: 0,
        };
        let manager = &self.services.execution_manager;
        self.shard_io(manager.range_complete_history_tasks(&request))
            .await?;
        Ok(next)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::shard::to_persistence_task_key;

    #[test]
    fn lagging_and_missing_readers_hold_back_cleanup() {
        let cluster = |id, count, enabled| {
            let mut peer = ClusterInformation::default();
            peer.initial_failover_version = id;
            peer.shard_count = count;
            peer.enabled = enabled;
            peer
        };
        let clusters = BTreeMap::from([
            ("local".into(), cluster(1, 2, true)),
            ("large".into(), cluster(2, 4, true)),
            ("small".into(), cluster(3, 1, true)),
            ("disabled".into(), cluster(4, 2, false)),
        ]);
        let mut info = pb::ShardInfo::default();
        let limit = |info: &pb::ShardInfo| boundary("local", &clusters, 2, info, 100);
        assert_eq!(limit(&info), None);
        let set = |info: &mut pb::ShardInfo, cluster, shard, id| {
            let queue = info
                .queue_states
                .entry(Category::REPLICATION.id)
                .or_default();
            let reader = replication_reader_id(cluster, shard);
            queue.reader_states.entry(reader).or_default().scopes = vec![pb::QueueSliceScope {
                range: Some(pb::QueueSliceRange {
                    inclusive_min: Some(to_persistence_task_key(Key::immediate(id))),
                    ..Default::default()
                }),
                ..Default::default()
            }];
        };
        set(&mut info, 2, 2, 120);
        set(&mut info, 3, 1, 90);
        assert_eq!(limit(&info), None);
        set(&mut info, 2, 4, 35);
        assert_eq!(limit(&info), Some(35));
        set(&mut info, 2, 4, 150);
        assert_eq!(limit(&info), Some(90));
        set(&mut info, 3, 1, 110);
        assert_eq!(limit(&info), Some(100));
    }
}
