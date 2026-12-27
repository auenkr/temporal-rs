use super::replication::{HistoryReader, checkpoint, end};
use super::*;
use crate::queues::{Iterator as TaskIterator, Range, ShardTaskSource};
use crate::shard::replication_reader_id;
use crate::tasks::{Category, Key, Task, TaskKind};
use crate::time::{time_value, to_proto_timestamp};
use futures_util::stream::{FuturesUnordered, StreamExt};
use temporal_dynamicconfig::keys::{
    REPLICATOR_MAX_SKIP_TASK_COUNT, REPLICATOR_PROCESSOR_MAX_POLL_INTERVAL,
    REPLICATOR_PROCESSOR_MAX_POLL_INTERVAL_JITTER_COEFFICIENT, REPLICATOR_TASK_BATCH_SIZE,
};
use temporal_proto::temporal::server::api::replication::v1::{
    ReplicationMessages, ReplicationTask, ReplicationToken, SyncShardStatus,
};

impl HistoryHandler {
    pub(super) async fn replication_poll(
        &self,
        input: GetReplicationMessagesRequest,
    ) -> std::result::Result<GetReplicationMessagesResponse, Status> {
        if !self
            .controller
            .services()
            .clusters
            .is_global_namespace_enabled()
        {
            return Err(Status::unavailable(
                "The cluster has global namespace disabled. The operation is not supported.",
            ));
        }
        let cluster = &input.cluster_name;
        let mut pending = FuturesUnordered::new();
        for token in input.tokens {
            pending.push(async move {
                (
                    token.shard_id,
                    self.poll_replication_shard(cluster, token).await,
                )
            });
        }
        let mut response = GetReplicationMessagesResponse::default();
        while let Some((id, result)) = pending.next().await {
            match result {
                Ok(messages) => {
                    response.shard_messages.insert(id, messages);
                }
                Err(error) => {
                    tracing::warn!(%error, shard_id = id, "replication poll omitted shard")
                }
            }
        }
        Ok(response)
    }

    async fn poll_replication_shard(
        &self,
        cluster: &str,
        token: ReplicationToken,
    ) -> Result<ReplicationMessages> {
        let shard = self.controller.shard(token.shard_id)?;
        let engine = shard.engine().await?;
        let services = shard.services();
        let clusters = services.clusters.all_cluster_info();
        let peer = clusters
            .get(cluster)
            .ok_or_else(|| Error::internal("missing polling cluster"))?;
        let ack = token.last_processed_message_id;
        if ack != -1 {
            let reader = replication_reader_id(peer.initial_failover_version, token.shard_id);
            if let Err(error) = shard
                .update_replication_queue_reader_state(reader, checkpoint(ack.wrapping_add(1)))
                .await
            {
                tracing::error!(%error, reader, "replication poll checkpoint failed");
            }
            shard.update_remote_cluster_info(
                cluster,
                ack,
                time_value(token.last_processed_visibility_time.as_ref()),
            );
        }
        let interval = REPLICATOR_PROCESSOR_MAX_POLL_INTERVAL
            .get(&self.dynamic_config)
            .get();
        let coefficient = REPLICATOR_PROCESSOR_MAX_POLL_INTERVAL_JITTER_COEFFICIENT
            .get(&self.dynamic_config)
            .get();
        let now = services.time_source.now();
        let refresh =
            crate::time::add(now, temporal_common::backoff::jitter(interval, coefficient));
        let high = engine.replication_poll_end(end(shard.as_ref()), now, refresh);
        if token.last_retrieved_message_id >= high {
            return Err(Error::unavailable("replication cursor ahead of shard"));
        }
        let mut last = high - 1;
        let mut tasks = Vec::new();
        let start = token.last_retrieved_message_id + 1;
        if start < high {
            let batch = REPLICATOR_TASK_BATCH_SIZE.get(&self.dynamic_config).get();
            let max_skip = REPLICATOR_MAX_SKIP_TASK_COUNT
                .get(&self.dynamic_config)
                .get();
            let source = ShardTaskSource {
                shard: shard.clone(),
                category: Category::REPLICATION,
                batch_size: batch.clamp(1, i64::from(i32::MAX)) as i32,
            };
            let range = Range::new(Key::immediate(start), Key::immediate(high));
            let mut iter = TaskIterator::new(range);
            let mut skipped = 0;
            while tasks.len() < source.batch_size as usize && skipped <= max_skip {
                let next = async {
                    let Some(task) = iter.next(&source).await? else {
                        return Ok(None);
                    };
                    let id = task.task_id;
                    convert(shard.as_ref(), cluster, task)
                        .await
                        .map(|task| Some((id, task)))
                }
                .await;
                match next {
                    Ok(Some((id, task))) => {
                        last = id;
                        if let Some(task) = task {
                            tasks.push(task);
                        } else {
                            skipped += 1;
                        }
                    }
                    Ok(None) => break,
                    Err(error) if tasks.is_empty() => return Err(error),
                    Err(error) => {
                        tracing::warn!(%error, last, "returning partial replication poll");
                        break;
                    }
                }
            }
        }
        let status_time = tasks.last().map_or_else(
            || Some(to_proto_timestamp(services.time_source.now())),
            |task| task.visibility_time,
        );
        Ok(ReplicationMessages {
            replication_tasks: tasks,
            last_retrieved_message_id: last,
            has_more: last < high - 1,
            sync_shard_status: Some(SyncShardStatus { status_time }),
        })
    }
}

async fn convert(
    shard: &dyn ShardContext,
    cluster: &str,
    task: Task,
) -> Result<Option<ReplicationTask>> {
    let key = task.workflow_key;
    let namespace = match shard.services().namespaces.by_id(&key.namespace_id).await {
        Ok(namespace) => namespace,
        Err(error) if error.code() == tonic::Code::NotFound => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    if !namespace.cluster_names().iter().any(|name| name == cluster) {
        return Ok(None);
    }
    let TaskKind::HistoryReplication(history) = task.kind else {
        return Err(Error::NotPorted("polling non-HistoryV2 replication"));
    };
    HistoryReader { shard }
        .read(key, history, task.task_id, task.visibility_time)
        .await
        .map(Some)
}
