//! One inbound Admin replication stream per mapped shard pair and enabled peer.
use super::{ShardContext, ShardController};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;
use temporal_client::history::{ClusterShardId, encode_cluster_shards};
use temporal_common::shard::{compatible, map_shard, workflow_shard};
use temporal_dynamicconfig::keys;
use temporal_history::error::{Error, Result};
use temporal_proto::temporal::server::api::{
    adminservice::v1::{
        StreamWorkflowReplicationMessagesRequest,
        stream_workflow_replication_messages_request::Attributes::SyncReplicationState as Sync,
        stream_workflow_replication_messages_response::Attributes::Messages,
    },
    enums::v1::{ReplicationFlowControlCommand, TaskPriority},
    replication::v1::{
        ReplicationState, SyncReplicationState, WorkflowReplicationMessages,
        replication_task::Attributes::{
            HistoryTaskAttributes, SyncActivityTaskAttributes,
            SyncVersionedTransitionTaskAttributes, VerifyVersionedTransitionTaskAttributes,
        },
    },
};
use tokio_stream::StreamExt;
use tokio_util::task::AbortOnDropHandle;

#[derive(Clone)]
pub(super) struct Receiver {
    pub clients: Arc<dyn temporal_client::Bean>,
    pub clusters: Arc<temporal_namespace::Metadata>,
    pub config: Arc<temporal_dynamicconfig::Collection>,
    pub shards: i32,
}

impl Receiver {
    pub async fn run(self, controller: Arc<ShardController>) {
        if !self.clusters.is_global_namespace_enabled() {
            return;
        }
        let mut streams = HashMap::new();
        let flag = keys::ENABLE_SEPARATE_REPLICATION_ENABLE_FLAG.get(&self.config);
        loop {
            let mut wanted = HashSet::new();
            for (name, peer) in self.clusters.all_cluster_info() {
                if name == self.clusters.current_cluster_name()
                    || !peer.is_replication_enabled(flag.get())
                {
                    continue;
                }
                let source_count = peer.shard_count;
                if !compatible(self.shards, source_count) {
                    tracing::warn!(%name, source_count, local = self.shards, "incompatible replication shard counts");
                    continue;
                }
                let pairs = controller.shard_ids().into_iter().flat_map(|local| {
                    map_shard(self.shards, source_count, local)
                        .into_iter()
                        .map(move |source| (local, source))
                });
                for (local, source) in pairs {
                    let key = (
                        name.clone(),
                        peer.rpc_address.clone(),
                        peer.initial_failover_version,
                        source_count,
                        local,
                        source,
                    );
                    wanted.insert(key.clone());
                    streams.entry(key).or_insert_with(|| {
                        let receiver = self.clone();
                        let controller = controller.clone();
                        let remote = name.clone();
                        let server = ClusterShardId {
                            cluster_id: peer.initial_failover_version as i32,
                            shard_id: source,
                        };
                        AbortOnDropHandle::new(tokio::spawn(async move {
                            if let Err(error) = receiver
                                .consume(&controller, &remote, server, source_count, local)
                                .await
                            {
                                tracing::warn!(%remote, local, source, %error, "History replication stream stopped before acknowledgement");
                            }
                        }))
                    });
                }
            }
            streams.retain(|key, handle| wanted.contains(key) && !handle.is_finished());
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    }

    async fn consume(
        &self,
        controller: &ShardController,
        remote: &str,
        server: ClusterShardId,
        source_count: i32,
        local: i32,
    ) -> Result<()> {
        let client = ClusterShardId {
            cluster_id: self.clusters.cluster_id() as i32,
            shard_id: local,
        };
        let shard = controller.shard(client.shard_id)?;
        let engine = shard.engine().await?;
        let api = engine
            .workflows()
            .ok_or(Error::NotPorted("replication without workflow engine"))?;
        let admin = self.clients.admin(remote)?;
        let mut call = admin
            .open(encode_cluster_shards(client, server))
            .await
            .map_err(|e| Error::unavailable(e.to_string()))?;
        let mut progress = Progress::default();
        while let Some(message) = call.responses.next().await {
            let message = message.map_err(|e| Error::unavailable(e.to_string()))?;
            let Some(Messages(batch)) = message.attributes else {
                return Err(Error::invalid_argument("missing replication messages"));
            };
            if !shard.is_valid() {
                return Err(Error::unavailable("replication shard closed"));
            }
            let ack = progress.advance(&batch)?;
            for task in batch.replication_tasks {
                if source_count != self.shards {
                    let (namespace, workflow) = match &task.attributes {
                        Some(HistoryTaskAttributes(h)) => (&h.namespace_id, &h.workflow_id),
                        Some(SyncActivityTaskAttributes(a)) => (&a.namespace_id, &a.workflow_id),
                        // The apply and verify paths below require the eventless
                        // standalone activity archetype before touching state.
                        Some(SyncVersionedTransitionTaskAttributes(s)) => {
                            (&s.namespace_id, &s.workflow_id)
                        }
                        Some(VerifyVersionedTransitionTaskAttributes(v)) => {
                            (&v.namespace_id, &v.workflow_id)
                        }
                        _ => return Err(Error::NotPorted("unsupported mapped task")),
                    };
                    if workflow_shard(namespace, workflow, source_count) != server.shard_id {
                        return Err(Error::invalid_argument("wrong replication source shard"));
                    }
                }
                if let Some(VerifyVersionedTransitionTaskAttributes(verify)) = task.attributes {
                    if workflow_shard(&verify.namespace_id, &verify.workflow_id, self.shards)
                        != client.shard_id
                    {
                        return Err(Error::invalid_argument(
                            "verification belongs to another shard",
                        ));
                    }
                    let transition = task
                        .versioned_transition
                        .ok_or_else(|| Error::invalid_argument("missing verified transition"))?;
                    Box::pin(api.verify_standalone_transition(
                        remote,
                        admin.as_ref(),
                        client.cluster_id,
                        verify,
                        transition,
                    ))
                    .await?;
                    continue;
                }
                if let Some(SyncVersionedTransitionTaskAttributes(sync)) = task.attributes {
                    if workflow_shard(&sync.namespace_id, &sync.workflow_id, self.shards)
                        != client.shard_id
                    {
                        return Err(Error::invalid_argument(
                            "replicated component belongs to another shard",
                        ));
                    }
                    Box::pin(api.apply_standalone_snapshot(
                        remote,
                        sync,
                        Some((admin.as_ref(), client.cluster_id)),
                    ))
                    .await?;
                    continue;
                }
                if let Some(SyncActivityTaskAttributes(activity)) = task.attributes {
                    if workflow_shard(&activity.namespace_id, &activity.workflow_id, self.shards)
                        != client.shard_id
                    {
                        return Err(Error::invalid_argument(
                            "replicated activity belongs to another shard",
                        ));
                    }
                    Box::pin(api.apply_stream_activity(activity)).await?;
                    continue;
                }
                let Some(HistoryTaskAttributes(history)) = task.attributes else {
                    return Err(Error::NotPorted("non-history replication task"));
                };
                if workflow_shard(&history.namespace_id, &history.workflow_id, self.shards)
                    != client.shard_id
                {
                    return Err(Error::invalid_argument(
                        "replicated workflow belongs to another shard",
                    ));
                }
                tracing::debug!(task_id = task.source_task_id, "applying stream history");
                Box::pin(api.apply_stream_history(remote, admin.as_ref(), history)).await?;
                tracing::debug!(task_id = task.source_task_id, "applied stream history");
            }
            // Do not advertise a watermark until every write in its batch has committed.
            if let Some(state) = ack {
                let request = StreamWorkflowReplicationMessagesRequest {
                    attributes: Some(Sync(state)),
                };
                call.requests
                    .send(request)
                    .await
                    .map_err(|_| Error::unavailable("replication stream closed"))?;
            }
        }
        Ok(())
    }
}

#[derive(Default)]
struct Progress {
    high: Option<ReplicationState>,
    low: Option<ReplicationState>,
    tiered: Option<bool>,
}

impl Progress {
    fn advance(
        &mut self,
        batch: &WorkflowReplicationMessages,
    ) -> Result<Option<SyncReplicationState>> {
        if !batch.isolated_namespace_id.is_empty() || batch.retire_isolated_lane {
            return Err(Error::NotPorted("isolated replication lanes"));
        }
        let priority = TaskPriority::try_from(batch.priority)
            .map_err(|_| Error::NotPorted("unknown replication priority"))?;
        let tiered = priority != TaskPriority::Unspecified;
        if *self.tiered.get_or_insert(tiered) != tiered {
            return Err(Error::invalid_argument("replication stream changed modes"));
        }
        let slot = if priority == TaskPriority::Low {
            &mut self.low
        } else {
            &mut self.high
        };
        let end = batch.exclusive_high_watermark;
        if end < 0
            || slot
                .as_ref()
                .is_some_and(|s| end < s.inclusive_low_watermark)
            || batch
                .replication_tasks
                .iter()
                .any(|t| t.source_task_id >= end || (tiered && t.priority != batch.priority))
        {
            return Err(Error::invalid_argument(
                "invalid replication watermark or priority",
            ));
        }
        *slot = Some(ReplicationState {
            inclusive_low_watermark: end,
            inclusive_low_watermark_time: batch.exclusive_high_watermark_time,
            flow_control_command: ReplicationFlowControlCommand::Resume as i32,
        });
        let Some(high) = self.high.as_ref() else {
            return Ok(None);
        };
        let minimum = if tiered {
            let Some(low) = self.low.as_ref() else {
                return Ok(None);
            };
            if low.inclusive_low_watermark < high.inclusive_low_watermark {
                low
            } else {
                high
            }
        } else {
            high
        };
        Ok(Some(SyncReplicationState {
            inclusive_low_watermark: minimum.inclusive_low_watermark,
            inclusive_low_watermark_time: minimum.inclusive_low_watermark_time,
            high_priority_state: if tiered { self.high } else { None },
            low_priority_state: self.low,
            ..Default::default()
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use temporal_proto::temporal::server::api::replication::v1::ReplicationTask;

    fn batch(priority: TaskPriority, end: i64) -> WorkflowReplicationMessages {
        WorkflowReplicationMessages {
            priority: priority as i32,
            exclusive_high_watermark: end,
            ..Default::default()
        }
    }

    #[test]
    fn tiered_ack_waits_for_both_and_tracks_slower_lane() {
        let mut progress = Progress::default();
        assert!(
            progress
                .advance(&batch(TaskPriority::High, 10))
                .unwrap()
                .is_none()
        );
        let ack = progress
            .advance(&batch(TaskPriority::Low, 5))
            .unwrap()
            .unwrap();
        assert_eq!(ack.inclusive_low_watermark, 5);
        assert_eq!(ack.high_priority_state.unwrap().inclusive_low_watermark, 10);
        assert_eq!(ack.low_priority_state.unwrap().inclusive_low_watermark, 5);
        assert_eq!(
            progress
                .advance(&batch(TaskPriority::Low, 12))
                .unwrap()
                .unwrap()
                .inclusive_low_watermark,
            10
        );
        assert!(progress.advance(&batch(TaskPriority::Low, 11)).is_err());
        assert!(
            progress
                .advance(&batch(TaskPriority::Unspecified, 20))
                .is_err()
        );
    }

    #[test]
    fn untyped_stream_accepts_prioritized_tasks_below_exclusive_end() {
        let mut progress = Progress::default();
        let mut frame = batch(TaskPriority::Unspecified, 8);
        frame.replication_tasks.push(ReplicationTask {
            priority: TaskPriority::High as i32,
            source_task_id: 7,
            ..Default::default()
        });
        let ack = progress.advance(&frame).unwrap().unwrap();
        assert_eq!(ack.inclusive_low_watermark, 8);
        assert!(ack.high_priority_state.is_none());
        frame.replication_tasks[0].source_task_id = 8;
        assert!(progress.advance(&frame).is_err());
        frame.priority = TaskPriority::Low as i32;
        frame.exclusive_high_watermark = 9;
        assert!(Progress::default().advance(&frame).is_err());
    }
}
