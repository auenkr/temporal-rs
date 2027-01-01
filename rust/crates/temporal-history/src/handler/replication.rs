//! History replication. A reader position always denotes the first
//! task still needed, while GetReplicationStatus reports the last one applied.
mod lanes;
use super::*;
use crate::queues::{Iterator as TaskIterator, Range, ShardTaskSource};
use crate::shard::{replication_reader_id, to_persistence_task_key};
use crate::tasks::{Category, Key, Task, TaskKind};
use crate::time::{time_value, to_proto_timestamp};
use lanes::Lane;
pub(crate) use lanes::positions;
use std::time::Duration;
use stream_workflow_replication_messages_request::Attributes::SyncReplicationState;
use stream_workflow_replication_messages_response::Attributes::Messages;
use temporal_client::history::decode_cluster_shards;
use temporal_common::cache::{Lru, Options};
use temporal_common::shard::{compatible, verify_shard_mapping, workflow_shard};
use temporal_dynamicconfig::keys::ENABLE_REPLICATION_TASK_TIERED_PROCESSING;
use temporal_persistence::manager::history::ReadHistoryBranchRequest;
use temporal_persistence::manager::xdc_cache::XdcCacheKey;
use temporal_persistence::types::{WorkflowKeyRequest, workflow_archetype_id};
use temporal_persistence::version_history;
use temporal_proto::temporal::server::api::enums::v1::TaskPriority;
use temporal_proto::temporal::server::api::{
    enums::v1::{PredicateType, ReplicationTaskType, TaskType, WorkflowExecutionState},
    persistence::v1 as pb,
    replication::v1::{
        HistoryTaskAttributes, ReplicationTask, ReplicationTaskInfo, WorkflowReplicationMessages,
        replication_task::Attributes,
    },
};
use tonic::{Streaming, codegen::BoxStream};

/// Sent state survives stream replacement, never shard checkpoints. A hit
/// asks the reader to verify or repair, and cannot acknowledge any task.
pub struct ActivityProgress {
    sent: Lru<(i64, crate::tasks::WorkflowKey), Vec<pb::VersionedTransition>>,
}

impl ActivityProgress {
    pub fn new(config: &Arc<temporal_dynamicconfig::Collection>) -> Self {
        use temporal_dynamicconfig::keys;
        let bytes = keys::REPLICATION_PROGRESS_CACHE_MAX_SIZE.get(config).get();
        let ttl = keys::REPLICATION_PROGRESS_CACHE_TTL.get(config).get();
        let options = Options {
            ttl,
            size: |history: &Vec<pb::VersionedTransition>| {
                let bytes: usize = history.iter().map(prost::Message::encoded_len).sum();
                bytes as i64 + 8
            },
            ..Default::default()
        };
        Self {
            sent: Lru::new(bytes.max(0), options),
        }
    }

    fn last_synced(
        &self,
        key: &(i64, crate::tasks::WorkflowKey),
    ) -> Option<pb::VersionedTransition> {
        self.sent.get(key)?.last().copied()
    }

    fn covers(
        &self,
        key: &(i64, crate::tasks::WorkflowKey),
        transition: &pb::VersionedTransition,
    ) -> bool {
        transition.transition_count > 0
            && self.sent.get(key).is_some_and(|history| {
                temporal_chasm::transition_history::check_staleness(&history, transition).is_ok()
            })
    }
}

pub(super) fn end(shard: &dyn ShardContext) -> i64 {
    shard
        .queue_exclusive_high_read_watermark(Category::REPLICATION)
        .task_id
}

fn valid_pair(source: i32, target: i32, server: i32, client: i32) -> bool {
    compatible(source, target)
        && (1..=source).contains(&server)
        && (1..=target).contains(&client)
        && verify_shard_mapping(source, target, server, client).is_ok()
}

impl HistoryHandler {
    pub(super) async fn replication_status(
        &self,
        input: GetReplicationStatusRequest,
    ) -> Result<GetReplicationStatusResponse> {
        let mut shards = Vec::new();
        for id in self.controller.shard_ids() {
            let shard = self.controller.shard(id)?;
            if !shard.is_valid() {
                continue;
            }
            let (remote_clusters, handover_namespaces) =
                shard.replication_status(&input.remote_clusters);
            let engine = shard.engine().await?;
            let now = shard.services().time_source.now();
            let (max_id, max_time) = engine
                .max_replication_task()
                .unwrap_or_else(|| (end(shard.as_ref()) - 1, now));
            shards.push(ShardReplicationStatus {
                shard_id: id,
                max_replication_task_id: max_id,
                shard_local_time: Some(to_proto_timestamp(now)),
                remote_clusters: remote_clusters.into_iter().collect(),
                handover_namespaces: handover_namespaces.into_iter().collect(),
                max_replication_task_visibility_time: Some(to_proto_timestamp(max_time)),
            });
        }
        Ok(GetReplicationStatusResponse { shards })
    }

    pub(super) async fn replication_stream(
        &self,
        request: Request<Streaming<StreamWorkflowReplicationMessagesRequest>>,
    ) -> std::result::Result<Response<BoxStream<StreamWorkflowReplicationMessagesResponse>>, Status>
    {
        let (client, server) = decode_cluster_shards(request.metadata())?;
        let services = self.controller.services();
        let clusters = &services.clusters;
        let remote = clusters
            .cluster_name_for_cluster_id(i64::from(client.cluster_id))
            .ok_or_else(|| Status::invalid_argument("unknown replication peer"))?;
        let flag = temporal_dynamicconfig::keys::ENABLE_SEPARATE_REPLICATION_ENABLE_FLAG
            .get(&self.dynamic_config)
            .get();
        let target_count = clusters
            .all_cluster_info()
            .get(&remote)
            .filter(|peer| peer.is_replication_enabled(flag))
            .map(|peer| peer.shard_count)
            .ok_or_else(|| Status::invalid_argument("invalid replication shard pair"))?;
        if !clusters.is_global_namespace_enabled()
            || i64::from(server.cluster_id) != clusters.cluster_id()
            || client.cluster_id == server.cluster_id
            || !valid_pair(
                services.config.shard_count,
                target_count,
                server.shard_id,
                client.shard_id,
            )
        {
            return Err(Status::invalid_argument("invalid replication shard pair"));
        }
        let shard = self
            .controller
            .shard(server.shard_id)
            .map_err(|e| self.status(e))?;
        shard.engine().await.map_err(|e| self.status(e))?;
        let reader = replication_reader_id(i64::from(client.cluster_id), client.shard_id);
        let tiered = ENABLE_REPLICATION_TASK_TIERED_PROCESSING.get(&self.dynamic_config);
        let required = shard
            .required_readers()
            .filter(|policy| policy.cluster == i64::from(client.cluster_id));
        if let Some(policy) = required
            && (tiered.get() != policy.tiered
                || target_count != policy.target_count
                || !policy.ids.contains(&reader))
        {
            return Err(Status::failed_precondition(
                "required reader mapping or priority mode changed",
            ));
        }
        let positions = match reader_position(shard.as_ref(), reader).map_err(|e| self.status(e))? {
            Some(positions) => positions,
            None if required.is_some() => {
                return Err(Status::failed_precondition(
                    "missing required replication reader",
                ));
            }
            None => [end(shard.as_ref()); 3],
        };
        if let Some(policy) = required {
            let durable = services
                .shard_manager
                .get_or_create_shard(server.shard_id, None)
                .await
                .map_err(|e| self.status(e.into()))?;
            if durable.range_id != shard.range_id() || durable.owner != shard.owner() {
                return Err(Status::unavailable("required reader ownership changed"));
            }
            for &id in &policy.ids {
                let live = reader_position(shard.as_ref(), id)
                    .map_err(|e| self.status(e))?
                    .ok_or_else(|| Status::failed_precondition("missing mapped reader"))?;
                crate::shard::required_cursor(&durable, id, live, policy.tiered).map_err(|error| {
                    tracing::error!(reader = id, %error, "Rejected unsafe replication reconnect");
                    Status::failed_precondition("unsafe required replication checkpoint")
                })?;
            }
            tracing::info!(reader, ?positions, "Required replication stream positions");
        }
        let lanes = if tiered.get() {
            vec![
                Lane::new(TaskPriority::High, positions[1]),
                Lane::new(TaskPriority::Low, positions[2]),
            ]
        } else {
            vec![Lane::new(TaskPriority::Unspecified, positions[0])]
        };
        let sender = Sender {
            progress: self.activity_progress.clone(),
            shard,
            target_count,
            target_shard: client.shard_id,
            remote,
            reader,
            lanes,
            tiered,
            turn: 0,
            activity_bases: Default::default(),
            incoming: request.into_inner(),
            tick: tokio::time::interval(Duration::from_millis(250)),
        };
        let output = futures_util::stream::try_unfold(sender, |mut sender| async move {
            match sender.next().await {
                Ok(frame) => Ok(frame.map(|frame| (frame, sender))),
                Err(error) => {
                    tracing::warn!(%error,reader=sender.reader,"History replication sender stopped");
                    Err(Status::unavailable(error.to_string()))
                }
            }
        });
        Ok(Response::new(Box::pin(output)))
    }
}

fn reader_position(shard: &dyn ShardContext, reader: i64) -> Result<Option<[i64; 3]>> {
    let queue = shard.queue_state(Category::REPLICATION);
    let Some(state) = queue.as_ref().and_then(|q| q.reader_states.get(&reader)) else {
        return Ok(None);
    };
    lanes::positions(state).map(Some)
}

pub(crate) fn checkpoint(id: i64) -> pb::QueueReaderState {
    pb::QueueReaderState {
        scopes: vec![checkpoint_scope(id)],
        ..Default::default()
    }
}

fn checkpoint_scope(id: i64) -> pb::QueueSliceScope {
    pb::QueueSliceScope {
        range: Some(pb::QueueSliceRange {
            inclusive_min: Some(to_persistence_task_key(Key::immediate(id))),
            exclusive_max: Some(to_persistence_task_key(Key::immediate(i64::MAX))),
        }),
        predicate: Some(pb::Predicate {
            predicate_type: PredicateType::Universal as i32,
            attributes: Some(pb::predicate::Attributes::UniversalPredicateAttributes(
                pb::UniversalPredicateAttributes {},
            )),
        }),
    }
}

struct Sender {
    progress: Arc<ActivityProgress>,
    // Frames on this stream are ordered. Like Go's conversion progress, a
    // prior send can supply a mutation base before the reader acknowledges it.
    // Mapped activities can also recover the base from host progress after Verify.
    activity_bases:
        std::collections::VecDeque<(i64, crate::tasks::WorkflowKey, pb::VersionedTransition)>,
    shard: Arc<dyn ShardContext>,
    target_count: i32,
    target_shard: i32,
    remote: String,
    reader: i64,
    lanes: Vec<Lane>,
    tiered: temporal_dynamicconfig::Property<bool, temporal_dynamicconfig::Global>,
    turn: usize,
    incoming: Streaming<StreamWorkflowReplicationMessagesRequest>,
    tick: tokio::time::Interval,
}

impl Sender {
    async fn next(&mut self) -> Result<Option<StreamWorkflowReplicationMessagesResponse>> {
        loop {
            if !self.shard.is_valid() || self.tiered.get() != (self.lanes.len() == 2) {
                return Ok(None);
            }
            tokio::select! {
                message = self.incoming.message() => {
                    let Some(message) = message.map_err(|e| Error::unavailable(e.to_string()))? else {
                        return Ok(None);
                    };
                    self.acknowledge(message).await?;
                }
                _ = self.tick.tick() => {
                    if let Some(frame) = self.read_frame().await? {
                        return Ok(Some(frame));
                    }
                }
            }
        }
    }

    async fn acknowledge(
        &mut self,
        message: StreamWorkflowReplicationMessagesRequest,
    ) -> Result<()> {
        let Some(SyncReplicationState(ack)) = message.attributes else {
            return Err(Error::invalid_argument("missing reader state"));
        };
        let prior = reader_position(self.shard.as_ref(), self.reader)?;
        let update = lanes::validate(&self.lanes, prior, &ack)?;
        let positions = lanes::positions(&update.state)?;
        // Repeated acknowledgements allow the shard to flush throttled updates.
        self.shard
            .update_replication_queue_reader_state(self.reader, update.state)
            .await?;
        self.shard
            .update_remote_reader_info(self.reader, update.remote - 1, update.time)?;
        for (i, lane) in self.lanes.iter_mut().enumerate() {
            lane.acked = positions[i + 1];
            lane.paused = update.paused[i];
            lane.blocked &= lane.paused;
        }
        Ok(())
    }

    async fn read_frame(&mut self) -> Result<Option<StreamWorkflowReplicationMessagesResponse>> {
        let high = end(self.shard.as_ref());
        let Some(index) = (0..self.lanes.len())
            .map(|i| (self.turn + i) % self.lanes.len())
            .find(|&i| {
                let lane = &self.lanes[i];
                !lane.blocked
                    && (lane.cursor != high
                        || lane
                            .last
                            .is_none_or(|t| t.elapsed() >= Duration::from_secs(3)))
            })
        else {
            return Ok(None);
        };
        self.turn = (index + 1) % self.lanes.len();
        let lane = &self.lanes[index];
        let priority = lane.priority;
        let mut cursor = lane.cursor;
        if high < cursor {
            return Err(Error::unavailable("replication queue watermark regressed"));
        }
        let mut tasks = Vec::new();
        if high > cursor {
            let source = ShardTaskSource {
                shard: self.shard.clone(),
                category: Category::REPLICATION,
                batch_size: 1,
            };
            let range = Range::new(Key::immediate(cursor), Key::immediate(high));
            if let Some(task) = TaskIterator::new(range).next(&source).await? {
                let next = task.task_id + 1;
                if lane.accepts(&task.kind) {
                    if lane.paused {
                        self.lanes[index].blocked = true;
                        return Ok(None);
                    }
                    tasks.extend(self.convert(task).await?);
                    if priority != TaskPriority::Unspecified {
                        for task in &mut tasks {
                            task.priority = priority as i32;
                        }
                    }
                }
                cursor = next;
                // Drain backlog without imposing the idle polling delay on each task.
                if next < high {
                    self.tick.reset_immediately();
                }
            } else {
                cursor = high;
            }
        }
        self.lanes[index].cursor = cursor;
        self.lanes[index].last = Some(tokio::time::Instant::now());
        let frame = WorkflowReplicationMessages {
            replication_tasks: tasks,
            priority: priority as i32,
            exclusive_high_watermark: cursor,
            exclusive_high_watermark_time: Some(to_proto_timestamp(
                self.shard.services().time_source.now(),
            )),
            ..Default::default()
        };
        Ok(Some(StreamWorkflowReplicationMessagesResponse {
            attributes: Some(Messages(frame)),
        }))
    }

    async fn convert(&mut self, task: Task) -> Result<Option<ReplicationTask>> {
        let key = &task.workflow_key;
        let services = self.shard.services();
        // Each mapped reader scans the source range, but only the destination
        // that owns this workflow receives its payload.
        if self.target_count != services.config.shard_count {
            if workflow_shard(
                &key.namespace_id,
                &key.workflow_id,
                services.config.shard_count,
            ) != self.shard.shard_id()
            {
                return Err(Error::invalid_argument("wrong replication source shard"));
            }
            if workflow_shard(&key.namespace_id, &key.workflow_id, self.target_count)
                != self.target_shard
            {
                return Ok(None);
            }
        }
        let ns = services.namespaces.by_id(&key.namespace_id).await?;
        if !ns.is_global() || !ns.cluster_names().contains(&self.remote) {
            return Ok(None);
        }
        if let TaskKind::SyncVersionedTransition(ref sync) = task.kind {
            use temporal_proto::temporal::server::api::replication::v1 as rep;
            if self.target_count != services.config.shard_count
                && sync.archetype_id != crate::workflow::mutable_state::standalone::archetype()
            {
                return Err(Error::NotPorted("unsupported mapped transition"));
            }
            if !sync.target_clusters.is_empty() && !sync.target_clusters.contains(&self.remote) {
                return Ok(None);
            }
            if sync.archetype_id == crate::workflow::mutable_state::standalone::archetype() {
                let track = self.target_count != services.config.shard_count
                    && !sync.is_force_replication
                    && sync.first_event_id == 0
                    && sync.next_event_id == 0
                    && sync.new_run_id.is_empty()
                    && sync.last_version_history_item.is_none()
                    && sync
                        .current_version_history
                        .as_ref()
                        .is_none_or(|h| h.items.is_empty());
                let progress_key = (self.reader, key.clone());
                if track
                    && let Some(reference) = sync.versioned_transition
                    && self.progress.covers(&progress_key, &reference)
                {
                    // Go persists the original Sync task if Verify exhausts retries.
                    let raw = crate::tasks::serialization::to_replication(&task)?
                        .ok_or_else(|| Error::internal("missing mapped Verify source task"))?;
                    let key = task.workflow_key;
                    let verify = rep::VerifyVersionedTransitionTaskAttributes {
                        namespace_id: key.namespace_id,
                        workflow_id: key.workflow_id,
                        run_id: key.run_id,
                        archetype_id: sync.archetype_id,
                        ..Default::default()
                    };
                    return Ok(Some(ReplicationTask {
                        task_type: ReplicationTaskType::VerifyVersionedTransitionTask as i32,
                        raw_task_info: Some(raw),
                        source_task_id: task.task_id,
                        priority: sync.priority as i32,
                        versioned_transition: Some(reference),
                        visibility_time: Some(to_proto_timestamp(task.visibility_time)),
                        attributes: Some(Attributes::VerifyVersionedTransitionTaskAttributes(
                            verify,
                        )),
                        ..Default::default()
                    }));
                }
                let key = task.workflow_key;
                let record = self
                    .shard
                    .get_workflow_execution(WorkflowKeyRequest {
                        shard_id: self.shard.shard_id(),
                        namespace_id: key.namespace_id.clone(),
                        workflow_id: key.workflow_id.clone(),
                        run_id: key.run_id.clone(),
                        archetype_id: sync.archetype_id,
                    })
                    .await?;
                let snapshot = crate::engine::describe::record_to_proto(record.state);
                let transition = snapshot
                    .execution_info
                    .as_ref()
                    .and_then(|info| info.transition_history.last())
                    .copied()
                    .ok_or_else(|| Error::internal("missing standalone activity transition"))?;
                let base =
                    self.activity_bases
                        .iter()
                        .rev()
                        .find(|(id, sent, _)| *id < task.task_id && sent == &key)
                        .map(|(_, _, t)| *t)
                        // Verify on a replacement stream sends no state frame.
                        // Go's LastSyncedTransition still covers the prior send.
                        .or_else(|| {
                            if track {
                                self.progress.last_synced(&progress_key)
                            } else {
                                None
                            }
                        })
                        .filter(|t| {
                            !sync.is_first_task
                                && !sync.is_force_replication
                                && t.transition_count < transition.transition_count
                                && snapshot.execution_info.as_ref().is_some_and(|info| {
                                    crate::engine::sync_source::can_mutate(info, t)
                                })
                        });
                if track {
                    let info = snapshot
                        .execution_info
                        .as_ref()
                        .expect("checked transition");
                    self.progress
                        .sent
                        .put(progress_key, info.transition_history.clone());
                }
                let artifact = rep::VersionedTransitionArtifact {
                    state_attributes: Some(crate::engine::sync_source::state_attributes(
                        snapshot, base,
                    )),
                    is_first_sync: sync.is_first_task,
                    ..Default::default()
                };
                const MAX_BASES: usize = 512;
                if self.activity_bases.len() == MAX_BASES {
                    self.activity_bases.pop_front();
                }
                self.activity_bases
                    .push_back((task.task_id, key.clone(), transition));
                let attrs = rep::SyncVersionedTransitionTaskAttributes {
                    namespace_id: key.namespace_id,
                    workflow_id: key.workflow_id,
                    run_id: key.run_id,
                    archetype_id: sync.archetype_id,
                    versioned_transition_artifact: Some(artifact),
                };
                return Ok(Some(ReplicationTask {
                    task_type: ReplicationTaskType::SyncVersionedTransitionTask as i32,
                    source_task_id: task.task_id,
                    priority: sync.priority as i32,
                    versioned_transition: Some(transition),
                    visibility_time: Some(to_proto_timestamp(task.visibility_time)),
                    attributes: Some(Attributes::SyncVersionedTransitionTaskAttributes(attrs)),
                    ..Default::default()
                }));
            }
        }
        if let TaskKind::SyncWorkflowState {
            version,
            priority,
            target_clusters,
            is_force_replication: true,
        } = &task.kind
            && self.lanes.len() == 2
            && *priority == TaskPriority::Low
        {
            if !target_clusters.is_empty() && !target_clusters.contains(&self.remote) {
                return Ok(None);
            }
            let raw = crate::tasks::serialization::to_replication(&task)?
                .ok_or_else(|| Error::internal("missing workflow state source task"))?;
            let info = ReplicationTaskInfo {
                task_type: TaskType::ReplicationSyncWorkflowState as i32,
                task_id: task.task_id,
                namespace_id: key.namespace_id.clone(),
                workflow_id: key.workflow_id.clone(),
                run_id: key.run_id.clone(),
                version: *version,
                priority: *priority as i32,
                ..Default::default()
            };
            let Some(mut payload) =
                super::replication_sync::convert(&*self.shard, info, task.visibility_time).await?
            else {
                return Ok(None);
            };
            let Some(Attributes::SyncWorkflowStateTaskAttributes(snapshot)) =
                &mut payload.attributes
            else {
                return Err(Error::internal("missing workflow state snapshot"));
            };
            snapshot.is_force_replication = raw.is_force_replication;
            payload.raw_task_info = Some(raw);
            return Ok(Some(payload));
        }
        if let TaskKind::SyncHsm {
            priority: TaskPriority::Low,
            target_clusters,
        } = &task.kind
            && self.lanes.len() == 2
        {
            if !target_clusters.is_empty() && !target_clusters.contains(&self.remote) {
                return Ok(None);
            }
            let raw = crate::tasks::serialization::to_replication(&task)?
                .ok_or_else(|| Error::internal("missing HSM migration task"))?;
            let info = ReplicationTaskInfo {
                task_type: TaskType::ReplicationSyncHsm as i32,
                task_id: task.task_id,
                namespace_id: key.namespace_id.clone(),
                workflow_id: key.workflow_id.clone(),
                run_id: key.run_id.clone(),
                priority: TaskPriority::Low as i32,
                ..Default::default()
            };
            let mut payload =
                super::replication_sync::convert(&*self.shard, info, task.visibility_time).await?;
            if let Some(payload) = &mut payload {
                payload.raw_task_info = Some(raw);
            }
            return Ok(payload);
        }
        if let TaskKind::SyncActivity {
            version,
            scheduled_event_id,
            target_clusters,
            ..
        } = task.kind
        {
            if !target_clusters.is_empty() && !target_clusters.contains(&self.remote) {
                return Ok(None);
            }
            let key = task.workflow_key;
            let info = ReplicationTaskInfo {
                task_type: TaskType::ReplicationSyncActivity as i32,
                task_id: task.task_id,
                namespace_id: key.namespace_id,
                workflow_id: key.workflow_id,
                run_id: key.run_id,
                version,
                scheduled_event_id,
                ..Default::default()
            };
            return super::replication_sync::convert(&*self.shard, info, task.visibility_time)
                .await;
        }
        let raw = if self.lanes.len() == 2 && matches!(task.kind, TaskKind::HistoryReplication(_)) {
            crate::tasks::serialization::to_replication(&task)?
        } else {
            None
        };
        let TaskKind::HistoryReplication(history) = task.kind else {
            return Err(Error::NotPorted("outbound non-HistoryV2 replication"));
        };
        if !history.target_clusters.is_empty() && !history.target_clusters.contains(&self.remote) {
            return Ok(None);
        }
        let key = task.workflow_key;
        let mut payload = HistoryReader {
            shard: &*self.shard,
        }
        .read(key, history, task.task_id, task.visibility_time)
        .await?;
        payload.raw_task_info = raw;
        if let Some(raw) = &payload.raw_task_info
            && let Some(Attributes::HistoryTaskAttributes(attrs)) = &mut payload.attributes
            && attrs.base_execution_info.is_none()
            && attrs.new_run_id.is_empty()
            && let Some(events) = &attrs.events
            && let [item] = attrs.version_history_items.as_mut_slice()
            && item.event_id >= raw.next_event_id
            && let Some(batch) = services.execution_manager.cached_xdc_batch(&XdcCacheKey {
                namespace_id: raw.namespace_id.clone(),
                workflow_id: raw.workflow_id.clone(),
                run_id: raw.run_id.clone(),
                min_event_id: raw.first_event_id,
                version: raw.version,
            })
            && batch.next_event_id == raw.next_event_id
            && batch.base_workflow_info.is_none()
            && let [blob] = batch.event_blobs.as_slice()
            && blob.encoding_type as i32 == events.encoding_type
            && blob.data[..] == events.data[..]
            && let [cached] = batch.version_history_items.as_slice()
            && cached.version == item.version
            && cached.event_id == raw.next_event_id - 1
        {
            item.event_id = cached.event_id;
        }
        Ok(Some(payload))
    }
}

pub(super) struct HistoryReader<'a> {
    pub(super) shard: &'a dyn ShardContext,
}

impl HistoryReader<'_> {
    pub(super) async fn read(
        &self,
        key: crate::tasks::WorkflowKey,
        history: crate::tasks::HistoryReplication,
        task_id: i64,
        visibility_time: crate::time::Time,
    ) -> Result<ReplicationTask> {
        let services = self.shard.services();
        let shard_id = self.shard.shard_id();
        let state = self
            .shard
            .get_workflow_execution(WorkflowKeyRequest {
                shard_id,
                namespace_id: key.namespace_id.clone(),
                workflow_id: key.workflow_id.clone(),
                run_id: key.run_id.clone(),
                archetype_id: workflow_archetype_id(),
            })
            .await?
            .state;
        let info = &state.execution_info;
        let histories = info
            .version_histories
            .as_ref()
            .ok_or_else(|| Error::internal("replication missing version histories"))?;
        let current = version_history::current(histories)?;
        // Failover may replace a completed task before its original queue item
        // is acknowledged. Only select a unique retained task outcome.
        // The return owner's failure can arrive before the previous close
        // is acknowledged. Replay only the exact sibling of that shared start.
        let closed = state.execution_state.state() == WorkflowExecutionState::Completed;
        let retained = if let [prefix, start, winner] = current.items.as_slice()
            && histories.histories.len() == 2
            && prefix.version < start.version
            && start.version == history.version
            && winner.version > start.version
            && prefix.event_id.checked_add(1) == Some(start.event_id)
            && start.event_id.checked_add(1) == Some(history.first_event_id)
            && winner.event_id.checked_add(1) == Some(state.next_event_id)
            && match winner.event_id.checked_sub(start.event_id) {
                Some(2) => {
                    !closed
                        && info.workflow_task_scheduled_event_id == winner.event_id
                        && info.workflow_task_started_event_id == 0
                }
                Some(3) => {
                    !closed
                        && info.workflow_task_scheduled_event_id == winner.event_id - 1
                        && info.workflow_task_started_event_id == winner.event_id
                }
                Some(6) => closed,
                _ => false,
            }
            && history.first_event_id.checked_add(3) == Some(history.next_event_id)
            && history.new_run_id.is_empty()
            && info.new_execution_run_id.is_empty()
            && info.base_execution_info.is_none()
            && info.transition_history.is_empty()
            && info.reset_run_id.is_empty()
        {
            histories.histories.iter().find(|h| {
                h.branch_token != current.branch_token
                    && h.items.len() == 2
                    && h.items[0] == *prefix
                    && h.items[1].version == history.version
                    && h.items[1].event_id == history.next_event_id - 1
            })
        } else {
            None
        };
        let branch = if let Some(sibling) = retained {
            sibling
        } else if let [prefix, winner] = current.items.as_slice()
            && histories.histories.len() == 2
            && prefix.version == history.version
            && winner.version > history.version
            && prefix.event_id.checked_add(1) == Some(history.first_event_id)
            && history
                .next_event_id
                .checked_sub(history.first_event_id)
                .is_some_and(|len| len >= 2)
            && history.new_run_id.is_empty()
            && info.base_execution_info.is_none()
            && info.transition_history.is_empty()
            && info.reset_run_id.is_empty()
        {
            histories
                .histories
                .iter()
                .find(|h| {
                    h.branch_token != current.branch_token
                        && h.items.len() == 1
                        && h.items[0].version == history.version
                        && h.items[0].event_id == history.next_event_id - 1
                })
                .ok_or(Error::NotPorted("missing former completion branch"))?
        } else {
            current
        };
        if history.first_event_id >= history.next_event_id
            || version_history::event_version(branch, history.first_event_id)? != history.version
            || version_history::event_version(branch, history.next_event_id - 1)? != history.version
            || info
                .base_execution_info
                .as_ref()
                .is_some_and(|base| history.first_event_id <= base.lowest_common_ancestor_event_id)
        {
            return Err(Error::NotPorted(
                "outbound replication divergent branch or inherited prefix",
            ));
        }
        let mut read = ReadHistoryBranchRequest {
            shard_id,
            branch_token: branch.branch_token.to_vec(),
            min_event_id: history.first_event_id,
            max_event_id: history.next_event_id,
            page_size: 32,
            next_page_token: Vec::new(),
        };
        let mut batches = Vec::new();
        let mut expected = history.first_event_id;
        loop {
            let page = services
                .execution_manager
                .read_raw_history_branch(&read)
                .await?;
            for blob in page.history_event_blobs {
                let events = temporal_persistence::serialization::deserialize_stored_events(&blob)?;
                if retained.is_some() {
                    let tip = closed.then_some(state.next_event_id - 1);
                    let valid = crate::engine::retained_update(info, branch, &events, tip);
                    if !batches.is_empty() || !valid {
                        return Err(Error::NotPorted("unsupported displaced update batch"));
                    }
                } else if branch.branch_token != current.branch_token
                    && (!batches.is_empty()
                        || !(crate::engine::closing_task(events.iter().map(|event| &**event))
                            || crate::engine::flushed_signals(events.iter().map(|event| &**event))))
                {
                    return Err(Error::NotPorted("unsupported former completion batch"));
                }
                if events.is_empty() {
                    return Err(Error::unavailable("empty replication batch"));
                }
                for event in events {
                    if event.event_id != expected
                        || event.version != history.version
                        || expected >= history.next_event_id
                    {
                        return Err(Error::unavailable(
                            "replication history does not match task range",
                        ));
                    }
                    expected += 1;
                }
                batches.push(blob.into());
            }
            read.next_page_token = page.next_page_token;
            if read.next_page_token.is_empty() {
                break;
            }
        }
        if expected != history.next_event_id {
            return Err(Error::unavailable("missing replication events"));
        }
        let new_run_events = if history.new_run_id.is_empty() {
            None
        } else {
            // Go's branch-token fields are deprecated. Resolve the successor
            // by run ID even when the task originated on a Go shard owner.
            let successor = self
                .shard
                .get_workflow_execution(WorkflowKeyRequest {
                    shard_id,
                    namespace_id: key.namespace_id.clone(),
                    workflow_id: key.workflow_id.clone(),
                    run_id: history.new_run_id.clone(),
                    archetype_id: workflow_archetype_id(),
                })
                .await?
                .state;
            let versions = successor
                .execution_info
                .version_histories
                .as_ref()
                .ok_or_else(|| Error::internal("missing successor version histories"))?;
            let start = version_history::current(versions)?;
            if info.new_execution_run_id != history.new_run_id
                || version_history::event_version(start, 1)? != history.version
            {
                return Err(Error::unavailable("divergent replication successor"));
            }
            let mut page = services
                .execution_manager
                .read_raw_history_branch(&ReadHistoryBranchRequest {
                    shard_id,
                    branch_token: start.branch_token.to_vec(),
                    min_event_id: 1,
                    max_event_id: 2,
                    page_size: 1,
                    next_page_token: Vec::new(),
                })
                .await?;
            let blob = page
                .history_event_blobs
                .pop()
                .ok_or_else(|| Error::unavailable("missing successor start batch"))?;
            Some(blob.into())
        };
        let attributes = HistoryTaskAttributes {
            base_execution_info: info.base_execution_info.clone(),
            new_run_events,
            new_run_id: history.new_run_id,
            namespace_id: key.namespace_id,
            workflow_id: key.workflow_id,
            run_id: key.run_id,
            version_history_items: branch.items.clone(),
            events: if batches.len() == 1 {
                batches.pop()
            } else {
                None
            },
            events_batches: batches,
        };
        Ok(ReplicationTask {
            task_type: ReplicationTaskType::HistoryV2Task as i32,
            source_task_id: task_id,
            visibility_time: Some(to_proto_timestamp(visibility_time)),
            attributes: Some(Attributes::HistoryTaskAttributes(attributes)),
            ..Default::default()
        })
    }
}

fn validate_ack(prior: i64, sent: i64, id: i64) -> Result<()> {
    if id < 0 || id < prior || id > sent {
        return Err(Error::invalid_argument(
            "invalid replication acknowledgement",
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn standalone_progress_is_scoped_to_reader_run_and_branch() {
        let progress = ActivityProgress::new(&temporal_dynamicconfig::Collection::noop());
        let run = crate::tasks::WorkflowKey::new("ns", "activity", "run");
        let key = (replication_reader_id(2, 5), run.clone());
        let transition = |version, count| pb::VersionedTransition {
            namespace_failover_version: version,
            transition_count: count,
        };
        let sent = transition(1, 2);
        assert!(!progress.covers(&key, &sent));
        progress.sent.put(key.clone(), vec![sent]);
        assert_eq!(progress.last_synced(&key), Some(sent));
        assert_eq!(
            progress.last_synced(&(replication_reader_id(2, 1), run.clone())),
            None
        );
        assert!(progress.covers(&key, &sent));
        assert!(progress.covers(&key, &transition(1, 1)));
        assert!(!progress.covers(&key, &transition(1, 3)));
        assert!(!progress.covers(&key, &transition(2, 2)));
        assert!(!progress.covers(&(replication_reader_id(3, 5), run.clone()), &sent));
        assert!(!progress.covers(&(replication_reader_id(2, 1), run), &sent));
        let other = crate::tasks::WorkflowKey::new("ns", "activity", "other");
        assert!(!progress.covers(&(key.0, other), &sent));
        progress.sent.delete(&key);
        assert_eq!(progress.last_synced(&key), None);
        assert!(!progress.covers(&key, &sent));
    }

    #[test]
    fn only_mapped_replication_shards_can_open_readers() {
        assert!(valid_pair(4, 8, 1, 5));
        assert!(valid_pair(8, 4, 5, 1));
        assert!(valid_pair(4, 2, 3, 1));
        assert!(valid_pair(4, 4, 4, 4));
        assert!(!valid_pair(4, 4, 1, 2));
        assert!(!valid_pair(4, 8, 1, 6));
        assert!(!valid_pair(4, 8, 1, 9));
        assert!(!valid_pair(4, 2, 0, 2));
        assert!(!valid_pair(4, 6, 1, 1));
        assert!(!valid_pair(4, 0, 1, 1));
        assert!(!valid_pair(-1, 4, 1, 1));
    }

    #[test]
    fn acknowledgements_cannot_rewind_or_skip_unsent_tasks() {
        assert!(validate_ack(5, 10, 4).is_err());
        assert!(validate_ack(5, 10, 11).is_err());
        assert!(validate_ack(5, 10, 5).is_ok());
        assert!(validate_ack(5, 10, 10).is_ok());
        let reader = checkpoint(10);
        let range = reader.scopes[0].range.as_ref().unwrap();
        assert_eq!(range.inclusive_min.as_ref().unwrap().task_id, 10);
        assert_eq!(range.exclusive_max.as_ref().unwrap().task_id, i64::MAX);
        assert_eq!(
            reader.scopes[0]
                .predicate
                .as_ref()
                .unwrap()
                .predicate_type(),
            PredicateType::Universal
        );
    }
}
