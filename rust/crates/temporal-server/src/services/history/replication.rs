//! One inbound Admin replication stream per mapped shard pair and enabled peer.
use super::{ShardContext, ShardController};
use std::collections::{HashMap, HashSet, VecDeque};
use std::hash::{BuildHasher, RandomState};
use std::sync::Arc;
use std::time::Duration;
use temporal_client::history::{ClusterShardId, encode_cluster_shards};
use temporal_common::backoff::{Exponential, RetryPolicy};
use temporal_common::shard::{compatible, map_shard, workflow_shard};
use temporal_dynamicconfig::keys;
use temporal_history::error::{Error, Result};
use temporal_history::queues::DlqWriter;
use temporal_history::tasks::serialization::from_replication;
use temporal_proto::temporal::server::api::{
    adminservice::v1::{
        StreamWorkflowReplicationMessagesRequest,
        stream_workflow_replication_messages_request::Attributes::SyncReplicationState as Sync,
        stream_workflow_replication_messages_response::Attributes::Messages,
    },
    enums::v1::{
        ReplicationFlowControlCommand, ReplicationTaskType, TaskPriority, TaskType,
        WorkflowExecutionState,
    },
    historyservice::v1::ReplicateWorkflowStateRequest,
    persistence::v1::{ReplicationTaskInfo, VersionedTransition},
    replication::v1::{
        ReplicationState, SyncReplicationState, WorkflowReplicationMessages,
        replication_task::Attributes::{
            HistoryTaskAttributes, SyncActivityTaskAttributes,
            SyncVersionedTransitionTaskAttributes, SyncWorkflowStateTaskAttributes,
            VerifyVersionedTransitionTaskAttributes,
        },
    },
};
use tokio_stream::StreamExt;
use tokio_util::task::AbortOnDropHandle;

// Keep a small exact set, then mark overflow IDs in a fixed-size filter.
// Collisions can only defer an independent workflow until redelivery. Never
// clear a bit or evict a failed ID while the stream is live. Each reconnect
// gets a fresh seed so a collision does not permanently starve the same ID.
struct BlockedWorkflows {
    exact: HashSet<String>,
    seed: RandomState,
    bits: [u64; 128],
}

impl BlockedWorkflows {
    fn new() -> Self {
        Self {
            exact: HashSet::new(),
            seed: RandomState::new(),
            bits: [0; 128],
        }
    }

    fn positions(&self, id: &str) -> [usize; 2] {
        let hash = self.seed.hash_one(id);
        [hash as usize, (hash >> 32) as usize].map(|n| n % (64 * self.bits.len()))
    }

    fn insert(&mut self, id: String) {
        if self.exact.len() < 32 {
            self.exact.insert(id);
        } else {
            for bit in self.positions(&id) {
                self.bits[bit / 64] |= 1 << (bit % 64);
            }
        }
    }

    fn contains(&self, id: &str) -> bool {
        self.exact.contains(id)
            || (self.exact.len() == 32
                && self
                    .positions(id)
                    .iter()
                    .all(|&bit| self.bits[bit / 64] & (1 << (bit % 64)) != 0))
    }
}

#[derive(Clone)]
pub(super) struct Receiver {
    pub writer: Arc<DlqWriter>,
    pub clients: Arc<dyn temporal_client::Bean>,
    pub clusters: Arc<temporal_namespace::Metadata>,
    pub config: Arc<temporal_dynamicconfig::Collection>,
    pub shards: i32,
}

impl Receiver {
    fn verify_policy(config: &Arc<temporal_dynamicconfig::Collection>) -> Exponential {
        let attempts = keys::REPLICATION_EXECUTABLE_TASK_ERROR_RETRY_MAX_ATTEMPTS
            .get(config)
            .get();
        Exponential::new(
            keys::REPLICATION_EXECUTABLE_TASK_ERROR_RETRY_WAIT
                .get(config)
                .get(),
        )
        .coefficient(
            keys::REPLICATION_EXECUTABLE_TASK_ERROR_RETRY_BACKOFF_COEFFICIENT
                .get(config)
                .get(),
        )
        .maximum(
            keys::REPLICATION_EXECUTABLE_TASK_ERROR_RETRY_MAX_INTERVAL
                .get(config)
                .get(),
        )
        .expiration(
            keys::REPLICATION_EXECUTABLE_TASK_ERROR_RETRY_EXPIRATION
                .get(config)
                .get(),
        )
        .max_attempts(u32::try_from(attempts).unwrap_or(0))
    }

    // Keep retrying the DLQ write itself. Restarting repair at this point
    // would lose the NACK decision after a transient persistence failure.
    async fn persist_failed_verify(
        &self,
        shard: &dyn ShardContext,
        remote: &str,
        source_shard: i32,
        raw: ReplicationTaskInfo,
    ) -> Result<()> {
        if !keys::ENABLE_HISTORY_REPLICATION_DLQV2
            .get(&self.config)
            .get()
        {
            return Err(Error::NotPorted("mapped Verify legacy DLQ"));
        }
        let task = from_replication(raw)?;
        let mut attempts = 0_i64;
        loop {
            if !shard.is_valid() {
                return Err(Error::unavailable("replication shard closed"));
            }
            attempts += 1;
            match self
                .writer
                .write(
                    remote,
                    self.clusters.current_cluster_name(),
                    source_shard,
                    &task,
                    false,
                )
                .await
            {
                Ok(()) => return Ok(()),
                Err(error) => {
                    tracing::warn!(
                        task_id = task.task_id,
                        attempts,
                        ?error,
                        "mapped Verify DLQ write failed"
                    );
                    let limit = keys::REPLICATION_DLQ_MAX_RETRY_ATTEMPTS
                        .get(&self.config)
                        .get();
                    if limit > 0 && attempts >= limit {
                        return Err(Error::unavailable("mapped Verify DLQ write limit"));
                    }
                    tokio::time::sleep(Duration::from_secs(1)).await;
                }
            }
        }
    }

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
        let sync_interval = keys::REPLICATION_STREAM_SYNC_STATUS_DURATION
            .get(&self.config)
            .get()
            .to_std();
        if sync_interval.is_zero() {
            return Err(Error::invalid_argument("zero replication status interval"));
        }
        // Go's sender monitors incoming status even when no batch arrives.
        // Only repeat the last successfully sent, fully committed lane state.
        let mut committed: Option<StreamWorkflowReplicationMessagesRequest> = None;
        // Pin the ACK on a transient delayed LOW failure. Reconnecting after
        // the first independent import would repeatedly revisit the same
        // unacknowledged prefix. Share one deadline across all later batches.
        let mut blocked: Option<(String, Error)> = None;
        let mut blocked_workflows = BlockedWorkflows::new();
        let mut deadline = tokio::time::Instant::now();
        // Go often sends a separate frame for every LOW task. Drain a
        // bounded prefix while the current group waits for remote history
        // on the same connection. Reading a frame never advances progress.
        let mut pending = VecDeque::new();
        let mut buffered = 0usize;
        let mut ended = false;
        loop {
            if let Some((_, error)) = &blocked
                && tokio::time::Instant::now() >= deadline
            {
                return Err(error.clone());
            }
            let message = if let Some((size, message)) = pending.pop_front() {
                buffered -= size;
                Some(message)
            } else if ended {
                break;
            } else {
                tokio::select! {
                    _ = tokio::time::sleep_until(deadline), if blocked.is_some() => {
                        return Err(blocked.unwrap().1);
                    }
                    message = call.responses.next() => message,
                    _ = tokio::time::sleep(sync_interval), if committed.is_some() => {
                        if !shard.is_valid() {
                            return Err(Error::unavailable("replication shard closed"));
                        }
                        if let Some(request) = &committed {
                            call.requests
                                .send(request.clone())
                                .await
                                .map_err(|_| Error::unavailable("replication stream closed"))?;
                        }
                        continue;
                    }
                }
            };
            let Some(message) = message else { break };
            let message = message.map_err(|e| Error::unavailable(e.to_string()))?;
            let Some(Messages(mut batch)) = message.attributes else {
                return Err(Error::invalid_argument("missing replication messages"));
            };
            if !shard.is_valid() {
                return Err(Error::unavailable("replication shard closed"));
            }
            let mut ack = progress.advance(&batch)?;
            // Check each original watermark independently. Only advertise
            // the last after every included write has succeeded.
            if batch.priority == TaskPriority::Low as i32
                && batch.replication_tasks.len() == 1
                && matches!(
                    &batch.replication_tasks[0].attributes,
                    Some(SyncWorkflowStateTaskAttributes(_))
                )
            {
                while batch.replication_tasks.len() < 8 {
                    let Some((_, Ok(next))) = pending.front() else {
                        break;
                    };
                    let Some(Messages(more)) = &next.attributes else {
                        break;
                    };
                    // Live Go traffic interleaves empty lane updates with
                    // individual snapshots. While the ACK is pinned these
                    // updates have no work to order and nothing to publish.
                    if blocked.is_some() && more.replication_tasks.is_empty() {
                        progress.advance(more)?;
                        let (size, _) = pending.pop_front().expect("peeked update");
                        buffered -= size;
                        continue;
                    }
                    if more.priority != batch.priority
                        || more.replication_tasks.len() != 1
                        || !matches!(
                            &more.replication_tasks[0].attributes,
                            Some(SyncWorkflowStateTaskAttributes(_))
                        )
                    {
                        break;
                    }
                    ack = progress.advance(more)?;
                    let Some((size, Ok(next))) = pending.pop_front() else {
                        unreachable!()
                    };
                    buffered -= size;
                    let Some(Messages(more)) = next.attributes else {
                        unreachable!()
                    };
                    batch.replication_tasks.extend(more.replication_tasks);
                }
            }
            let first_pending = batch
                .replication_tasks
                .iter()
                .map(|t| t.source_task_id)
                .min();
            let mut tasks = batch.replication_tasks.into_iter().peekable();
            while let Some(task) = tasks.next() {
                if let Some((_, error)) = &blocked {
                    // Check within a coalesced batch too. Let an in-flight
                    // write finish, but never start another after the deadline.
                    if tokio::time::Instant::now() >= deadline
                        || !shard.is_valid()
                        || !matches!(&task.attributes, Some(SyncWorkflowStateTaskAttributes(_)))
                    {
                        return Err(error.clone());
                    }
                }
                if source_count != self.shards {
                    let (namespace, workflow) = match &task.attributes {
                        Some(HistoryTaskAttributes(h)) => (&h.namespace_id, &h.workflow_id),
                        Some(SyncActivityTaskAttributes(a)) => (&a.namespace_id, &a.workflow_id),
                        Some(SyncWorkflowStateTaskAttributes(_)) => {
                            let raw = task.raw_task_info.as_ref().ok_or_else(|| {
                                Error::invalid_argument("missing workflow snapshot source task")
                            })?;
                            (&raw.namespace_id, &raw.workflow_id)
                        }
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
                if let Some(SyncWorkflowStateTaskAttributes(snapshot)) = task.attributes {
                    let raw = task.raw_task_info.as_ref().ok_or_else(|| {
                        Error::invalid_argument("missing workflow snapshot source task")
                    })?;
                    let state = snapshot.workflow_state.as_ref().ok_or_else(|| {
                        Error::invalid_argument("missing replicated workflow snapshot")
                    })?;
                    let local_name = self.clusters.current_cluster_name();
                    if task.task_type != ReplicationTaskType::SyncWorkflowStateTask as i32
                        || task.priority != TaskPriority::Low as i32
                        || batch.priority != task.priority
                        || !snapshot.is_force_replication
                    {
                        return Err(Error::NotPorted("non-forced or non-LOW workflow snapshot"));
                    }
                    validate_snapshot_source(raw, state, task.source_task_id, local_name)?;
                    if workflow_shard(&raw.namespace_id, &raw.workflow_id, self.shards) != local {
                        return Err(Error::invalid_argument("snapshot belongs to another shard"));
                    }
                    let ns = shard.services().namespaces.by_id(&raw.namespace_id).await?;
                    // A forced closed snapshot can trail the namespace failback.
                    // The engine checks the missing-run shape before importing it.
                    let delayed = ns.active_cluster_name() == local_name
                        && ns.immediately_follows_version(raw.version)
                        && self
                            .clusters
                            .cluster_name_for_failover_version(true, raw.version)
                            == remote;
                    if !ns.is_global()
                        || !ns.is_on_cluster(local_name)
                        || !ns.is_on_cluster(remote)
                        || (ns.active_cluster_name() != remote && !delayed)
                    {
                        return Err(Error::NotPorted("unsupported snapshot namespace ownership"));
                    }
                    if let Some((namespace, error)) = &blocked {
                        if !delayed
                            || raw.namespace_id != *namespace
                            || tokio::time::Instant::now() >= deadline
                            || !shard.is_valid()
                        {
                            return Err(error.clone());
                        }
                        if blocked_workflows.contains(&raw.workflow_id) {
                            continue;
                        }
                    }
                    // Join a bounded group before consuming another task for
                    // any of its workflows. Never detach writes from the shard.
                    let mut group = vec![(raw.workflow_id.clone(), task.source_task_id, snapshot)];
                    while delayed && group.len() < 8 {
                        let Some(next) = tasks.peek() else { break };
                        let Some(other) = next.raw_task_info.as_ref() else {
                            break;
                        };
                        let Some(SyncWorkflowStateTaskAttributes(attrs)) = &next.attributes else {
                            break;
                        };
                        let Some(state) = &attrs.workflow_state else {
                            break;
                        };
                        if other.namespace_id != raw.namespace_id
                            || other.version != raw.version
                            || next.task_type != task.task_type
                            || next.priority != task.priority
                            || !attrs.is_force_replication
                            || blocked_workflows.contains(&other.workflow_id)
                            || group.iter().any(|(id, _, _)| id == &other.workflow_id)
                        {
                            break;
                        }
                        validate_snapshot_source(other, state, next.source_task_id, local_name)?;
                        if workflow_shard(&other.namespace_id, &other.workflow_id, self.shards)
                            != local
                            || workflow_shard(&other.namespace_id, &other.workflow_id, source_count)
                                != server.shard_id
                        {
                            return Err(Error::invalid_argument("wrong grouped snapshot shard"));
                        }
                        let id = other.workflow_id.clone();
                        let next = tasks.next().expect("peeked task");
                        let Some(SyncWorkflowStateTaskAttributes(attrs)) = next.attributes else {
                            unreachable!()
                        };
                        group.push((id, next.source_task_id, attrs));
                    }
                    let writes = group.into_iter().map(|(id, task_id, snapshot)| {
                        let request = ReplicateWorkflowStateRequest {
                            namespace_id: raw.namespace_id.clone(),
                            workflow_state: snapshot.workflow_state,
                            remote_cluster: remote.to_owned(),
                            is_force_replication: snapshot.is_force_replication,
                            is_close_transfer_task_acked: snapshot.is_close_transfer_task_acked,
                        };
                        async move {
                            let result = Box::pin(api.replicate_workflow_state(request)).await;
                            (id, task_id, result)
                        }
                    });
                    let mut writes = Box::pin(futures_util::future::join_all(writes));
                    let results = loop {
                        tokio::select! {
                            results = &mut writes => break results,
                            frame = call.responses.next(), if delayed && !ended && pending.len() < 128 && buffered < 1024 * 1024 => {
                                if let Some(frame) = frame {
                                    let size = frame.as_ref().map_or(0, prost::Message::encoded_len);
                                    buffered += size;
                                    pending.push_back((size, frame));
                                } else {
                                    ended = true;
                                }
                            }
                        }
                    };
                    for (id, task_id, result) in results {
                        if let Err(error) = result {
                            // A deadline can leave the outcome unknown. Keep
                            // the workflow blocked until replay, just as for
                            // an unavailable peer. Only unrelated IDs proceed.
                            if delayed
                                && matches!(&error, Error::Service(status) if matches!(
                                    status.code(),
                                    tonic::Code::Unavailable | tonic::Code::DeadlineExceeded
                                ))
                            {
                                blocked_workflows.insert(id);
                                if blocked.is_none() {
                                    deadline = tokio::time::Instant::now() + Duration::from_secs(2);
                                    blocked = Some((raw.namespace_id.clone(), error));
                                }
                                continue;
                            }
                            return Err(error);
                        }
                        tracing::info!(task_id, "applied LOW workflow snapshot");
                    }
                    continue;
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
                    let mapped = source_count != self.shards
                        && batch.priority == TaskPriority::Unspecified as i32;
                    let apply = async {
                        let started = tokio::time::Instant::now();
                        let mut attempts = 0_u32;
                        let mut policy = None;
                        loop {
                            if !shard.is_valid() {
                                return Err(Error::unavailable("replication shard closed"));
                            }
                            attempts = attempts.saturating_add(1);
                            let Some(status) = Box::pin(api.verify_standalone_transition(
                                remote,
                                admin.as_ref(),
                                client.cluster_id,
                                verify.clone(),
                                transition,
                            ))
                            .await?
                            else {
                                return Ok(());
                            };
                            if !mapped || status.code() != tonic::Code::Unavailable {
                                return Err(Error::unavailable(status.to_string()));
                            }
                            let retry =
                                policy.get_or_insert_with(|| Self::verify_policy(&self.config));
                            if let Some(delay) =
                                retry.next_delay(started.elapsed().into(), attempts, &status)
                            {
                                tokio::time::sleep(delay.to_std()).await;
                                continue;
                            }
                            let raw = task.raw_task_info.ok_or_else(|| {
                                Error::invalid_argument("missing Verify source task")
                            })?;
                            validate_verify_source(&raw, &verify, transition, task.source_task_id)?;
                            tracing::warn!(
                                task_id = task.source_task_id,
                                attempts,
                                "mapped Verify repair exhausted"
                            );
                            return self
                                .persist_failed_verify(shard.as_ref(), remote, server.shard_id, raw)
                                .await;
                        }
                    };
                    tokio::pin!(apply);
                    loop {
                        tokio::select! {
                            result = &mut apply => {
                                result?;
                                break;
                            }
                            _ = tokio::time::sleep(Duration::from_secs(1)), if mapped => {
                                // Never skip another pending task in the same batch.
                                let pending = SyncReplicationState {
                                    inclusive_low_watermark: first_pending.unwrap_or(task.source_task_id),
                                    inclusive_low_watermark_time: task.visibility_time,
                                    ..Default::default()
                                };
                                call.requests.send(StreamWorkflowReplicationMessagesRequest {
                                    attributes: Some(Sync(pending)),
                                }).await.map_err(|_| Error::unavailable("replication stream closed"))?;
                            }
                        }
                    }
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
                let mut apply = Box::pin(async {
                    match task.attributes {
                        Some(SyncActivityTaskAttributes(activity)) => {
                            if workflow_shard(
                                &activity.namespace_id,
                                &activity.workflow_id,
                                self.shards,
                            ) != client.shard_id
                            {
                                return Err(Error::invalid_argument(
                                    "replicated activity belongs to another shard",
                                ));
                            }
                            api.apply_stream_activity(activity).await
                        }
                        Some(HistoryTaskAttributes(history)) => {
                            if workflow_shard(
                                &history.namespace_id,
                                &history.workflow_id,
                                self.shards,
                            ) != client.shard_id
                            {
                                return Err(Error::invalid_argument(
                                    "replicated workflow belongs to another shard",
                                ));
                            }
                            tracing::debug!(
                                task_id = task.source_task_id,
                                "applying stream history"
                            );
                            api.apply_stream_history(remote, admin.as_ref(), history)
                                .await?;
                            tracing::debug!(
                                task_id = task.source_task_id,
                                "applied stream history"
                            );
                            Ok(())
                        }
                        _ => Err(Error::NotPorted("non-history replication task")),
                    }
                });
                // Repeat only committed progress while either persistence write waits.
                loop {
                    tokio::select! {
                        result = &mut apply => {
                            result?;
                            break;
                        }
                        _ = tokio::time::sleep(sync_interval), if committed.is_some() => {
                            if !shard.is_valid() {
                                return Err(Error::unavailable("replication shard closed"));
                            }
                            if let Some(request) = &committed {
                                call.requests.send(request.clone()).await
                                    .map_err(|_| Error::unavailable("replication stream closed"))?;
                            }
                        }
                    }
                }
            }
            // Do not advertise a watermark until every write in its batch has committed.
            if !shard.is_valid() {
                return Err(Error::unavailable("replication shard closed"));
            }
            if blocked.is_some() {
                continue;
            }
            if let Some(state) = ack {
                let request = StreamWorkflowReplicationMessagesRequest {
                    attributes: Some(Sync(state)),
                };
                call.requests
                    .send(request.clone())
                    .await
                    .map_err(|_| Error::unavailable("replication stream closed"))?;
                committed = Some(request);
            }
        }
        Ok(())
    }
}

fn validate_snapshot_source(
    raw: &ReplicationTaskInfo,
    state: &temporal_proto::temporal::server::api::persistence::v1::WorkflowMutableState,
    id: i64,
    local: &str,
) -> Result<()> {
    let (Some(info), Some(run)) = (&state.execution_info, &state.execution_state) else {
        return Err(Error::invalid_argument("incomplete workflow snapshot"));
    };
    if id <= 0
        || raw.task_id != id
        || raw.task_type != TaskType::ReplicationSyncWorkflowState as i32
        || !raw.is_force_replication
        || raw.priority != TaskPriority::Low as i32
        || raw.namespace_id.is_empty()
        || raw.workflow_id.is_empty()
        || raw.run_id.is_empty()
        || raw.namespace_id != info.namespace_id
        || raw.workflow_id != info.workflow_id
        || raw.run_id != run.run_id
        || run.state() != WorkflowExecutionState::Completed
        || (!raw.target_clusters.is_empty()
            && !raw.target_clusters.iter().any(|name| name == local))
    {
        return Err(Error::invalid_argument("invalid workflow snapshot source"));
    }
    let histories = info
        .version_histories
        .as_ref()
        .ok_or_else(|| Error::invalid_argument("missing snapshot version histories"))?;
    let tip = histories
        .histories
        .get(histories.current_version_history_index as usize)
        .and_then(|history| history.items.last())
        .ok_or_else(|| Error::invalid_argument("missing snapshot version tip"))?;
    if tip.version != raw.version || tip.event_id.checked_add(1) != Some(state.next_event_id) {
        return Err(Error::invalid_argument("inconsistent snapshot version tip"));
    }
    Ok(())
}

fn validate_verify_source(
    raw: &ReplicationTaskInfo,
    verify: &temporal_proto::temporal::server::api::replication::v1::VerifyVersionedTransitionTaskAttributes,
    transition: VersionedTransition,
    id: i64,
) -> Result<()> {
    if id <= 0
        || raw.task_id != id
        || raw.task_type != TaskType::ReplicationSyncVersionedTransition as i32
        || raw.namespace_id != verify.namespace_id
        || raw.workflow_id != verify.workflow_id
        || raw.run_id != verify.run_id
        || raw.archetype_id != verify.archetype_id
        || raw.versioned_transition != Some(transition)
        || raw.first_event_id != 0
        || raw.next_event_id != 0
        || !raw.new_run_id.is_empty()
        || raw.is_force_replication
        || raw.last_version_history_item.is_some()
        || raw
            .current_version_history
            .as_ref()
            .is_some_and(|h| !h.items.is_empty())
    {
        return Err(Error::invalid_argument(
            "mismatched mapped Verify source task",
        ));
    }
    Ok(())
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

    #[test]
    fn blocked_workflows_never_forgets_an_earlier_run_on_overflow() {
        let mut blocked = BlockedWorkflows::new();
        for i in 0..1024 {
            let id = format!("workflow-{i}");
            blocked.insert(id.clone());
            blocked.insert(id);
            if matches!(i + 1, 31 | 32 | 33 | 64 | 1024) {
                assert_eq!(blocked.exact.len(), (i + 1).min(32));
                for prior in 0..=i {
                    assert!(blocked.contains(&format!("workflow-{prior}")));
                }
            }
        }
    }

    #[test]
    fn snapshot_source_must_match_closed_run_and_tip() {
        use temporal_persistence::version_history::{item, new_histories, new_history};
        use temporal_proto::temporal::server::api::persistence::v1 as pb;

        let mut raw = ReplicationTaskInfo {
            task_id: 12,
            task_type: TaskType::ReplicationSyncWorkflowState as i32,
            namespace_id: "ns".into(),
            workflow_id: "workflow".into(),
            run_id: "run".into(),
            version: 1,
            priority: TaskPriority::Low as i32,
            is_force_replication: true,
            target_clusters: vec!["standby".into()],
            ..Default::default()
        };
        let history = new_history(Vec::new(), vec![item(3, 1)]);
        let mut state = pb::WorkflowMutableState {
            execution_info: Some(pb::WorkflowExecutionInfo {
                namespace_id: raw.namespace_id.clone(),
                workflow_id: raw.workflow_id.clone(),
                version_histories: Some(new_histories(history)),
                ..Default::default()
            }),
            execution_state: Some(pb::WorkflowExecutionState {
                run_id: raw.run_id.clone(),
                state: WorkflowExecutionState::Completed as i32,
                ..Default::default()
            }),
            next_event_id: 4,
            ..Default::default()
        };
        validate_snapshot_source(&raw, &state, 12, "standby").unwrap();
        assert!(validate_snapshot_source(&raw, &state, 11, "standby").is_err());
        assert!(validate_snapshot_source(&raw, &state, 12, "other").is_err());
        state.next_event_id = 5;
        assert!(validate_snapshot_source(&raw, &state, 12, "standby").is_err());
        state.next_event_id = 4;
        raw.version = 2;
        assert!(validate_snapshot_source(&raw, &state, 12, "standby").is_err());
        raw.version = 1;
        raw.run_id = "other".into();
        assert!(validate_snapshot_source(&raw, &state, 12, "standby").is_err());
    }

    #[test]
    fn mapped_verify_retry_defaults_and_source_identity() {
        let policy = Receiver::verify_policy(&temporal_dynamicconfig::Collection::noop());
        assert!(policy.base_delay(Duration::ZERO.into(), 79).is_some());
        assert!(policy.base_delay(Duration::ZERO.into(), 80).is_none());
        assert!(
            policy
                .base_delay(Duration::from_secs(601).into(), 1)
                .is_none()
        );
        let reference = VersionedTransition {
            namespace_failover_version: 1,
            transition_count: 3,
        };
        let verify = temporal_proto::temporal::server::api::replication::v1::VerifyVersionedTransitionTaskAttributes {
            namespace_id: "ns".into(),
            workflow_id: "activity".into(),
            run_id: "run".into(),
            archetype_id: 7,
            ..Default::default()
        };
        let mut raw = ReplicationTaskInfo {
            namespace_id: verify.namespace_id.clone(),
            workflow_id: verify.workflow_id.clone(),
            run_id: verify.run_id.clone(),
            archetype_id: 7,
            task_id: 42,
            task_type: TaskType::ReplicationSyncVersionedTransition as i32,
            versioned_transition: Some(reference),
            ..Default::default()
        };
        assert!(validate_verify_source(&raw, &verify, reference, 42).is_ok());
        assert!(validate_verify_source(&raw, &verify, reference, 43).is_err());
        raw.first_event_id = 1;
        assert!(validate_verify_source(&raw, &verify, reference, 42).is_err());
        raw.first_event_id = 0;
        raw.run_id = "other".into();
        assert!(validate_verify_source(&raw, &verify, reference, 42).is_err());
    }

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
