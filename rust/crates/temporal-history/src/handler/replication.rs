//! Single-lane HistoryV2 replication. A reader position always denotes the first
//! task still needed, while GetReplicationStatus reports the last one applied.
use super::*;
use crate::queues::{Range, ShardTaskSource, TaskSource};
use crate::shard::{replication_reader_id, to_persistence_task_key};
use crate::tasks::{Category, Key, Task, TaskKind};
use crate::time::{time_value, to_proto_timestamp};
use std::time::Duration;
use stream_workflow_replication_messages_request::Attributes::SyncReplicationState;
use stream_workflow_replication_messages_response::Attributes::Messages;
use temporal_client::history::decode_cluster_shards;
use temporal_persistence::manager::history::ReadHistoryBranchRequest;
use temporal_persistence::types::{WorkflowKeyRequest, workflow_archetype_id};
use temporal_persistence::version_history;
use temporal_proto::temporal::server::api::{
    enums::v1::{PredicateType, ReplicationTaskType},
    persistence::v1 as pb,
    replication::v1::{
        HistoryTaskAttributes, ReplicationTask, WorkflowReplicationMessages,
        replication_task::Attributes,
    },
};
use tonic::{Streaming, codegen::BoxStream};

fn end(shard: &dyn ShardContext) -> i64 {
    shard
        .queue_exclusive_high_read_watermark(Category::REPLICATION)
        .task_id
}

impl HistoryHandler {
    pub(super) fn replication_status(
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
            let now = to_proto_timestamp(shard.services().time_source.now());
            shards.push(ShardReplicationStatus {
                shard_id: id,
                max_replication_task_id: end(shard.as_ref()) - 1,
                shard_local_time: Some(now),
                remote_clusters,
                handover_namespaces,
                max_replication_task_visibility_time: Some(now),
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
        if !clusters.is_global_namespace_enabled()
            || i64::from(server.cluster_id) != clusters.cluster_id()
            || client.shard_id != server.shard_id
            || client.cluster_id == server.cluster_id
            || !clusters
                .all_cluster_info()
                .get(&remote)
                .is_some_and(|peer| {
                    peer.is_replication_enabled(flag)
                        && peer.shard_count == services.config.shard_count
                })
        {
            return Err(Status::invalid_argument("invalid replication shard pair"));
        }
        let shard = self
            .controller
            .shard(server.shard_id)
            .map_err(|e| self.status(e))?;
        shard.engine().await.map_err(|e| self.status(e))?;
        let reader = replication_reader_id(i64::from(client.cluster_id), client.shard_id);
        let cursor = reader_position(shard.as_ref(), reader)
            .map_err(|e| self.status(e))?
            .unwrap_or_else(|| end(shard.as_ref()));
        let sender = Sender {
            shard,
            remote,
            reader,
            cursor,
            acked: cursor,
            incoming: request.into_inner(),
            tick: tokio::time::interval(Duration::from_millis(250)),
            last: None,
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

fn reader_position(shard: &dyn ShardContext, reader: i64) -> Result<Option<i64>> {
    let queue = shard.queue_state(Category::REPLICATION);
    let Some(state) = queue.as_ref().and_then(|q| q.reader_states.get(&reader)) else {
        return Ok(None);
    };
    if state.scopes.len() != 1 || !state.predicate_groups.is_empty() {
        return Err(Error::NotPorted("non-single replication reader"));
    }
    let key = state.scopes[0]
        .range
        .as_ref()
        .and_then(|r| r.inclusive_min.as_ref())
        .ok_or_else(|| Error::invalid_argument("missing replication reader range"))?;
    Ok(Some(key.task_id))
}

fn checkpoint(id: i64) -> pb::QueueReaderState {
    pb::QueueReaderState {
        scopes: vec![pb::QueueSliceScope {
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
        }],
        ..Default::default()
    }
}

struct Sender {
    shard: Arc<dyn ShardContext>,
    remote: String,
    reader: i64,
    cursor: i64,
    acked: i64,
    incoming: Streaming<StreamWorkflowReplicationMessagesRequest>,
    tick: tokio::time::Interval,
    last: Option<tokio::time::Instant>,
}

impl Sender {
    async fn next(&mut self) -> Result<Option<StreamWorkflowReplicationMessagesResponse>> {
        loop {
            if !self.shard.is_valid() {
                return Ok(None);
            }
            tokio::select! {
                message=self.incoming.message()=>{
                    let Some(message)=message.map_err(|e|Error::unavailable(e.to_string()))? else {return Ok(None)};
                    let Some(SyncReplicationState(ack))=message.attributes else {return Err(Error::invalid_argument("missing reader state"));};
                    let id=ack.inclusive_low_watermark;
                    if id<self.acked || id>self.cursor || ack.high_priority_state.is_some() || ack.low_priority_state.is_some(){
                        return Err(Error::invalid_argument("invalid replication acknowledgement"));
                    }
                    if reader_position(self.shard.as_ref(),self.reader)?.is_some_and(|prior|prior>id){return Ok(None);}
                    self.shard.update_replication_queue_reader_state(self.reader,checkpoint(id)).await?;
                    self.shard.update_remote_reader_info(self.reader,id-1,time_value(ack.inclusive_low_watermark_time.as_ref()))?;
                    self.acked=id;
                }
                _=self.tick.tick()=>{
                    let high=end(self.shard.as_ref());
                    if high==self.cursor && self.last.is_some_and(|t|t.elapsed()<Duration::from_secs(3)){continue;}
                    if high<self.cursor{return Err(Error::unavailable("replication queue watermark regressed"));}
                    let mut tasks=Vec::new();
                    if high>self.cursor {
                        let source=ShardTaskSource{shard:self.shard.clone(),category:Category::REPLICATION,batch_size:1};
                        let range=Range::new(Key::immediate(self.cursor),Key::immediate(high));
                        let mut token=Vec::new();
                        loop {
                            let page=source.page(range,token).await?;
                            if let Some(task)=page.tasks.into_iter().next(){
                                let next=task.task_id+1;
                                tasks.extend(self.convert(task).await?);
                                self.cursor=next;
                                break;
                            }
                            token=page.next_token;
                            if token.is_empty(){self.cursor=high;break;}
                        }
                    }
                    self.last=Some(tokio::time::Instant::now());
                    let frame=WorkflowReplicationMessages{
                        replication_tasks:tasks,
                        exclusive_high_watermark:self.cursor,
                        exclusive_high_watermark_time:Some(to_proto_timestamp(self.shard.services().time_source.now())),
                        ..Default::default()
                    };
                    return Ok(Some(StreamWorkflowReplicationMessagesResponse{attributes:Some(Messages(frame))}));
                }
            }
        }
    }

    async fn convert(&self, task: Task) -> Result<Option<ReplicationTask>> {
        let key = task.workflow_key;
        let services = self.shard.services();
        let ns = services.namespaces.by_id(&key.namespace_id).await?;
        if !ns.is_global() || !ns.cluster_names().contains(&self.remote) {
            return Ok(None);
        }
        let TaskKind::HistoryReplication(history) = task.kind else {
            return Err(Error::NotPorted("outbound non-HistoryV2 replication"));
        };
        if !history.target_clusters.is_empty() && !history.target_clusters.contains(&self.remote) {
            return Ok(None);
        }
        if !history.new_run_id.is_empty() {
            return Err(Error::NotPorted("outbound replication new run"));
        }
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
        let branch = version_history::current(histories)?;
        if history.first_event_id >= history.next_event_id
            || version_history::event_version(branch, history.first_event_id)? != history.version
            || version_history::event_version(branch, history.next_event_id - 1)? != history.version
            || info.base_execution_info.is_some()
        {
            return Err(Error::NotPorted(
                "outbound replication divergent branch or reset",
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
        loop {
            let page = services
                .execution_manager
                .read_raw_history_branch(&read)
                .await?;
            batches.extend(page.history_event_blobs.into_iter().map(Into::into));
            read.next_page_token = page.next_page_token;
            if read.next_page_token.is_empty() {
                break;
            }
        }
        if batches.is_empty() {
            return Err(Error::unavailable("missing replication events"));
        }
        let attributes = HistoryTaskAttributes {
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
            ..Default::default()
        };
        Ok(Some(ReplicationTask {
            task_type: ReplicationTaskType::HistoryV2Task as i32,
            source_task_id: task.task_id,
            visibility_time: Some(to_proto_timestamp(task.visibility_time)),
            attributes: Some(Attributes::HistoryTaskAttributes(attributes)),
            ..Default::default()
        }))
    }
}
