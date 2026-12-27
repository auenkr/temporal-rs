use super::replication::HistoryReader;
use super::*;
use crate::shard::ShardImpl;
use crate::tasks::{Category, HistoryReplication, Key, TaskKind, WorkflowKey, serialization};
use std::collections::BTreeMap;
use temporal_common::shard::workflow_shard;
use temporal_persistence::types::{
    GetHistoryTasksRequest, GetReplicationTasksFromDlqRequest, HistoryTask,
    RangeCompleteHistoryTasksRequest, RangeDeleteReplicationTaskFromDlqRequest,
};
use temporal_proto::temporal::server::api::{
    adminservice::v1 as admin,
    enums::v1::TaskType,
    replication::v1::{ReplicationTask, ReplicationTaskInfo, replication_task::Attributes},
};

struct LegacyRange {
    shard: Arc<ShardImpl>,
    delete: RangeDeleteReplicationTaskFromDlqRequest,
    end: i64,
}

fn descriptor(row: HistoryTask) -> Result<ReplicationTaskInfo> {
    let task = serialization::deserialize(Category::REPLICATION, &row.blob)?;
    let mut info = ReplicationTaskInfo {
        task_type: task.task_type() as i32,
        task_id: row.key.task_id,
        namespace_id: task.workflow_key.namespace_id,
        workflow_id: task.workflow_key.workflow_id,
        run_id: task.workflow_key.run_id,
        ..Default::default()
    };
    match task.kind {
        TaskKind::HistoryReplication(history) => {
            info.version = history.version;
            info.first_event_id = history.first_event_id;
            info.next_event_id = history.next_event_id;
        }
        TaskKind::SyncActivity {
            version,
            scheduled_event_id,
            ..
        } => {
            info.version = version;
            info.scheduled_event_id = scheduled_event_id;
        }
        TaskKind::SyncWorkflowState { version, .. } => info.version = version,
        TaskKind::SyncHsm { .. } => {}
        _ => return Err(Error::NotPorted("unsupported legacy DLQ task")),
    }
    Ok(info)
}

impl LegacyRange {
    async fn purge(&self) -> Result<()> {
        self.shard
            .services()
            .execution_manager
            .range_delete_replication_task_from_dlq(&self.delete)
            .await?;
        if let Err(error) = self
            .shard
            .update_replicator_dlq_ack_level(&self.delete.source_cluster_name, self.end)
            .await
        {
            tracing::error!(%error, "failed to update replication DLQ acknowledgement");
        }
        Ok(())
    }
}

impl HistoryHandler {
    async fn legacy_range(&self, id: i32, source: String, end: i64) -> Result<LegacyRange> {
        let shard = self.controller.shard(id)?;
        shard.engine().await?;
        if !shard
            .services()
            .clusters
            .all_cluster_info()
            .contains_key(&source)
        {
            return Err(Error::invalid_argument("unknown cluster"));
        }
        let ack = shard.replicator_dlq_ack_level(&source);
        Ok(LegacyRange {
            shard,
            end,
            delete: RangeDeleteReplicationTaskFromDlqRequest {
                source_cluster_name: source,
                request: RangeCompleteHistoryTasksRequest {
                    shard_id: id,
                    task_category: Category::REPLICATION,
                    inclusive_min_task_key: Key::immediate(ack.wrapping_add(1)),
                    exclusive_max_task_key: Key::immediate(end.wrapping_add(1)),
                    batch_size: 0,
                },
            },
        })
    }

    pub(super) async fn legacy_purge(
        &self,
        input: PurgeDlqMessagesRequest,
    ) -> std::result::Result<PurgeDlqMessagesResponse, Status> {
        self.legacy_range(
            input.shard_id,
            input.source_cluster,
            input.inclusive_end_message_id,
        )
        .await
        .map_err(|err| self.status(err))?
        .purge()
        .await
        .map_err(|err| self.status(err))?;
        Ok(PurgeDlqMessagesResponse {})
    }

    async fn legacy_page(
        &self,
        range: &LegacyRange,
        input: GetDlqMessagesRequest,
    ) -> std::result::Result<GetDlqMessagesResponse, Status> {
        let bounds = range.delete.request;
        let source = &range.delete.source_cluster_name;
        let page = range
            .shard
            .services()
            .execution_manager
            .get_replication_tasks_from_dlq(&GetReplicationTasksFromDlqRequest {
                source_cluster_name: source.clone(),
                request: GetHistoryTasksRequest {
                    shard_id: bounds.shard_id,
                    task_category: bounds.task_category,
                    inclusive_min_task_key: bounds.inclusive_min_task_key,
                    exclusive_max_task_key: bounds.exclusive_max_task_key,
                    batch_size: input.maximum_page_size,
                    next_page_token: input.next_page_token.into(),
                },
            })
            .await
            .map_err(|err| self.status(err.into()))?;
        let remote = self.clients.admin(source)?;
        let infos = page
            .tasks
            .into_iter()
            .map(descriptor)
            .collect::<Result<Vec<_>>>()
            .map_err(|err| self.status(err))?;
        let tasks = if infos.is_empty() {
            Vec::new()
        } else {
            remote
                .get_dlq_replication_messages(Request::new(
                    admin::GetDlqReplicationMessagesRequest {
                        task_infos: infos.clone(),
                    },
                ))
                .await?
                .into_inner()
                .replication_tasks
        };
        Ok(GetDlqMessagesResponse {
            r#type: input.r#type,
            replication_tasks: tasks,
            replication_tasks_info: infos,
            next_page_token: page.next_page_token.into(),
        })
    }

    pub(super) async fn legacy_read(
        &self,
        input: GetDlqMessagesRequest,
    ) -> std::result::Result<GetDlqMessagesResponse, Status> {
        let range = self
            .legacy_range(
                input.shard_id,
                input.source_cluster.clone(),
                input.inclusive_end_message_id,
            )
            .await
            .map_err(|err| self.status(err))?;
        self.legacy_page(&range, input).await
    }

    pub(super) async fn legacy_merge(
        &self,
        input: MergeDlqMessagesRequest,
    ) -> std::result::Result<MergeDlqMessagesResponse, Status> {
        let range = self
            .legacy_range(
                input.shard_id,
                input.source_cluster,
                input.inclusive_end_message_id,
            )
            .await
            .map_err(|err| self.status(err))?;
        let page = self
            .legacy_page(
                &range,
                GetDlqMessagesRequest {
                    maximum_page_size: input.maximum_page_size,
                    next_page_token: input.next_page_token,
                    ..Default::default()
                },
            )
            .await?;
        if page.replication_tasks.len() != page.replication_tasks_info.len() {
            return Err(Status::unavailable("incomplete replication DLQ response"));
        }
        let source = &range.delete.source_cluster_name;
        let remote = self.clients.admin(source)?;
        let engine = range.shard.engine().await.map_err(|err| self.status(err))?;
        let local = range.shard.services().clusters.current_cluster_name();
        if source == local && !page.replication_tasks.is_empty() {
            let persisted = self
                .legacy_batch(input.shard_id, page.replication_tasks_info.clone())
                .await
                .map_err(|err| self.status(err))?;
            if persisted != page.replication_tasks {
                return Err(Status::unavailable("replication DLQ replay mismatch"));
            }
        }
        for (task, info) in page
            .replication_tasks
            .into_iter()
            .zip(page.replication_tasks_info)
        {
            let Some(Attributes::HistoryTaskAttributes(history)) = task.attributes else {
                return Err(Status::unimplemented("non-history replication task"));
            };
            if task.source_task_id != info.task_id
                || history.namespace_id != info.namespace_id
                || history.workflow_id != info.workflow_id
                || history.run_id != info.run_id
            {
                return Err(Status::unavailable(
                    "replication DLQ task identity mismatch",
                ));
            }
            let count = range.shard.services().config.shard_count;
            if workflow_shard(&history.namespace_id, &history.workflow_id, count) != input.shard_id
            {
                return Err(Status::invalid_argument(
                    "replicated workflow belongs to another shard",
                ));
            }
            if source == local {
                continue;
            }
            let api = engine
                .workflows()
                .ok_or_else(|| Status::unimplemented("workflow engine not configured"))?;
            Box::pin(api.apply_stream_history(source, remote.as_ref(), history))
                .await
                .map_err(|err| self.status(err))?;
        }
        range.purge().await.map_err(|err| self.status(err))?;
        Ok(MergeDlqMessagesResponse {
            next_page_token: page.next_page_token,
        })
    }

    pub(super) async fn legacy_replication(
        &self,
        input: GetDlqReplicationMessagesRequest,
    ) -> std::result::Result<GetDlqReplicationMessagesResponse, Status> {
        let services = self.controller.services();
        if !services.clusters.is_global_namespace_enabled() {
            return Err(Status::unavailable(
                "The cluster has global namespace disabled. The operation is not supported.",
            ));
        }
        let mut groups = BTreeMap::<i32, Vec<_>>::new();
        for info in input.task_infos {
            let id = workflow_shard(
                &info.namespace_id,
                &info.workflow_id,
                services.config.shard_count,
            );
            groups.entry(id).or_default().push(info);
        }
        let mut replication_tasks = Vec::new();
        for (id, infos) in groups {
            match self.legacy_batch(id, infos).await {
                Ok(tasks) => replication_tasks.extend(tasks),
                Err(error) => tracing::warn!(%error, id, "failed to fetch DLQ replication tasks"),
            }
        }
        Ok(GetDlqReplicationMessagesResponse { replication_tasks })
    }

    async fn legacy_batch(
        &self,
        id: i32,
        infos: Vec<ReplicationTaskInfo>,
    ) -> Result<Vec<ReplicationTask>> {
        let shard = self.controller.shard(id)?;
        shard.engine().await?;
        let reader = HistoryReader { shard: &*shard };
        let mut tasks = Vec::new();
        for info in infos {
            if info.task_type != TaskType::ReplicationHistory as i32 {
                let sync =
                    super::replication_sync::convert(&*shard, info, crate::time::EPOCH).await?;
                tasks.push(sync.unwrap_or_default());
                continue;
            }
            let key = WorkflowKey::new(info.namespace_id, info.workflow_id, info.run_id);
            let history = HistoryReplication {
                first_event_id: info.first_event_id,
                next_event_id: info.next_event_id,
                version: info.version,
                new_run_id: String::new(),
                priority: Default::default(),
                target_clusters: Vec::new(),
                branch_token: Default::default(),
                new_run_branch_token: Default::default(),
            };
            tasks.push(
                reader
                    .read(key, history, info.task_id, crate::time::EPOCH)
                    .await?,
            );
        }
        Ok(tasks)
    }
}
