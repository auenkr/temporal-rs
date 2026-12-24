//! Timers, visibility, archival and the outbound queue. A kind without code here ends in the dead
//! letter queue.
use std::collections::BTreeMap;
use std::sync::{Arc, Weak};

use async_trait::async_trait;
use temporal_client::MatchingClient;
use temporal_common::clock::RealTimeSource;
use temporal_common::error::ServiceError;
use temporal_dynamicconfig::keys;
use temporal_history::error::Error;
use temporal_history::queues::{Executable, ExecuteResponse, Executor, QueueOptions, TaskError};
use temporal_history::shard::ShardContext;
use temporal_history::tasks::{Category, TaskKind};
use temporal_persistence_visibility::{
    ManagerConfig, ManagerParams, new_manager,
    query::ChasmMapper,
    store::{ChasmRegistry, SearchAttributeSources},
};
use temporal_persistence_visibility_manager::{ClusterMetadataAdapter, VisibilityManager};
use temporal_searchattribute::{CachedManager, NamespaceMapperProvider};

use super::queues::Host;
use crate::startup::Shared;

struct Workflows;

impl ChasmRegistry for Workflows {
    fn mapper(&self, _: u32) -> Option<Arc<dyn ChasmMapper>> {
        None
    }
}

pub(super) async fn visibility(shared: &Shared) -> Result<Arc<dyn VisibilityManager>, String> {
    let config = &shared.dynamic_config;
    let metadata = shared
        .persistence
        .cluster_metadata_manager()
        .map_err(|e| e.to_string())?;
    let provider = Arc::new(CachedManager::new(
        Arc::new(RealTimeSource),
        Arc::new(ClusterMetadataAdapter(metadata)),
        keys::FORCE_SEARCH_ATTRIBUTES_CACHE_REFRESH_ON_READ.get(config),
    ));
    let mappers = Arc::new(NamespaceMapperProvider::new(
        None,
        shared.namespaces.clone(),
        provider.clone(),
        "",
    ));
    let params = ManagerParams {
        attributes: SearchAttributeSources {
            types: provider,
            mappers,
        },
        namespaces: shared.namespaces.clone(),
        chasm: Arc::new(Workflows),
        custom_store: None,
        metrics: shared.metrics.clone(),
    };
    let limits = ManagerConfig {
        max_read_qps: keys::VISIBILITY_PERSISTENCE_MAX_READ_QPS.get(config),
        max_write_qps: keys::VISIBILITY_PERSISTENCE_MAX_WRITE_QPS.get(config),
        operator_rps_ratio: keys::OPERATOR_RPS_RATIO.get(config),
        slow_query_threshold: keys::VISIBILITY_PERSISTENCE_SLOW_QUERY_THRESHOLD.get(config),
        read_from_secondary: keys::ENABLE_READ_FROM_SECONDARY_VISIBILITY.get(config),
        shadow_read: keys::VISIBILITY_ENABLE_SHADOW_READ_MODE.get(config),
        secondary_writing_mode: keys::SECONDARY_VISIBILITY_WRITING_MODE.get(config),
    };
    new_manager(&shared.config.persistence, &params, &limits)
        .await
        .map_err(|e| e.to_string())
}

struct Background {
    shard: Weak<dyn ShardContext>,
    matching: Arc<dyn MatchingClient>,
    visibility: Arc<dyn VisibilityManager>,
}

impl Background {
    async fn process(&self, executable: &dyn Executable) -> Result<(), TaskError> {
        let task = executable.task();
        let shard = self.shard.upgrade().ok_or(TaskError::Retry)?;
        let engine = shard.engine().await?;
        let api = engine.workflows().ok_or(TaskError::Retry)?;
        match &task.kind {
            TaskKind::WorkflowTaskTimeout(_)
            | TaskKind::ActivityTimeout { .. }
            | TaskKind::UserTimer { .. }
            | TaskKind::WorkflowBackoff { .. } => api.process_timer(task).await?,
            TaskKind::ActivityRetry { .. } => {
                if let Some(request) = api.prepare_activity_retry(task).await? {
                    self.matching
                        .add_activity_task(tonic::Request::new(request))
                        .await
                        .map_err(ServiceError::from)?;
                }
            }
            TaskKind::WorkflowRunTimeout { .. } => api.time_out_run(task).await?,
            TaskKind::WorkflowExecutionTimeout { .. } => api.time_out_execution(task).await?,
            TaskKind::DeleteHistoryEvent { .. } => api.delete_after_retention(task).await?,
            TaskKind::ArchiveExecution { .. } => api.archive_execution(task).await?,
            TaskKind::DeleteVisibility { .. } => {
                api.delete_visibility(task, self.visibility.as_ref())
                    .await?
            }
            TaskKind::StartVisibility { .. }
            | TaskKind::UpsertVisibility
            | TaskKind::CloseVisibility { .. } => {
                api.process_visibility(task, self.visibility.as_ref())
                    .await?
            }
            _ => return Err(Error::NotPorted("background task kind").into()),
        }
        Ok(())
    }
}

#[async_trait]
impl Executor for Background {
    async fn execute(&self, executable: &dyn Executable) -> ExecuteResponse {
        ExecuteResponse {
            metric_tags: vec![],
            executed_as_active: true,
            result: self.process(executable).await,
        }
    }
}

/// All queues of the shard. Each category that the shard persists needs one, even if it has no
/// executor yet: a task without a queue would be lost without a word.
pub(super) fn queues(
    host: &Host,
    shard: &Arc<dyn ShardContext>,
    transfer: Arc<dyn Executor>,
    matching: Arc<dyn MatchingClient>,
    visibility: Arc<dyn VisibilityManager>,
) -> BTreeMap<Category, QueueOptions> {
    let background: Arc<dyn Executor> = Arc::new(Background {
        shard: Arc::downgrade(shard),
        matching,
        visibility,
    });
    let timer = host.by_active_cluster(shard, background.clone());
    let mut executors = vec![
        (Category::TRANSFER, host.by_active_cluster(shard, transfer)),
        (Category::TIMER, timer.clone()),
        (Category::MEMORY_TIMER, timer.clone()),
        (Category::OUTBOUND, timer),
        (Category::VISIBILITY, background.clone()),
    ];
    let categories = &shard.services().categories;
    if categories.get(Category::ARCHIVAL.id).is_some() {
        executors.push((Category::ARCHIVAL, background));
    }
    executors
        .into_iter()
        .map(|(category, executor)| (category, host.options(shard, category, executor)))
        .collect()
}
