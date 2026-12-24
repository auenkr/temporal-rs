//! Timer and visibility executors share the host scheduler, never their shard state.
use std::collections::BTreeMap;
use std::sync::{Arc, Weak};

use async_trait::async_trait;
use temporal_common::clock::RealTimeSource;
use temporal_dynamicconfig::keys;
use temporal_history::queues::{
    DlqOptions, Executable, ExecuteResponse, Executor, Monitor, MonitorOptions, PriorityAssigner,
    QueueContext, QueueOptions, Rescheduler, TaskError,
};
use temporal_history::shard::ShardContext;
use temporal_history::tasks::{Category, TaskKind};
use temporal_persistence_visibility::{
    ManagerConfig, ManagerParams, new_manager,
    query::ChasmMapper,
    store::{ChasmRegistry, SearchAttributeSources},
};
use temporal_persistence_visibility_manager::{ClusterMetadataAdapter, VisibilityManager};
use temporal_searchattribute::{CachedManager, NamespaceMapperProvider};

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
    visibility: Arc<dyn VisibilityManager>,
    callbacks: Arc<super::callback::Delivery>,
}

impl Background {
    async fn process(&self, executable: &dyn Executable) -> Result<(), TaskError> {
        let task = executable.task();
        let shard = self.shard.upgrade().ok_or(TaskError::Retry)?;
        let engine = shard.engine().await?;
        let api = engine.workflows().ok_or(TaskError::Retry)?;
        match &task.kind {
            TaskKind::Chasm(t) if t.category == Category::OUTBOUND => {
                if let Some(invocation) = api.prepare_callback_invocation(task).await? {
                    let ns = shard
                        .services()
                        .namespaces
                        .by_id(&task.workflow_key.namespace_id)
                        .await?;
                    let outcome = self.callbacks.invoke(ns.name(), task, invocation).await?;
                    api.apply_callback_outcome(task, outcome).await?;
                }
            }
            TaskKind::ChasmPure { .. } => api.process_callback_backoff(task).await?,
            TaskKind::WorkflowTaskTimeout(timer) if !timer.in_memory => {
                api.process_timer(task).await?
            }
            TaskKind::UserTimer { .. } | TaskKind::WorkflowBackoff { .. } => {
                api.process_timer(task).await?
            }
            TaskKind::StartVisibility { .. }
            | TaskKind::UpsertVisibility
            | TaskKind::CloseVisibility { .. } => {
                api.process_visibility(task, self.visibility.as_ref())
                    .await?
            }
            _ => return Err(TaskError::DependencyNotCompleted),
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

pub(super) fn queues(
    shard: &Arc<dyn ShardContext>,
    transfer: QueueOptions,
    visibility: Arc<dyn VisibilityManager>,
    callbacks: Arc<super::callback::Delivery>,
) -> BTreeMap<Category, QueueOptions> {
    let executor = Arc::new(Background {
        shard: Arc::downgrade(shard),
        visibility,
        callbacks,
    });
    let mut queues = BTreeMap::new();
    for category in [Category::TIMER, Category::VISIBILITY, Category::OUTBOUND] {
        let base = &transfer.context;
        let (monitor, _) = Monitor::new(
            category.category_type,
            base.time.clone(),
            base.metrics.clone(),
            MonitorOptions {
                pending_tasks_critical_count: Arc::new(|| 0),
                reader_stuck_critical_attempts: Arc::new(|| 0),
                reader_stuck_shadow_mode: Arc::new(|| false),
                slice_count_critical_threshold: Arc::new(|| 0),
            },
        );
        let context = Arc::new(QueueContext {
            executor: executor.clone(),
            scheduler: base.scheduler.clone(),
            rescheduler: Arc::new(Rescheduler::new(
                base.scheduler.clone(),
                base.time.clone(),
                base.metrics.clone(),
                base.throttle.clone(),
            )),
            priorities: PriorityAssigner::ByTask {
                namespaces: base.namespaces.clone(),
                current_cluster: base.clusters.current_cluster_name().to_owned(),
            },
            time: base.time.clone(),
            metrics: base.metrics.clone(),
            namespaces: base.namespaces.clone(),
            clusters: base.clusters.clone(),
            names: base.names.clone(),
            throttle: base.throttle.clone(),
            dlq: DlqOptions {
                writer: base.dlq.writer.clone(),
                enabled: base.dlq.enabled.clone(),
                max_unexpected_attempts: base.dlq.max_unexpected_attempts.clone(),
                internal_errors: base.dlq.internal_errors.clone(),
                rules: base.dlq.rules.clone(),
            },
        });
        queues.insert(
            category,
            QueueOptions {
                context,
                monitor: Arc::new(monitor),
                batch_size: transfer.batch_size,
                max_pending: transfer.max_pending,
                poll_interval: transfer.poll_interval,
                compact: transfer.compact,
            },
        );
    }
    queues.insert(Category::TRANSFER, transfer);
    queues
}
