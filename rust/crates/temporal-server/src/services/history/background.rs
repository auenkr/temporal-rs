//! Timers, visibility, archival and the outbound queue. A kind without code here ends in the dead
//! letter queue.
use std::collections::BTreeMap;
use std::sync::{Arc, Weak};

use async_trait::async_trait;
use temporal_client::MatchingClient;
use temporal_common::clock::RealTimeSource;
use temporal_dynamicconfig::{Collection, keys};
use temporal_history::engine::WorkflowApi;
use temporal_history::engine::callback::CallbackOutcome;
use temporal_history::error::Error;
use temporal_history::queues::{Executable, ExecuteResponse, Executor, QueueOptions, TaskError};
use temporal_history::shard::ShardContext;
use temporal_history::tasks::{Category, Task, TaskKind};
use temporal_persistence_visibility::{
    ManagerConfig, ManagerParams, new_manager_with_dynamic_config,
    query::ChasmMapper,
    store::{ChasmRegistry, SearchAttributeSources},
};
use temporal_persistence_visibility_manager::{ClusterMetadataAdapter, VisibilityManager};
use temporal_searchattribute::{CachedManager, NamespaceMapperProvider};

use super::dispatch;
use super::queues::Host;
use super::worker_commands;
use crate::startup::Shared;

struct Workflows;

impl ChasmRegistry for Workflows {
    fn mapper(&self, _: u32) -> Option<Arc<dyn ChasmMapper>> {
        None
    }
}

pub(super) async fn visibility(
    shared: &Shared,
    target: Option<(&str, super::ElasticsearchVisibility)>,
    executions: Arc<super::executions::ShardExecutions>,
) -> Result<
    (
        Arc<dyn VisibilityManager>,
        temporal_validation::search_attributes::Translator,
    ),
    String,
> {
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
        shared
            .config
            .persistence
            .visibility_store_config()
            .elasticsearch
            .map_or_else(String::new, |es| es.visibility_index().to_owned()),
    ));
    let mut params = ManagerParams {
        attributes: SearchAttributeSources {
            types: provider.clone(),
            mappers: mappers.clone(),
        },
        namespaces: shared.namespaces.clone(),
        chasm: Arc::new(Workflows),
        custom_store: None,
        executions: Some(executions.clone()),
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
    let manager = if let Some((index, target)) = target {
        params.attributes = target.attributes;
        let primary = if shared
            .config
            .persistence
            .visibility_store_config()
            .sql
            .is_some()
        {
            Some(
                new_manager_with_dynamic_config(
                    &shared.config.persistence,
                    &params,
                    &limits,
                    config,
                )
                .await
                .map_err(|e| e.to_string())?,
            )
        } else {
            None
        };
        let search = temporal_persistence_visibility::elasticsearch::new_workflow_manager(
            index.into(),
            target.processor.with_executions(Some(executions)),
            target.ack_timeout,
            target.http,
            &params,
            &limits,
        )
        .await;
        if let Some(primary) = primary {
            Arc::new(temporal_persistence_visibility::DualManager::new(
                primary,
                search,
                limits.read_from_secondary.clone(),
                limits.secondary_writing_mode.clone(),
                limits.shadow_read.clone(),
            )) as Arc<dyn VisibilityManager>
        } else {
            search
        }
    } else {
        new_manager_with_dynamic_config(&shared.config.persistence, &params, &limits, config)
            .await
            .map_err(|e| e.to_string())?
    };
    let translator = temporal_validation::search_attributes::Translator {
        provider: params.attributes.types,
        mappers: params.attributes.mappers,
        visibility: manager.clone(),
    };
    Ok((manager, translator))
}

struct Background {
    authorizer: Arc<dyn temporal_common::authorization::Authorizer>,
    shard: Weak<dyn ShardContext>,
    /// For activity retries, which the queue repeats. The outbound queue and CHASM use the other one.
    raw_matching: Arc<dyn MatchingClient>,
    matching: Arc<dyn MatchingClient>,
    visibility: Arc<dyn VisibilityManager>,
    config: Arc<Collection>,
    callbacks: Arc<super::callback::Delivery>,
    endpoints: temporal_persistence::manager::NexusEndpointManager,
}

impl Background {
    /// A callback that has to be tried again counts against its destination, although the task is
    /// done: a timer brings the next attempt.
    async fn deliver_callback(
        &self,
        shard: &dyn ShardContext,
        api: &WorkflowApi,
        task: &Task,
    ) -> Result<(), TaskError> {
        let Some(invocation) = api.prepare_callback_invocation(task).await? else {
            return Ok(());
        };
        let namespaces = &shard.services().namespaces;
        let namespace = namespaces.by_id(&task.workflow_key.namespace_id).await?;
        let outcome = self
            .callbacks
            .invoke(namespace.name(), task, invocation)
            .await?;
        let down = match &outcome {
            CallbackOutcome::Retryable(message) => Some(message.clone()),
            _ => None,
        };
        let saved = api.apply_callback_outcome(task, outcome).await;
        match down {
            Some(message) => {
                let error = saved.err().map(TaskError::from);
                Err(TaskError::destination_down(message, error))
            }
            None => saved.map_err(TaskError::from),
        }
    }

    async fn process(&self, executable: &dyn Executable) -> Result<(), TaskError> {
        let task = executable.task();
        let shard = self.shard.upgrade().ok_or(TaskError::Retry)?;
        if let TaskKind::WorkerCommands {
            commands,
            control_task_queue,
        } = &task.kind
        {
            let services = shard.services();
            let namespace_id = &task.workflow_key.namespace_id;
            let namespace = services.namespaces.by_id(namespace_id).await.ok();
            let dispatch = worker_commands::Dispatch {
                matching: self.matching.as_ref(),
                config: &self.config,
                metrics: &services.metrics,
                namespace_id,
                namespace: namespace.as_ref().map_or("", |namespace| namespace.name()),
            };
            return dispatch
                .send(control_task_queue, commands, executable.attempt())
                .await;
        }
        let engine = shard.engine().await?;
        let api = engine.workflows().ok_or(TaskError::Retry)?;
        match &task.kind {
            TaskKind::StateMachineTimer { .. } => api.process_machine_timers(task).await?,
            TaskKind::StateMachineOutbound { info, .. }
                if matches!(
                    info.r#type.as_str(),
                    "nexusoperations.Invocation" | "nexusoperations.Cancelation"
                ) =>
            {
                let namespace = shard
                    .services()
                    .namespaces
                    .by_id(&task.workflow_key.namespace_id)
                    .await?;
                if !namespace.is_active_in(&shard.current_cluster_name()) {
                    return Err(TaskError::Retry);
                }
                let started = tokio::time::Instant::now();
                if let Some(request) = api.load_nexus_request(task).await? {
                    let outcome = super::nexus_cancel::dispatch(
                        super::nexus_cancel::DispatchClients {
                            workflow_endpoint: Some(request.endpoint.clone()),
                            matching: self.matching.as_ref(),
                            endpoints: &self.endpoints,
                            http: &self.callbacks.http,
                        },
                        &self.config,
                        namespace.as_ref(),
                        shard.as_ref(),
                        self.authorizer.as_ref(),
                        started,
                        request.into_delivery()?,
                    )
                    .await?;
                    api.save_workflow_nexus_delivery(task, outcome).await?;
                }
            }
            TaskKind::WorkflowTaskTimeout(_)
            | TaskKind::ActivityTimeout { .. }
            | TaskKind::TimeSkippingFastForward { .. }
            | TaskKind::UserTimer { .. }
            | TaskKind::WorkflowBackoff { .. } => api.process_timer(task).await?,
            TaskKind::ActivityRetry { .. } => {
                if let Some(request) = api.prepare_activity_retry(task).await? {
                    dispatch::activity_task(api, self.raw_matching.as_ref(), request).await?;
                }
            }
            #[cfg(feature = "eval-scheduler-chain")]
            TaskKind::Chasm(c)
                if c.category == Category::OUTBOUND
                    && c.destination == "http://127.0.0.1:7233"
                    && c.info.path == ["Invoker"] =>
            {
                api.process_scheduler_outbound(task, None, None).await?
            }
            TaskKind::Chasm(chasm)
                if chasm.category == Category::OUTBOUND
                    && temporal_history::engine::nexus_cancel::is_delivery(chasm) =>
            {
                // Go starts the outbound task budget before loading the component.
                let started = tokio::time::Instant::now();
                if let Some(delivery) = api.prepare_operation_delivery(task).await? {
                    let namespace = shard
                        .services()
                        .namespaces
                        .by_id(&task.workflow_key.namespace_id)
                        .await?;
                    let outcome = super::nexus_cancel::dispatch(
                        super::nexus_cancel::DispatchClients {
                            workflow_endpoint: None,
                            matching: self.matching.as_ref(),
                            endpoints: &self.endpoints,
                            http: &self.callbacks.http,
                        },
                        &self.config,
                        namespace.as_ref(),
                        shard.as_ref(),
                        self.authorizer.as_ref(),
                        started,
                        delivery,
                    )
                    .await?;
                    api.save_operation_delivery(task, outcome).await?;
                }
            }
            TaskKind::Chasm(_) if WorkflowApi::is_namespace_peer(task) => {
                api.process_namespace_peer(task).await?
            }
            TaskKind::Chasm(chasm)
                if chasm.category == Category::TIMER && WorkflowApi::is_namespace_apply(task) =>
            {
                api.process_namespace_apply(task).await?
            }
            TaskKind::Chasm(chasm) if chasm.category == Category::OUTBOUND => {
                self.deliver_callback(shard.as_ref(), api, task).await?;
            }
            TaskKind::Chasm(chasm)
                if chasm.category == Category::TIMER
                    && WorkflowApi::is_standalone_dispatch(task) =>
            {
                if let Some(request) = api.prepare_standalone_dispatch(task).await? {
                    dispatch::activity_task(api, self.matching.as_ref(), request).await?;
                }
            }
            TaskKind::ChasmPure { .. } => api.process_chasm_timer(task).await?,
            TaskKind::WorkflowRunTimeout { .. } => api.time_out_run(task).await?,
            TaskKind::WorkflowExecutionTimeout { .. } => api.time_out_execution(task).await?,
            TaskKind::DeleteHistoryEvent { .. } => api.delete_after_retention(task).await?,
            TaskKind::ArchiveExecution { .. } => {
                api.archive_execution(task, Some(self.visibility.as_ref()))
                    .await?
            }
            TaskKind::DeleteVisibility { .. } => {
                api.delete_visibility(task, self.visibility.as_ref())
                    .await?
            }
            TaskKind::Chasm(c) if c.category == Category::VISIBILITY => {
                api.process_visibility(task, self.visibility.as_ref())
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
#[allow(clippy::too_many_arguments)]
pub(super) fn queues(
    host: &Host,
    shard: &Arc<dyn ShardContext>,
    transfer: Arc<dyn Executor>,
    raw_matching: Arc<dyn MatchingClient>,
    matching: Arc<dyn MatchingClient>,
    visibility: Arc<dyn VisibilityManager>,
    callbacks: Arc<super::callback::Delivery>,
    endpoints: temporal_persistence::manager::NexusEndpointManager,
) -> BTreeMap<Category, QueueOptions> {
    let background: Arc<dyn Executor> = Arc::new(Background {
        authorizer: host.authorizer.clone(),
        shard: Arc::downgrade(shard),
        raw_matching,
        matching,
        visibility,
        config: host.config.clone(),
        callbacks,
        endpoints,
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
