//! History service and shared shard controller wiring.
mod background;
mod callback;
mod dispatch;
mod heartbeat;
mod preallocated_search_attributes;
use std::sync::Arc;

use temporal_client::Retryable;
use temporal_common::backoff::policies;
use temporal_common::clock::RealTimeSource;
use temporal_common::error::ServiceError;
use temporal_config::ARCHIVAL_ENABLED;
use temporal_dynamicconfig::keys;
use temporal_history::events::EventCache;
use temporal_history::shard::{
    Config, Controller, EngineFactory, ShardContext, ShardImplFactory, ShardServices,
};
use temporal_history::tasks::{Category, CategoryRegistry};
use temporal_membership::{Monitor, ServiceName};
use temporal_namespace::archival::ArchivalMetadata;

pub type ShardController = Controller<ShardImplFactory>;

/// Creates the controller before the node joins the membership ring. Start it from
/// `Service::start`, but wait for initial acquisition only after joining the ring.
pub fn shard_controller(
    shared: &Shared,
    engine_factory: Arc<dyn EngineFactory>,
) -> Result<Arc<ShardController>, String> {
    if shared.name != ServiceName::History {
        return Err(format!("cannot start history shards on {}", shared.name));
    }
    let persistence = &shared.config.persistence;
    if persistence.num_history_shards <= 0 {
        return Err("history requires a positive number of shards".into());
    }
    let resolver = shared
        .monitor
        .resolver(ServiceName::History)
        .map_err(|e| e.to_string())?;
    let shard_manager = shared
        .persistence
        .shard_manager()
        .map_err(|e| e.to_string())?;
    let execution_manager = shared
        .persistence
        .execution_manager()
        .map_err(|e| e.to_string())?;
    let dc = &shared.dynamic_config;
    let config = Config::new(dc, persistence.num_history_shards);
    let time_source = Arc::new(RealTimeSource);
    let host_event_cache = keys::ENABLE_HOST_LEVEL_EVENTS_CACHE.get(dc).get().then(|| {
        Arc::new(EventCache::new(
            Arc::new(execution_manager.clone()),
            time_source.clone(),
            shared.metrics.clone(),
            keys::EVENTS_HOST_LEVEL_CACHE_MAX_SIZE_BYTES.get(dc).get(),
            config.events_cache_ttl.get(),
            false,
        ))
    });
    let mut categories = CategoryRegistry::default();
    let archival = &shared.config.archival;
    if archival.history.state == ARCHIVAL_ENABLED || archival.visibility.state == ARCHIVAL_ENABLED {
        categories.add(Category::ARCHIVAL);
    }
    let services = ShardServices {
        config: config.clone(),
        time_source,
        metrics: shared.metrics.clone(),
        namespaces: shared.namespaces.clone(),
        clusters: shared.cluster.clone(),
        categories,
        shard_manager,
        execution_manager,
        host_event_cache,
        engine_factory,
        host_identity: shared.host.address().to_owned(),
        serialize_writes: persistence
            .data_stores
            .get(&persistence.default_store)
            .is_some_and(|store| store.cassandra.is_some()),
    };
    Ok(Controller::new(
        config,
        ShardImplFactory::new(Arc::new(services)),
        resolver,
        shared.host.clone(),
        &shared.metrics,
    ))
}
mod executions;
mod nexus_cancel;
mod queues;
mod replication;
mod schedulers;
mod transfer;
mod worker_commands;
use async_trait::async_trait;
use temporal_history::engine::WorkflowApi;
use temporal_history::handler::{ActivityProgress, HistoryHandler, WorkflowEngineFactory};
use temporal_history::workflow::cache::Cache;
use temporal_proto::temporal::server::api::historyservice::v1::history_service_server::HistoryServiceServer;
use tonic::service::Routes;
use tonic_health::server::{HealthReporter, health_reporter};

use crate::startup::{Listener, Service, Shared};

type Rpc = HistoryServiceServer<HistoryHandler>;
const GO_HEALTH: &str = "temporal.api.workflowservice.v1.HistoryService";

struct History {
    replication: replication::Receiver,
    readiness: tokio::sync::Mutex<Option<tokio::task::JoinHandle<()>>>,
    schedulers: Arc<schedulers::Schedulers>,
    visibility: Arc<dyn temporal_persistence_visibility_manager::VisibilityManager>,
    search_attributes: Arc<dyn temporal_searchattribute::Provider>,
    /// Maps search attributes in the background.
    registration: tokio::sync::Mutex<Option<tokio::task::JoinHandle<()>>>,
    monitor: Arc<dyn Monitor>,
    controller: Arc<Controller<ShardImplFactory>>,
    health: HealthReporter,
    routes: Routes,
}

pub async fn build(shared: &Shared) -> Result<Box<dyn Service>, String> {
    assemble(shared, None).await.map(|(service, _)| service)
}

/// Explicit single-index History wiring for embedders. The caller supplies the
/// transports and search attribute sources for the configured visibility store.
pub struct ElasticsearchVisibility {
    pub processor: temporal_persistence_visibility::elasticsearch::BulkProcessor,
    pub http: temporal_persistence_visibility::elasticsearch::HttpBulkTransport,
    pub ack_timeout: temporal_common::go::Duration,
    pub attributes: temporal_persistence_visibility::store::SearchAttributeSources,
}

/// The normal History lifecycle owns the queue, schedulers and visibility manager.
/// The returned controller allows the embedder to observe acquisition and drain.
pub async fn build_with_elasticsearch(
    shared: &Shared,
    target: ElasticsearchVisibility,
) -> Result<(Box<dyn Service>, Arc<ShardController>), String> {
    let persistence = &shared.config.persistence;
    let store = persistence
        .data_stores
        .get(&persistence.visibility_store)
        .ok_or("missing visibility store")?;
    let es = store
        .elasticsearch
        .as_ref()
        .ok_or("History Elasticsearch requires an Elasticsearch visibility store")?;
    if store.sql.is_some()
        || store.cassandra.is_some()
        || store.custom_data_store_config.is_some()
        || !persistence.secondary_visibility_store.is_empty()
        || !es.secondary_visibility_index().is_empty()
    {
        return Err(
            "History Elasticsearch requires a single Elasticsearch visibility store".into(),
        );
    }
    es.validate().map_err(|e| e.to_string())?;
    assemble(shared, Some((es.visibility_index(), target))).await
}

/// Explicitly pair a configured SQL primary with an injected Elasticsearch secondary.
/// Ordinary configuration disallows mixed store types. The dynamic writing mode
/// still defaults to `off`, and reads default to the SQL primary.
pub async fn build_with_elasticsearch_secondary(
    shared: &Shared,
    secondary: &temporal_config::elasticsearch::Config,
    target: ElasticsearchVisibility,
) -> Result<(Box<dyn Service>, Arc<ShardController>), String> {
    let persistence = &shared.config.persistence;
    let primary = persistence.visibility_store_config();
    if primary.sql.is_none()
        || primary.elasticsearch.is_some()
        || primary.cassandra.is_some()
        || primary.custom_data_store_config.is_some()
        || !persistence.secondary_visibility_store.is_empty()
        || !secondary.secondary_visibility_index().is_empty()
    {
        return Err("History requires a SQL primary and one Elasticsearch secondary".into());
    }
    secondary.validate().map_err(|e| e.to_string())?;
    assemble(shared, Some((secondary.visibility_index(), target))).await
}

async fn assemble(
    shared: &Shared,
    target: Option<(&str, ElasticsearchVisibility)>,
) -> Result<(Box<dyn Service>, Arc<ShardController>), String> {
    let resolver = shared
        .monitor
        .resolver(ServiceName::History)
        .map_err(|e| e.to_string())?;
    let count = shared.config.persistence.num_history_shards;
    if count <= 0 {
        return Err("History needs a positive shard count".into());
    }
    let dynamic = &shared.dynamic_config;
    let ttl = keys::HISTORY_CACHE_TTL.get(dynamic).get();
    let bytes = keys::HISTORY_CACHE_SIZE_BASED_LIMIT.get(dynamic).get();
    let capacity = if bytes {
        keys::HISTORY_CACHE_HOST_LEVEL_MAX_SIZE_BYTES
            .get(dynamic)
            .get()
    } else {
        keys::HISTORY_CACHE_HOST_LEVEL_MAX_SIZE.get(dynamic).get()
    };
    // Each shard has its own lock table. Allow concurrent current/run locks.
    let capacity = (capacity / i64::from(count)).max(if bytes { 1024 * 1024 } else { 2 });
    let executions = Arc::new(executions::ShardExecutions::default());
    let (visibility, translator) =
        background::visibility(shared, target, executions.clone()).await?;
    let search_attributes = translator.provider.clone();
    let search = Arc::new(temporal_history::engine::HistorySearchAttributes::new(
        dynamic,
        translator,
        shared.metrics.clone(),
    ));
    let host = queues::Host::new(shared)?;
    let writer = host.writer.clone();
    let (schedulers, engines) = transfer::build(shared, host, visibility.clone())?;
    let chasm = keys::ENABLE_CHASM.get(dynamic);
    let callbacks = keys::ENABLE_CHASM_CALLBACKS.get(dynamic);
    let update_callbacks = keys::ENABLE_WORKFLOW_UPDATE_CALLBACKS.get(dynamic);
    let mirror_ids = keys::history::ENABLE_UPDATE_CALLBACK_REQUEST_ID_MIRRORING.get(dynamic);
    let callback_count = keys::callback::MAX_PER_EXECUTION.get(dynamic);
    let callback_size = keys::callback::TOTAL_MAX_SIZE_PER_EXECUTION.get(dynamic);
    let on_start = keys::ENABLE_CHASM_WORKFLOW_ROOT_ON_START.get(dynamic);
    let archive_delay = keys::ARCHIVAL_PROCESSOR_ARCHIVE_DELAY.get(dynamic);
    let retention_jitter = keys::RETENTION_TIMER_JITTER_DURATION.get(dynamic);
    let execution_timer = keys::ENABLE_WORKFLOW_EXECUTION_TIMEOUT_TIMER.get(dynamic);
    let retry_stamp = keys::ENABLE_ACTIVITY_RETRY_STAMP_INCREMENT.get(dynamic);
    let failure_warn = keys::MUTABLE_STATE_ACTIVITY_FAILURE_SIZE_LIMIT_WARN.get(dynamic);
    let failure_error = keys::MUTABLE_STATE_ACTIVITY_FAILURE_SIZE_LIMIT_ERROR.get(dynamic);
    let total_warn = keys::MUTABLE_STATE_ACTIVITY_FAILURE_TOTAL_SIZE_LIMIT_WARN.get(dynamic);
    let total_error = keys::MUTABLE_STATE_ACTIVITY_FAILURE_TOTAL_SIZE_LIMIT_ERROR.get(dynamic);
    let cancel_worker_command = keys::ENABLE_CANCEL_ACTIVITY_WORKER_COMMAND.get(dynamic);
    let skip = keys::WORKFLOW_TIME_SKIPPING_ENABLED.get(dynamic);
    let max_skip = keys::TIME_SKIPPING_MAX_ACCUMULATED_DURATION.get(dynamic);
    let transitions = keys::ENABLE_TRANSITION_HISTORY.get(dynamic);
    let initial = keys::callback::RETRY_POLICY_INITIAL_INTERVAL.get(dynamic);
    let maximum = keys::callback::RETRY_POLICY_MAXIMUM_INTERVAL.get(dynamic);
    let tweakables = keys::scheduler::CURRENT_TWEAKABLES.get(dynamic);
    let schedule_retry_initial = keys::scheduler::RETRY_POLICY_INITIAL_INTERVAL.get(dynamic);
    let schedule_retry_maximum = keys::scheduler::RETRY_POLICY_MAXIMUM_INTERVAL.get(dynamic);
    let update_config = shared.dynamic_config.clone();
    let history_provider =
        temporal_persistence::archival::HistoryProvider::register(&shared.config.archival.history)
            .map_err(|error| error.to_string())?;
    let visibility_provider = temporal_persistence::archival::VisibilityProvider::register(
        &shared.config.archival.visibility,
    )
    .map_err(|error| error.to_string())?;
    let archival = ArchivalMetadata::new(
        dynamic,
        &shared.config.archival,
        &shared.config.namespace_defaults.archival,
    )?;
    let matching = shared.matching().map_err(|e| e.to_string())?;
    let heartbeat = heartbeat::notifier(matching.clone(), dynamic, shared.metrics.clone());
    let extended = keys::RETRY_UNBOUNDED_ON_SYSTEM_RESOURCE_EXHAUSTED.get(dynamic);
    let reactivation_client = Retryable::new(
        shared.clients.history(),
        policies::history_client(move || extended.get()),
        ServiceError::is_client_transient,
    );
    let reset_versions = Arc::new(
        temporal_history::engine::reset_versions::ResetVersions::new(
            matching.clone(),
            Arc::new(reactivation_client),
            dynamic,
            &shared.metrics,
        ),
    );
    let replication_clients = shared.clients.clone();
    let metadata = shared
        .persistence
        .metadata_manager()
        .map_err(|e| e.to_string())?;
    let factory = WorkflowEngineFactory {
        queues: engines,
        workflows: move |shard: &Arc<dyn ShardContext>| {
            let services = shard.services();
            let cache = Cache::with_options(
                shard.shard_id(),
                capacity,
                ttl,
                bytes,
                services.time_source.clone(),
                services.metrics.clone(),
            )
            .with_heartbeat_notifier(heartbeat.clone());
            let namespaces = services.namespaces.clone();
            let chasm = chasm.clone();
            let callbacks = callbacks.clone();
            let update_callbacks = update_callbacks.clone();
            let mirror_ids = mirror_ids.clone();
            let callback_count = callback_count.clone();
            let callback_size = callback_size.clone();
            let on_start = on_start.clone();
            let archival = archival.clone();
            let archive_delay = archive_delay.clone();
            let retention_jitter = retention_jitter.clone();
            let execution_timer = execution_timer.clone();
            let retry_stamp = retry_stamp.clone();
            let failure_warn = failure_warn.clone();
            let failure_error = failure_error.clone();
            let total_warn = total_warn.clone();
            let total_error = total_error.clone();
            let cancel_worker_command = cancel_worker_command.clone();
            let skip = skip.clone();
            let max_skip = max_skip.clone();
            let transitions = transitions.clone();
            let initial = initial.clone();
            let maximum = maximum.clone();
            let tweakables = tweakables.clone();
            let schedule_retry_initial = schedule_retry_initial.clone();
            let schedule_retry_maximum = schedule_retry_maximum.clone();
            WorkflowApi::new(shard, cache, update_config.clone(), move |id| {
                let entry = namespaces.cached(temporal_namespace::Lookup::Id(id));
                let name = entry.as_ref().map_or("", |ns| ns.name());
                let tweakables = tweakables.value(name);
                temporal_history::workflow::mutable_state::Settings {
                    callback_retry_initial: initial.get(),
                    callback_retry_max: maximum.get(),
                    chasm_workflow_root_on_start: chasm.value(name) && on_start.value(name),
                    chasm_callbacks: callbacks.value(name),
                    workflow_update_callbacks: chasm.value(name) && update_callbacks.value(name),
                    mirror_update_callback_ids: mirror_ids.value(name),
                    callback_max_count: callback_count.value(name),
                    callback_max_size: callback_size.value(name),
                    history_archival_configured: archival.history.is_enabled(),
                    visibility_archival_configured: archival.visibility.is_enabled(),
                    archival_processor_archive_delay: archive_delay.get(),
                    retention_timer_jitter_duration: retention_jitter.get(),
                    enable_workflow_execution_timeout_timer: execution_timer.get(),
                    enable_activity_retry_stamp_increment: retry_stamp.get(),
                    activity_failure_size_limit_warn: failure_warn.value(name).max(0) as usize,
                    activity_failure_size_limit_error: failure_error.value(name).max(0) as usize,
                    activity_failure_total_size_limit_warn: total_warn.value(name).max(0) as usize,
                    activity_failure_total_size_limit_error: total_error.value(name).max(0)
                        as usize,
                    enable_cancel_activity_worker_command: cancel_worker_command.value(name),
                    time_skipping_enabled: skip.value(name),
                    max_skip: max_skip.get(),
                    schedule_default_catchup_window: tweakables.default_catchup_window,
                    schedule_min_catchup_window: tweakables.min_catchup_window,
                    schedule_max_buffer_size: tweakables.max_buffer_size,
                    schedule_max_actions_per_execution: tweakables.max_actions_per_execution,
                    schedule_retry_initial_interval: schedule_retry_initial.get(),
                    schedule_retry_maximum_interval: schedule_retry_maximum.get(),
                    enable_transition_history: transitions.value(name),
                    ..Default::default()
                }
            })
            .with_history_provider(history_provider.clone())
            .with_visibility_provider(visibility_provider.clone())
            .with_search_attributes(search.clone())
            .with_reset_versions(reset_versions.clone())
            .with_replication_clients(replication_clients.clone())
            .with_namespace_metadata(metadata.clone())
        },
    };
    let controller = shard_controller(shared, Arc::new(factory))?;
    executions.follow(&controller);
    schedulers.follow_shards(controller.shard_count(), count)?;
    let (health, reporter) = health_reporter();
    // Query the very same in-process health service exposed on the listener.
    let probe = reporter.clone();
    let deep = temporal_history::handler::health::DeepHealth::new(
        shared.dynamic_config.clone(),
        shared.persistence.health_signals.clone(),
        shared.metrics.clone(),
    );
    let handler = HistoryHandler {
        activity_progress: Arc::new(ActivityProgress::new(&shared.dynamic_config)),
        deep,
        grpc_health: Box::new(move || {
            let mut client = tonic_health::pb::health_client::HealthClient::new(probe.clone());
            Box::pin(async move {
                let response = client
                    .check(tonic_health::pb::HealthCheckRequest {
                        service: GO_HEALTH.into(),
                    })
                    .await?;
                Ok(response.into_inner().status().as_str_name())
            })
        }),
        visibility: visibility.clone(),
        nexus_endpoints: shared
            .persistence
            .nexus_endpoint_manager()
            .map_err(|e| e.to_string())?,
        clients: shared.clients.clone(),
        matching,
        dynamic_config: shared.dynamic_config.clone(),
        controller: controller.clone(),
        task_queues: shared
            .persistence
            .history_task_queue_manager()
            .map_err(|e| e.to_string())?,
        current_host: shared.host.address().to_owned(),
        owner: Box::new(move |id| {
            resolver
                .lookup(&id.to_string())
                .ok()
                .map(|host| host.address().to_owned())
        }),
    };
    let handler = Arc::new(handler);
    use temporal_proto::temporal::server::chasm::lib::scheduler::proto::v1::scheduler_service_server::SchedulerServiceServer;
    let concurrency = temporal_history::handler::concurrency::Handler::new(handler.clone());
    use temporal_proto::temporal::server::chasm::lib::flowcontrol::proto::v1::concurrency_service_server::ConcurrencyServiceServer;
    use temporal_proto::temporal::server::chasm::lib::nexusoperation::proto::v1::nexus_operation_service_server::NexusOperationServiceServer;
    use temporal_proto::temporal::server::chasm::lib::activity::proto::v1::activity_service_server::ActivityServiceServer;
    use temporal_proto::temporal::server::chasm::lib::worker::proto::v1::worker_service_server::WorkerServiceServer;
    let routes = Routes::new(reporter)
        .add_service(
            WorkerServiceServer::from_arc(handler.clone())
                .accept_compressed(tonic::codec::CompressionEncoding::Gzip),
        )
        .add_service(
            temporal_proto::temporal::server::chasm::lib::namespacereplication::proto::v1::namespace_replication_service_server::NamespaceReplicationServiceServer::from_arc(handler.clone())
                .accept_compressed(tonic::codec::CompressionEncoding::Gzip),
        )
        .add_service(
            ActivityServiceServer::from_arc(handler.clone())
                .accept_compressed(tonic::codec::CompressionEncoding::Gzip),
        )
        .add_service(
            NexusOperationServiceServer::from_arc(handler.clone())
                .accept_compressed(tonic::codec::CompressionEncoding::Gzip),
        )
        .add_service(
            SchedulerServiceServer::from_arc(handler.clone())
                .accept_compressed(tonic::codec::CompressionEncoding::Gzip),
        )
        .add_service(
            ConcurrencyServiceServer::new(concurrency)
                .accept_compressed(tonic::codec::CompressionEncoding::Gzip),
        )
        .add_service(
            Rpc::from_arc(handler).accept_compressed(tonic::codec::CompressionEncoding::Gzip),
        );
    Ok((
        Box::new(History {
            replication: replication::Receiver {
                writer,
                clients: shared.clients.clone(),
                clusters: shared.cluster.clone(),
                config: shared.dynamic_config.clone(),
                shards: count,
            },
            readiness: Default::default(),
            schedulers,
            visibility,
            search_attributes,
            registration: Default::default(),
            monitor: shared.monitor.clone(),
            controller: controller.clone(),
            health,
            routes,
        }),
        controller,
    ))
}

#[async_trait]
impl Service for History {
    fn routes(&self) -> Routes {
        self.routes.clone()
    }

    fn listener(&self) -> Listener {
        Listener::Internode
    }

    fn join_delay(&self) -> std::time::Duration {
        keys::HISTORY_STARTUP_MEMBERSHIP_JOIN_DELAY
            .get(&self.replication.config)
            .get()
            .to_std()
    }

    async fn start(&self) -> Result<(), String> {
        self.schedulers.start();
        if let Err(error) = self.controller.start() {
            self.schedulers.stop().await;
            self.visibility.close().await;
            return Err(error.to_string());
        }
        let registration = preallocated_search_attributes::register(
            self.visibility.clone(),
            self.search_attributes.clone(),
        );
        *self.registration.lock().await = Some(tokio::spawn(registration));
        self.health.set_not_serving::<Rpc>().await;
        self.health
            .set_service_status(GO_HEALTH, tonic_health::ServingStatus::NotServing)
            .await;
        // Membership joins after start returns. Awaiting acquisition here
        // would prevent the resolver from ever assigning us any shards.
        let controller = self.controller.clone();
        let health = self.health.clone();
        let replication = self.replication.clone();
        *self.readiness.lock().await = Some(tokio::spawn(async move {
            if controller.initial_shards_acquired().await.is_ok() {
                // Match Go History's post-acquisition stabilization window. Keep
                // serving RPCs and replication while peers reconnect. Draining
                // aborts this task before setting both health names NotServing.
                let ready = async {
                    tokio::time::sleep(std::time::Duration::from_secs(5)).await;
                    health.set_serving::<Rpc>().await;
                    health
                        .set_service_status(GO_HEALTH, tonic_health::ServingStatus::Serving)
                        .await;
                };
                tokio::join!(ready, replication.run(controller));
            }
        }));
        Ok(())
    }

    async fn drain(&self) {
        if let Some(task) = self.readiness.lock().await.take() {
            task.abort();
            let _ = task.await;
        }
        self.health.set_not_serving::<Rpc>().await;
        self.health
            .set_service_status(GO_HEALTH, tonic_health::ServingStatus::NotServing)
            .await;
        if let Err(error) = self.monitor.evict_self().await {
            tracing::warn!(%error, "history membership eviction failed");
        }
        // Wake shard-bound long polls before waiting for gRPC to drain.
        self.controller.stop().await;
    }

    async fn stop(&self) {
        if let Some(task) = self.registration.lock().await.take() {
            task.abort();
            let _ = task.await;
        }
        self.schedulers.stop().await;
        self.visibility.close().await;
    }
}
