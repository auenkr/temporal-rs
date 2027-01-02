//! Build matching from the host's stores, membership and routed clients.

use std::sync::Arc;
use std::time::{Duration, SystemTime};

use temporal_client::Retryable;
use temporal_common::{backoff::policies, error::ServiceError, tqid::Partition};
use temporal_dynamicconfig::keys;
use temporal_matching::client::{DeploymentVisibility, Deployments};
use temporal_matching::handler::Handler;
use temporal_matching::inbound::Guarded;
use temporal_matching::services::{NodeServices, ServiceParts};
use temporal_membership::ServiceName;
use temporal_persistence::manager::NamespaceReplicationQueue;
use temporal_proto::temporal::server::api::historyservice::v1::history_service_server::HistoryService;
use temporal_proto::temporal::server::api::matchingservice::v1::matching_service_server::MatchingServiceServer;
use temporal_rpc::trailers::{BaggageLayer, WithBaggage};
use temporal_validation::search_attributes::Translator;

use crate::startup::Shared;
use crate::startup::{Listener, Service};
use async_trait::async_trait;
use temporal_matching::engine::Engine;
use tonic::service::{LayerExt, Layered, Routes};
use tonic_health::{
    ServingStatus,
    server::{HealthReporter, health_reporter},
};

type GrpcServer = MatchingServiceServer<Guarded<Handler>>;

/// The service as clients see it.
pub type Server = Layered<WithBaggage<GrpcServer>, GrpcServer>;

/// For tests: does not send user data to other clusters. The caller owns the shared clients and
/// closes them after the service stops.
pub fn server<V: DeploymentVisibility + ?Sized + 'static>(
    shared: &Shared,
    visibility: Arc<V>,
) -> Result<Server, String> {
    let translator = temporal_validation::search_attributes::testing::translator(
        temporal_searchattribute::NoopMapper,
    );
    Ok(parts(shared, visibility, translator, None)?.0)
}

fn parts<V: DeploymentVisibility + ?Sized + 'static>(
    shared: &Shared,
    visibility: Arc<V>,
    search_attributes: Translator,
    replication: Option<NamespaceReplicationQueue>,
) -> Result<(Server, Arc<Engine>), String> {
    let matching = shared.matching().map_err(|e| e.to_string())?;
    let extended = keys::RETRY_UNBOUNDED_ON_SYSTEM_RESOURCE_EXHAUSTED.get(&shared.dynamic_config);
    let retrying = Arc::new(Retryable::new(
        shared.clients.history(),
        policies::history_client(move || extended.get()),
        ServiceError::is_client_transient,
    ));
    let history: Arc<dyn HistoryService> = retrying.clone();
    let deployments = Arc::new(Deployments {
        history: history.clone(),
        visibility,
        config: shared.dynamic_config.clone(),
        metrics: shared.metrics.clone(),
    });
    let resolver = shared
        .monitor
        .resolver(ServiceName::Matching)
        .map_err(|e| e.to_string())?;
    let tasks = shared
        .persistence
        .task_manager()
        .map_err(|e| e.to_string())?;
    let fair_tasks = shared
        .persistence
        .fair_task_manager()
        .map_err(|e| e.to_string())?;
    let nexus_endpoints = shared
        .persistence
        .nexus_endpoint_manager()
        .map_err(|e| e.to_string())?;
    let services = NodeServices::new(ServiceParts {
        search_attributes,
        namespaces: shared.namespaces.clone(),
        current_cluster: shared.cluster.current_cluster_name().into(),
        tasks: Arc::new(tasks),
        fair_tasks: Arc::new(fair_tasks),
        route: {
            let matching = matching.clone();
            Box::new(move |partition: &Partition| matching.route(partition))
        },
        local_host: shared.host.address().to_owned(),
        matching,
        history,
        concurrency: retrying,
        visibility: deployments.clone(),
        deployments,
        replication,
        nexus_endpoints,
        metrics: shared.metrics.clone(),
        cluster_id: shared.cluster.cluster_id(),
    });
    let engine = Engine::new(services, shared.dynamic_config.clone(), resolver.clone());
    let handler = Handler {
        engine: engine.clone(),
        resolver,
        config: shared.dynamic_config.clone(),
    };
    let guarded = Guarded::new(
        handler,
        shared.namespaces.clone(),
        &shared.dynamic_config,
        shared.metrics.clone(),
    );
    let server = MatchingServiceServer::new(guarded)
        .accept_compressed(tonic::codec::CompressionEncoding::Gzip);
    Ok((BaggageLayer.named_layer(server), engine))
}

use temporal_common::clock::RealTimeSource;
use temporal_namespace_store::SearchAttributes;
use temporal_persistence_visibility::{
    ManagerConfig, ManagerParams, new_manager_with_dynamic_config,
    query::ChasmMapper,
    store::{ChasmRegistry, SearchAttributeSources},
};
use temporal_persistence_visibility_manager::VisibilityManager;
use temporal_searchattribute::{CachedManager, NamespaceMapperProvider};

// Deployment counts query workflow executions only.
struct WorkflowExecutions;
impl ChasmRegistry for WorkflowExecutions {
    fn mapper(&self, _: u32) -> Option<Arc<dyn ChasmMapper>> {
        None
    }
}

async fn visibility(shared: &Shared) -> Result<(Arc<dyn VisibilityManager>, Translator), String> {
    let config = &shared.dynamic_config;
    let persistence = &shared.config.persistence;
    let metadata = shared
        .persistence
        .cluster_metadata_manager()
        .map_err(|e| e.to_string())?;
    let cluster_metadata = Arc::new(SearchAttributes(metadata));
    let provider = Arc::new(CachedManager::new(
        Arc::new(RealTimeSource),
        cluster_metadata.clone(),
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
    let params = ManagerParams {
        attributes: SearchAttributeSources {
            types: provider.clone(),
            mappers: mappers.clone(),
        },
        namespaces: shared.namespaces.clone(),
        chasm: Arc::new(WorkflowExecutions),
        custom_store: None,
        executions: None,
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
    let manager = new_manager_with_dynamic_config(persistence, &params, &limits, config)
        .await
        .map_err(|e| e.to_string())?;
    let translator = Translator {
        provider,
        mappers,
        visibility: manager.clone(),
    };
    Ok((manager, translator))
}

use temporal_matching::partition_engine::ManagedPartition;
use tokio_util::{sync::CancellationToken, task::TaskTracker};

struct Matching {
    stop: CancellationToken,
    jobs: TaskTracker,
    visibility: Arc<dyn VisibilityManager>,
    shared: Shared,
    routes: Routes,
    health: HealthReporter,
    engine: Arc<Engine>,
}

pub async fn build(shared: &Shared) -> Result<Box<dyn Service>, String> {
    let (visibility, translator) = visibility(shared).await?;
    let replication = if shared.cluster.is_global_namespace_enabled() {
        let queue = shared.persistence.namespace_replication_queue().await;
        Some(queue.map_err(|e| e.to_string())?)
    } else {
        None
    };
    let (server, engine) = parts(shared, visibility.clone(), translator, replication)?;
    let (health, reporter) = health_reporter();
    let service = Matching {
        stop: CancellationToken::new(),
        jobs: TaskTracker::new(),
        visibility,
        shared: shared.clone(),
        routes: Routes::new(reporter).add_service(server),
        health,
        engine,
    };
    service.status(ServingStatus::NotServing).await;
    Ok(Box::new(service))
}

impl Matching {
    fn watch_ownership(&self) -> Result<(), String> {
        let resolver = self
            .shared
            .monitor
            .resolver(ServiceName::Matching)
            .map_err(|e| e.to_string())?;
        let matching = self.shared.matching().map_err(|e| e.to_string())?;
        let delay = keys::MATCHING_MEMBERSHIP_UNLOAD_DELAY.get(&self.shared.dynamic_config);
        let local = self.shared.host.address().to_owned();
        let engine = self.engine.clone();
        let stop = self.stop.clone();
        let (tx, mut events) = tokio::sync::mpsc::channel(1);
        let name = format!("matching-{}", uuid::Uuid::new_v4());
        resolver
            .add_listener(&name, tx)
            .map_err(|e| e.to_string())?;
        self.jobs.spawn(async move {
            let table = temporal_matching::nexus_endpoints::routing_key();
            let mut next = None;
            // Becoming a member may have been before the listener.
            engine.nexus_endpoints.check_ownership();
            loop {
                let timer = async {
                    match next {
                        Some(at) => tokio::time::sleep_until(at).await,
                        None => std::future::pending().await,
                    }
                };
                tokio::select! {
                    _=stop.cancelled()=>break,
                    event=events.recv()=>if event.is_none(){break},
                    _=engine.published.notified()=>{},
                    _=timer=>{},
                }
                let wait = delay.get().to_std();
                next = None;
                if wait.is_zero() {
                    continue;
                }
                // During gradual changes ownership can move without another ring event.
                let now = engine.services.queues.time.now();
                let mut lost = Vec::new();
                let mut check_at = |after: std::time::Duration| {
                    let due =
                        tokio::time::Instant::now() + after + std::time::Duration::from_millis(100);
                    next = Some(next.map_or(due, |old| due.min(old)));
                };
                if let Some(at) = resolver.next_lookup_change(&table, 1) {
                    check_at(at.duration_since(SystemTime::now()).unwrap_or_default());
                }
                engine.nexus_endpoints.check_ownership();
                for manager in engine.partitions.loaded() {
                    let p = manager.partition();
                    if let Some(at) = matching.next_route_change(p) {
                        check_at((at - now).to_std().unwrap_or_default());
                    }
                    if matching.route(p).is_ok_and(|host| host != local) {
                        lost.push(manager);
                    }
                }
                if lost.is_empty() {
                    continue;
                }
                tokio::select! {_=stop.cancelled()=>break,_=tokio::time::sleep(wait)=>{}}
                for manager in lost {
                    engine
                        .partitions
                        .reconcile(&manager, &local, |p| matching.route(p));
                }
            }
            resolver.remove_listener(&name);
        });
        Ok(())
    }

    async fn status(&self, status: ServingStatus) {
        for name in [
            "",
            "temporal.api.workflowservice.v1.MatchingService",
            "temporal.server.api.matchingservice.v1.MatchingService",
        ] {
            self.health.set_service_status(name, status).await;
        }
    }
}

#[async_trait]
impl Service for Matching {
    fn routes(&self) -> Routes {
        self.routes.clone()
    }
    fn listener(&self) -> Listener {
        Listener::Internode
    }
    async fn start(&self) -> Result<(), String> {
        self.watch_ownership()?;
        self.engine.start();
        self.status(ServingStatus::Serving).await;
        Ok(())
    }
    async fn drain(&self) {
        let monitor = &self.shared.monitor;
        let config = &self.shared.dynamic_config;
        let align = keys::MATCHING_ALIGN_MEMBERSHIP_CHANGE
            .get(config)
            .get()
            .to_std();
        let eviction = if align.is_zero() {
            monitor.evict_self().await.map(|()| Duration::ZERO)
        } else {
            let earliest = SystemTime::now() + monitor.approximate_max_propagation_time();
            let as_of = temporal_membership::next_aligned(earliest, align);
            let window = keys::MATCHING_GRADUAL_MEMBERSHIP_CHANGE
                .get(config)
                .get()
                .to_std();
            monitor.evict_self_at(as_of, window).await
        };
        let wait = eviction.unwrap_or_else(|error| {
            tracing::warn!(%error, "failed to evict matching membership");
            Duration::ZERO
        });
        self.status(ServingStatus::NotServing).await;
        let drain = keys::MATCHING_SHUTDOWN_DRAIN_DURATION
            .get(config)
            .get()
            .to_std();
        let wait = wait.max(drain);
        if !wait.is_zero() {
            tokio::time::sleep(wait).await;
        }
        self.stop.cancel();
        self.jobs.close();
        self.jobs.wait().await;
        self.engine.stop().await;
    }
    async fn stop(&self) {
        self.visibility.close().await;
    }
}
