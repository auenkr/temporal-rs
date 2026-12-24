//! The History service lifecycle. The queue implementation is injected so
//! this builder cannot silently accept workflow writes without dispatch.
mod background;
mod transfer;
use std::sync::Arc;
use temporal_history::scheduler::Scheduler;

use async_trait::async_trait;
use temporal_common::clock::RealTimeSource;
use temporal_dynamicconfig::keys;
use temporal_history::engine::WorkflowApi;
use temporal_history::handler::{HistoryHandler, WorkflowEngineFactory};
use temporal_history::shard::{Config, Controller, ShardContext, ShardImplFactory, ShardServices};
use temporal_history::tasks::CategoryRegistry;
use temporal_history::workflow::cache::Cache;
use temporal_membership::{Monitor, ServiceName};
use temporal_proto::temporal::server::api::historyservice::v1::history_service_server::HistoryServiceServer;
use tonic::service::Routes;
use tonic_health::server::{HealthReporter, health_reporter};

use crate::startup::{Listener, Service, Shared};

type Rpc = HistoryServiceServer<HistoryHandler>;
const GO_HEALTH: &str = "temporal.api.workflowservice.v1.HistoryService";

struct History {
    readiness: tokio::sync::Mutex<Option<tokio::task::JoinHandle<()>>>,
    workers: Arc<transfer::Workers>,
    visibility: Arc<dyn temporal_persistence_visibility_manager::VisibilityManager>,
    monitor: Arc<dyn Monitor>,
    controller: Arc<Controller<ShardImplFactory>>,
    health: HealthReporter,
    routes: Routes,
}

pub async fn build(shared: &Shared) -> Result<Box<dyn Service>, String> {
    let resolver = shared
        .monitor
        .resolver(ServiceName::History)
        .map_err(|e| e.to_string())?;
    let count = shared.config.persistence.num_history_shards;
    if count <= 0 {
        return Err("History needs a positive shard count".into());
    }
    let config = Config::new(&shared.dynamic_config, count);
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
    let visibility = background::visibility(shared).await?;
    let (workers, queues) = transfer::build(shared, visibility.clone())?;
    let factory = WorkflowEngineFactory {
        queues,
        workflows: move |shard: &Arc<dyn ShardContext>| {
            let services = shard.services();
            let cache = Cache::with_options(
                shard.shard_id(),
                capacity,
                ttl,
                bytes,
                services.time_source.clone(),
                services.metrics.clone(),
            );
            WorkflowApi::new(shard, cache, |_| Default::default())
        },
    };
    let services = Arc::new(ShardServices {
        config: config.clone(),
        time_source: Arc::new(RealTimeSource),
        metrics: shared.metrics.clone(),
        namespaces: shared.namespaces.clone(),
        clusters: shared.cluster.clone(),
        categories: CategoryRegistry::default(),
        shard_manager: shared
            .persistence
            .shard_manager()
            .map_err(|e| e.to_string())?,
        execution_manager: shared
            .persistence
            .execution_manager()
            .map_err(|e| e.to_string())?,
        host_event_cache: None,
        engine_factory: Arc::new(factory),
        host_identity: shared.host.address().to_owned(),
        serialize_writes: false,
    });
    let controller = Controller::new(
        config,
        ShardImplFactory::new(services),
        resolver.clone(),
        shared.host.clone(),
        &shared.metrics,
    );
    let handler = HistoryHandler {
        controller: controller.clone(),
        current_host: shared.host.address().to_owned(),
        owner: Box::new(move |id| {
            resolver
                .lookup(&id.to_string())
                .ok()
                .map(|host| host.address().to_owned())
        }),
    };
    let (health, reporter) = health_reporter();
    let routes = Routes::new(reporter)
        .add_service(Rpc::new(handler).accept_compressed(tonic::codec::CompressionEncoding::Gzip));
    Ok(Box::new(History {
        readiness: Default::default(),
        workers,
        visibility,
        monitor: shared.monitor.clone(),
        controller,
        health,
        routes,
    }))
}

#[async_trait]
impl Service for History {
    fn routes(&self) -> Routes {
        self.routes.clone()
    }

    fn listener(&self) -> Listener {
        Listener::Internode
    }

    async fn start(&self) -> Result<(), String> {
        self.workers.start();
        if let Err(error) = self.controller.start() {
            self.workers.stop().await;
            self.visibility.close().await;
            return Err(error.to_string());
        }
        self.health.set_not_serving::<Rpc>().await;
        self.health
            .set_service_status(GO_HEALTH, tonic_health::ServingStatus::NotServing)
            .await;
        // Membership joins after start returns. Awaiting acquisition here
        // would prevent the resolver from ever assigning us any shards.
        let controller = self.controller.clone();
        let health = self.health.clone();
        *self.readiness.lock().await = Some(tokio::spawn(async move {
            if controller.initial_shards_acquired().await.is_ok() {
                health.set_serving::<Rpc>().await;
                health
                    .set_service_status(GO_HEALTH, tonic_health::ServingStatus::Serving)
                    .await;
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
    }

    async fn stop(&self) {
        self.controller.stop().await;
        self.workers.stop().await;
        self.visibility.close().await;
    }
}
