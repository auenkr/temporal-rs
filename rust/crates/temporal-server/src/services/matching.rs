//! Build matching from the host's stores, membership and routed clients.

use std::sync::Arc;

use temporal_client::Retryable;
use temporal_common::{backoff::policies, error::ServiceError};
use temporal_dynamicconfig::keys;
use temporal_matching::client::{DeploymentVisibility, Deployments};
use temporal_matching::handler::Handler;
use temporal_matching::services::{NodeServices, ServiceParts};
use temporal_membership::ServiceName;
use temporal_proto::temporal::server::api::historyservice::v1::history_service_server::HistoryService;
use temporal_proto::temporal::server::api::matchingservice::v1::matching_service_server::MatchingServiceServer;

use crate::startup::Shared;
use crate::startup::{Listener, Service};
use async_trait::async_trait;
use temporal_matching::engine::Engine;
use tonic::service::Routes;
use tonic_health::{
    ServingStatus,
    server::{HealthReporter, health_reporter},
};

/// The caller owns the shared clients and closes them after the service stops.
pub fn server<V: DeploymentVisibility + ?Sized + 'static>(
    shared: &Shared,
    visibility: Arc<V>,
) -> Result<MatchingServiceServer<Handler>, String> {
    Ok(parts(shared, visibility)?.0)
}

fn parts<V: DeploymentVisibility + ?Sized + 'static>(
    shared: &Shared,
    visibility: Arc<V>,
) -> Result<(MatchingServiceServer<Handler>, Arc<Engine>), String> {
    let matching = shared.matching().map_err(|e| e.to_string())?;
    let extended = keys::RETRY_UNBOUNDED_ON_SYSTEM_RESOURCE_EXHAUSTED.get(&shared.dynamic_config);
    let history: Arc<dyn HistoryService> = Arc::new(Retryable::new(
        shared.clients.history(),
        policies::history_client(move || extended.get()),
        ServiceError::is_client_transient,
    ));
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
    let services = NodeServices::new(ServiceParts {
        namespaces: shared.namespaces.clone(),
        current_cluster: shared.cluster.current_cluster_name().into(),
        tasks: Arc::new(tasks),
        fair_tasks: Arc::new(fair_tasks),
        matching,
        history,
        deployments,
        metrics: shared.metrics.clone(),
    });
    let engine = Engine::new(services, shared.dynamic_config.clone(), resolver.clone());
    Ok((
        MatchingServiceServer::new(Handler {
            engine: engine.clone(),
            resolver,
            config: shared.dynamic_config.clone(),
        })
        .accept_compressed(tonic::codec::CompressionEncoding::Gzip),
        engine,
    ))
}

struct PendingVisibility;

#[async_trait]
impl DeploymentVisibility for PendingVisibility {
    async fn count(&self, _: &temporal_namespace::Namespace) -> Result<i64, ServiceError> {
        Err(ServiceError::unimplemented("deployment visibility count"))
    }
}

struct Matching {
    shared: Shared,
    routes: Routes,
    health: HealthReporter,
    engine: Arc<Engine>,
}

pub async fn build(shared: &Shared) -> Result<Box<dyn Service>, String> {
    let (server, engine) = parts(shared, Arc::new(PendingVisibility))?;
    let (health, reporter) = health_reporter();
    let service = Matching {
        shared: shared.clone(),
        routes: Routes::new(reporter).add_service(server),
        health,
        engine,
    };
    service.status(ServingStatus::NotServing).await;
    Ok(Box::new(service))
}

impl Matching {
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
        self.engine.start();
        self.status(ServingStatus::Serving).await;
        Ok(())
    }
    async fn drain(&self) {
        self.status(ServingStatus::NotServing).await;
        if let Err(error) = self.shared.monitor.set_draining(true) {
            tracing::warn!(%error,"failed to drain matching membership");
        }
    }
    async fn stop(&self) {
        self.engine.stop().await;
    }
    fn grace(&self) -> std::time::Duration {
        keys::MATCHING_SHUTDOWN_DRAIN_DURATION
            .get(&self.shared.dynamic_config)
            .get()
            .to_std()
    }
}
