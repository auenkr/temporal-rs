//! Build matching from the host's stores, membership and routed clients.

use std::sync::Arc;

use temporal_matching::client::{DeploymentVisibility, Deployments};
use temporal_common::{backoff::policies, error::ServiceError};
use temporal_dynamicconfig::keys;
use temporal_client::Retryable;
use temporal_matching::handler::Handler;
use temporal_matching::services::{NodeServices, ServiceParts};
use temporal_membership::ServiceName;
use temporal_proto::temporal::server::api::historyservice::v1::history_service_server::HistoryService;
use temporal_proto::temporal::server::api::matchingservice::v1::matching_service_server::{
    MatchingServiceServer,
};

use crate::startup::Shared;

/// The caller owns the shared clients and closes them after the service stops.
pub fn server<V: DeploymentVisibility + ?Sized + 'static>(
    shared: &Shared,
    visibility: Arc<V>,
) -> Result<MatchingServiceServer<Handler>, String> {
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
    Ok(MatchingServiceServer::new(Handler {
        services,
        resolver,
        config: shared.dynamic_config.clone(),
    }).accept_compressed(tonic::codec::CompressionEncoding::Gzip))
}
