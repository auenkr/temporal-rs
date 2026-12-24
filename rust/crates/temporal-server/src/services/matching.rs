//! Build matching from the host's stores, membership and routed clients.

use std::sync::Arc;

use temporal_matching::client::DeploymentClient;
use temporal_matching::handler::Handler;
use temporal_matching::services::{NodeServices, ServiceParts};
use temporal_membership::ServiceName;
use temporal_proto::temporal::server::api::historyservice::v1::history_service_server::HistoryService;
use temporal_proto::temporal::server::api::matchingservice::v1::matching_service_server::{
    MatchingService, MatchingServiceServer,
};

use crate::startup::Shared;

/// The caller owns the shared clients and closes them after the service stops.
pub fn server(
    shared: &Shared,
    matching: Arc<dyn MatchingService>,
    history: Arc<dyn HistoryService>,
    deployments: Arc<dyn DeploymentClient>,
) -> Result<MatchingServiceServer<Handler>, String> {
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
    }))
}
