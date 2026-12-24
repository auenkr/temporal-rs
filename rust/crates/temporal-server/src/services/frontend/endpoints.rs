//! The table of Nexus endpoints for OperatorService.
use std::sync::Arc;

use async_trait::async_trait;
use temporal_frontend::nexus_endpoints::{Endpoints, NexusEndpoints};
use temporal_persistence::{
    PersistenceError,
    manager::{
        NexusEndpointManager,
        nexus_endpoint::{ListNexusEndpointsResponse, NexusEndpointEntry},
    },
    types::ListNexusEndpointsRequest,
};

use crate::startup::Shared;

struct Table(NexusEndpointManager);

#[async_trait]
impl Endpoints for Table {
    async fn get(&self, id: &str) -> Result<NexusEndpointEntry, PersistenceError> {
        self.0.get_nexus_endpoint(id).await
    }

    async fn list(
        &self,
        request: &ListNexusEndpointsRequest,
    ) -> Result<ListNexusEndpointsResponse, PersistenceError> {
        self.0.list_nexus_endpoints(request).await
    }
}

pub(super) fn client(shared: &Shared) -> Result<NexusEndpoints, String> {
    let table = shared.persistence.nexus_endpoint_manager();
    let table = table.map_err(|e| e.to_string())?;
    Ok(NexusEndpoints::new(
        &shared.dynamic_config,
        shared.namespaces.clone(),
        shared.matching().map_err(|e| e.to_string())?,
        Arc::new(Table(table)),
    ))
}
