//! The table of Nexus endpoints for OperatorService.
use std::sync::Arc;

use temporal_frontend::nexus_endpoints::NexusEndpoints;

use crate::startup::Shared;

pub(super) fn client(shared: &Shared) -> Result<NexusEndpoints, String> {
    let table = shared.persistence.nexus_endpoint_manager();
    Ok(NexusEndpoints::new(
        &shared.dynamic_config,
        shared.namespaces.clone(),
        shared.retrying_matching().map_err(|e| e.to_string())?,
        Arc::new(table.map_err(|e| e.to_string())?),
    ))
}
