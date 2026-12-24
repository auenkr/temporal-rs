//! `go/common/persistence/nexus_endpoint_manager.go`.

use std::sync::Arc;

use temporal_proto::temporal::server::api::persistence::v1::NexusEndpoint;

use super::{Call, Calls};
use crate::error::{PersistenceError, Result};
use crate::serialization::Stored;
use crate::store::NexusEndpointStore;
use crate::types::{self, ListNexusEndpointsRequest};

/// Go's `NexusEndpointEntry`.
#[derive(Clone, Debug, PartialEq)]
pub struct NexusEndpointEntry {
    pub id: String,
    /// On writes, the version of the row to replace; 0 creates it.
    pub version: i64,
    pub endpoint: Stored<NexusEndpoint>,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct ListNexusEndpointsResponse {
    pub table_version: i64,
    pub entries: Vec<NexusEndpointEntry>,
    pub next_page_token: Vec<u8>,
}

#[derive(Clone)]
pub struct NexusEndpointManager {
    store: Arc<dyn NexusEndpointStore>,
    calls: Calls,
}

impl NexusEndpointManager {
    pub fn new(store: Arc<dyn NexusEndpointStore>, calls: Calls) -> Self {
        Self { store, calls }
    }

    pub fn name(&self) -> &str {
        self.store.name()
    }

    pub async fn get_nexus_endpoint(&self, id: &str) -> Result<NexusEndpointEntry> {
        let row = self
            .calls
            .run(Call::new("GetNexusEndpoint"), || {
                self.store.get_nexus_endpoint(id)
            })
            .await?;
        convert(row)
    }

    pub async fn list_nexus_endpoints(
        &self,
        request: &ListNexusEndpointsRequest,
    ) -> Result<ListNexusEndpointsResponse> {
        if request.page_size < 0 {
            return Err(PersistenceError::Other(
                "received negative page size for listing Nexus endpoints".into(),
            ));
        }
        let response = self
            .calls
            .run(Call::new("ListNexusEndpoints"), || {
                self.store.list_nexus_endpoints(request)
            })
            .await?;
        Ok(ListNexusEndpointsResponse {
            table_version: response.table_version,
            entries: response
                .endpoints
                .into_iter()
                .map(convert)
                .collect::<Result<_>>()?,
            next_page_token: response.next_page_token,
        })
    }

    /// Returns the new version of the endpoint.
    pub async fn create_or_update_nexus_endpoint(
        &self,
        last_known_table_version: i64,
        entry: &NexusEndpointEntry,
    ) -> Result<i64> {
        let row = types::NexusEndpoint {
            id: entry.id.clone(),
            version: entry.version,
            data: entry.endpoint.to_blob()?,
        };
        self.calls
            .run(Call::new("CreateOrUpdateNexusEndpoint"), || {
                self.store
                    .create_or_update_nexus_endpoint(last_known_table_version, &row)
            })
            .await?;
        Ok(entry.version + 1)
    }

    pub async fn delete_nexus_endpoint(
        &self,
        last_known_table_version: i64,
        id: &str,
    ) -> Result<()> {
        self.calls
            .run(Call::new("DeleteNexusEndpoint"), || {
                self.store
                    .delete_nexus_endpoint(last_known_table_version, id)
            })
            .await
    }
}

fn convert(row: types::NexusEndpoint) -> Result<NexusEndpointEntry> {
    let endpoint = Stored::from_blob(&row.data).inspect_err(
        |e| tracing::error!(id = %row.id, error = %e, "error deserializing nexus endpoint"),
    )?;
    Ok(NexusEndpointEntry {
        id: row.id,
        version: row.version,
        endpoint,
    })
}
