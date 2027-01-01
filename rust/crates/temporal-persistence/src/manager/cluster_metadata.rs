//! `go/common/persistence/cluster_metadata_store.go`.

use std::sync::Arc;
use std::time::Duration;

use temporal_proto::temporal::server::api::persistence::v1::ClusterMetadata;

use super::{Call, Calls};
use crate::error::{PersistenceError, Result};
use crate::serialization::Stored;
use crate::store::ClusterMetadataStore;
use crate::time;
use crate::types::{
    self, GetClusterMembersRequest, GetClusterMembersResponse, PageRequest,
    SaveClusterMetadataRequest, ServiceType, UpsertClusterMembershipRequest,
};

#[derive(Clone, Debug, PartialEq)]
pub struct VersionedClusterMetadata {
    pub metadata: Stored<ClusterMetadata>,
    pub version: i64,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct ListClusterMetadataResponse {
    pub cluster_metadata: Vec<VersionedClusterMetadata>,
    pub next_page_token: Vec<u8>,
}

#[derive(Clone)]
pub struct ClusterMetadataManager {
    store: Arc<dyn ClusterMetadataStore>,
    calls: Calls,
    current_cluster_name: String,
}

impl ClusterMetadataManager {
    pub fn new(
        store: Arc<dyn ClusterMetadataStore>,
        calls: Calls,
        current_cluster_name: String,
    ) -> Self {
        Self {
            store,
            calls,
            current_cluster_name,
        }
    }

    pub fn name(&self) -> &str {
        self.store.name()
    }

    pub fn validate_member_cursor(&self, token: &[u8]) -> Result<()> {
        self.store.validate_member_cursor(token)
    }

    pub async fn get_cluster_members(
        &self,
        request: &GetClusterMembersRequest,
    ) -> Result<GetClusterMembersResponse> {
        self.calls
            .run(Call::new("GetClusterMembers"), || {
                self.store.get_cluster_members(request)
            })
            .await
    }

    pub async fn upsert_cluster_membership(
        &self,
        request: &UpsertClusterMembershipRequest,
    ) -> Result<()> {
        if request.record_expiry < Duration::from_secs(1) {
            return Err(PersistenceError::Other(
                "membershipExpiry duration should be atleast 1 second".into(),
            ));
        }
        if request.role == ServiceType::All
            || request.rpc_port == 0
            || request.session_start == time::zero()
        {
            return Err(PersistenceError::Other(
                "membership upserts require all fields".into(),
            ));
        }
        self.calls
            .run(Call::new("UpsertClusterMembership"), || {
                self.store.upsert_cluster_membership(request)
            })
            .await
    }

    pub async fn prune_cluster_membership(&self) -> Result<()> {
        self.calls
            .run(Call::new("PruneClusterMembership"), || {
                self.store.prune_cluster_membership()
            })
            .await
    }

    pub async fn list_cluster_metadata(
        &self,
        request: &PageRequest,
    ) -> Result<ListClusterMetadataResponse> {
        let response = self
            .calls
            .run(Call::new("ListClusterMetadata"), || {
                self.store.list_cluster_metadata(request)
            })
            .await?;
        Ok(ListClusterMetadataResponse {
            cluster_metadata: response
                .cluster_metadata
                .iter()
                .map(convert)
                .collect::<Result<_>>()?,
            next_page_token: response.next_page_token,
        })
    }

    pub async fn get_current_cluster_metadata(&self) -> Result<VersionedClusterMetadata> {
        self.get(
            Call::new("GetCurrentClusterMetadata"),
            &self.current_cluster_name,
        )
        .await
    }

    pub async fn get_cluster_metadata(
        &self,
        cluster_name: &str,
    ) -> Result<VersionedClusterMetadata> {
        self.get(Call::new("GetClusterMetadata"), cluster_name)
            .await
    }

    async fn get(&self, call: Call<'_>, cluster_name: &str) -> Result<VersionedClusterMetadata> {
        let row = self
            .calls
            .run(call, || self.store.get_cluster_metadata(cluster_name))
            .await?;
        convert(&row)
    }

    /// Returns false, without writing, if a field that must not change would change.
    pub async fn save_cluster_metadata(
        &self,
        cluster_name: &str,
        metadata: &VersionedClusterMetadata,
    ) -> Result<bool> {
        let request = SaveClusterMetadataRequest {
            cluster_name: cluster_name.to_owned(),
            cluster_metadata: metadata.metadata.to_blob()?,
            version: metadata.version,
        };
        self.calls
            .run(Call::new("SaveClusterMetadata"), || async {
                match self.store.get_cluster_metadata(cluster_name).await {
                    Ok(old)
                        if immutable_fields_changed(
                            &convert(&old)?.metadata,
                            &metadata.metadata,
                        ) =>
                    {
                        return Ok(false);
                    }
                    Ok(_) | Err(PersistenceError::NotFound(_)) => {}
                    Err(e) => return Err(e),
                }
                self.store.save_cluster_metadata(&request).await
            })
            .await
    }

    pub async fn delete_cluster_metadata(&self, cluster_name: &str) -> Result<()> {
        if cluster_name == self.current_cluster_name {
            return Err(PersistenceError::InvalidArgument(
                "Cannot delete current cluster metadata".into(),
            ));
        }
        self.calls
            .run(Call::new("DeleteClusterMetadata"), || {
                self.store.delete_cluster_metadata(cluster_name)
            })
            .await
    }
}

fn convert(row: &types::ClusterMetadata) -> Result<VersionedClusterMetadata> {
    Ok(VersionedClusterMetadata {
        metadata: Stored::from_blob(&row.cluster_metadata)?,
        version: row.version,
    })
}

pub(super) fn immutable_fields_changed(old: &ClusterMetadata, new: &ClusterMetadata) -> bool {
    (!old.cluster_name.is_empty() && old.cluster_name != new.cluster_name)
        || (!old.cluster_id.is_empty() && old.cluster_id != new.cluster_id)
        || (old.history_shard_count != 0 && old.history_shard_count != new.history_shard_count)
        || (old.is_global_namespace_enabled
            && (!new.is_global_namespace_enabled
                || (old.failover_version_increment != 0
                    && old.failover_version_increment != new.failover_version_increment)
                || (old.initial_failover_version != 0
                    && old.initial_failover_version != new.initial_failover_version)))
}
