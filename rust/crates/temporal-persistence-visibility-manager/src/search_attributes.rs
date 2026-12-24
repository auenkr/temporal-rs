//! Where the cache of custom search attributes gets the cluster metadata from.

use async_trait::async_trait;
use temporal_common::error::ServiceError;
use temporal_common::headers::{CallerInfo, scope};
use temporal_persistence::manager::ClusterMetadataManager;
use temporal_searchattribute::{ClusterMetadataStore, VersionedClusterMetadata};

pub struct ClusterMetadataAdapter(pub ClusterMetadataManager);

#[async_trait]
impl ClusterMetadataStore for ClusterMetadataAdapter {
    async fn current_cluster_metadata(
        &self,
        caller: &CallerInfo,
    ) -> Result<VersionedClusterMetadata, ServiceError> {
        let current =
            scope::with_caller(caller.clone(), self.0.get_current_cluster_metadata()).await?;
        Ok(VersionedClusterMetadata {
            metadata: current.metadata.into_message(),
            version: current.version,
        })
    }

    async fn save_cluster_metadata(
        &self,
        caller: &CallerInfo,
        metadata: VersionedClusterMetadata,
    ) -> Result<bool, ServiceError> {
        let save = async {
            // `metadata` does not have the fields that only a newer server knows.
            let mut stored = self.0.get_current_cluster_metadata().await?;
            *stored.metadata = metadata.metadata;
            // If another server wrote in between, the write fails.
            stored.version = metadata.version;
            let name = stored.metadata.cluster_name.clone();
            self.0.save_cluster_metadata(&name, &stored).await
        };
        Ok(scope::with_caller(caller.clone(), save).await?)
    }
}
