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

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use prost::Message;
    use temporal_persistence::manager::Calls;
    use temporal_persistence::store::ClusterMetadataStore as Store;
    use temporal_persistence::types::{
        ClusterMetadata as Row, GetClusterMembersRequest, GetClusterMembersResponse,
        ListClusterMetadataResponse, PageRequest, SaveClusterMetadataRequest,
        UpsertClusterMembershipRequest,
    };
    use temporal_persistence::{DataBlob, PersistenceError, Result as StoreResult};
    use temporal_proto::temporal::server::api::persistence::v1::ClusterMetadata;

    use super::*;

    /// One row. Writes succeed only with its version.
    struct FakeStore(Mutex<Row>);

    #[async_trait]
    impl Store for FakeStore {
        fn name(&self) -> &str {
            "fake"
        }

        async fn list_cluster_metadata(
            &self,
            _: &PageRequest,
        ) -> StoreResult<ListClusterMetadataResponse> {
            unimplemented!()
        }

        async fn get_cluster_metadata(&self, cluster_name: &str) -> StoreResult<Row> {
            assert_eq!(cluster_name, "active");
            Ok(self.0.lock().unwrap().clone())
        }

        async fn save_cluster_metadata(
            &self,
            request: &SaveClusterMetadataRequest,
        ) -> StoreResult<bool> {
            let mut row = self.0.lock().unwrap();
            if row.version != request.version {
                return Err(PersistenceError::Unavailable("version changed".into()));
            }
            *row = Row {
                cluster_metadata: request.cluster_metadata.clone(),
                version: request.version + 1,
            };
            Ok(true)
        }

        async fn delete_cluster_metadata(&self, _: &str) -> StoreResult<()> {
            unimplemented!()
        }

        async fn get_cluster_members(
            &self,
            _: &GetClusterMembersRequest,
        ) -> StoreResult<GetClusterMembersResponse> {
            unimplemented!()
        }

        async fn upsert_cluster_membership(
            &self,
            _: &UpsertClusterMembershipRequest,
        ) -> StoreResult<()> {
            unimplemented!()
        }

        async fn prune_cluster_membership(&self) -> StoreResult<()> {
            unimplemented!()
        }
    }

    /// Field 1000 with the varint 7.
    const UNKNOWN_FIELD: [u8; 3] = [0xc0, 0x3e, 0x07];

    #[tokio::test]
    async fn saving_keeps_fields_of_newer_servers() {
        let metadata = ClusterMetadata {
            cluster_name: "active".into(),
            history_shard_count: 4,
            ..Default::default()
        };
        let mut data = metadata.encode_to_vec();
        data.extend(UNKNOWN_FIELD);
        let store = Arc::new(FakeStore(Mutex::new(Row {
            cluster_metadata: DataBlob::proto3(data),
            version: 3,
        })));
        let manager =
            ClusterMetadataManager::new(store.clone(), Calls::default(), "active".into());
        let adapter = ClusterMetadataAdapter(manager);
        let caller = CallerInfo::default();

        let mut current = adapter.current_cluster_metadata(&caller).await.unwrap();
        assert_eq!((&current.metadata, current.version), (&metadata, 3));
        current.metadata.cluster_address = "changed".into();
        assert!(
            adapter
                .save_cluster_metadata(&caller, current.clone())
                .await
                .unwrap()
        );
        {
            let row = store.0.lock().unwrap();
            assert!(row.cluster_metadata.data.ends_with(&UNKNOWN_FIELD));
            let saved = ClusterMetadata::decode(row.cluster_metadata.data.as_slice()).unwrap();
            assert_eq!(saved.cluster_address, "changed");
        }

        // The version is the one that the caller read, not the current one.
        let outdated = adapter.save_cluster_metadata(&caller, current).await;
        assert!(outdated.is_err());
    }
}
