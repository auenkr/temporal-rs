//! `go/common/persistence/metadata_manager.go`.

use std::sync::Arc;

use temporal_proto::temporal::api::enums::v1::{ArchivalState, NamespaceState};
use temporal_proto::temporal::server::api::persistence::v1::{
    NamespaceConfig, NamespaceDetail, NamespaceInfo, NamespaceReplicationConfig,
};

use super::{Call, Calls};
use crate::error::{PersistenceError, Result};
use crate::serialization::Stored;
use crate::store::MetadataStore;
use crate::types::{self, GetNamespaceRequest, PageRequest};

/// Cassandra resolved an ID but its indexed name has no row yet.
pub const MISSING_INDEXED_NAMESPACE: &str = "namespace info temporarily unavailable";

/// Context on a failed Cassandra ID index query. The underlying error stays Unavailable.
pub const NAMESPACE_ID_QUERY: &str = "Cassandra namespaces_by_id read: ";

/// `go/common/primitives/namespaces.go`.
pub const SYSTEM_LOCAL_NAMESPACE: &str = "temporal-system";
pub const SYSTEM_NAMESPACE_ID: &str = "32049b68-7872-4094-8e63-d0dd59896a83";
const SYSTEM_NAMESPACE_RETENTION_SECONDS: i64 = 7 * 24 * 3600;

#[derive(Clone, Debug, PartialEq)]
pub struct Namespace {
    pub detail: Stored<NamespaceDetail>,
    pub is_global: bool,
    /// On reads, the version of the last change. On writes, the expected version of the whole
    /// table, from [`MetadataManager::get_metadata`].
    pub notification_version: i64,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct ListNamespacesResponse {
    pub namespaces: Vec<Namespace>,
    pub next_page_token: Vec<u8>,
}

#[derive(Clone)]
pub struct MetadataManager {
    store: Arc<dyn MetadataStore>,
    calls: Calls,
    cluster_name: String,
}

impl MetadataManager {
    /// Namespaces stored without clusters are reported as active in `cluster_name`.
    pub fn new(store: Arc<dyn MetadataStore>, calls: Calls, cluster_name: String) -> Self {
        Self {
            store,
            calls,
            cluster_name,
        }
    }

    pub fn name(&self) -> &str {
        self.store.name()
    }

    pub async fn create_namespace(
        &self,
        detail: &Stored<NamespaceDetail>,
        is_global: bool,
    ) -> Result<()> {
        self.create(Call::new("CreateNamespace"), detail, is_global)
            .await
    }

    async fn create(
        &self,
        call: Call<'_>,
        detail: &Stored<NamespaceDetail>,
        is_global: bool,
    ) -> Result<()> {
        let info = info(detail)?;
        let request = types::CreateNamespaceRequest {
            id: info.id.clone(),
            name: info.name.clone(),
            namespace: detail.to_blob()?,
            is_global,
        };
        self.calls
            .run(call, || self.store.create_namespace(&request))
            .await
    }

    pub async fn get_namespace(&self, request: &GetNamespaceRequest) -> Result<Namespace> {
        self.calls
            .run(Call::new("GetNamespace"), || self.read(request))
            .await
    }

    async fn read(&self, request: &GetNamespaceRequest) -> Result<Namespace> {
        self.convert(self.store.get_namespace(request).await?)
    }

    pub async fn update_namespace(&self, namespace: &Namespace) -> Result<()> {
        let request = update_request(namespace, namespace.notification_version)?;
        self.calls
            .run(Call::new("UpdateNamespace"), || {
                self.store.update_namespace(&request)
            })
            .await
    }

    pub async fn rename_namespace(&self, previous_name: &str, new_name: &str) -> Result<()> {
        self.calls
            .run(Call::new("RenameNamespace"), || async {
                let mut namespace = self
                    .read(&GetNamespaceRequest {
                        name: previous_name.to_owned(),
                        ..Default::default()
                    })
                    .await?;
                let version = self.store.get_metadata().await?;
                let info = namespace.detail.info.get_or_insert_default();
                let previous_name = std::mem::replace(&mut info.name, new_name.to_owned());
                let request = types::RenameNamespaceRequest {
                    update: update_request(&namespace, version)?,
                    previous_name,
                };
                self.store.rename_namespace(&request).await
            })
            .await
    }

    pub async fn delete_namespace(&self, id: &str) -> Result<()> {
        self.calls
            .run(Call::new("DeleteNamespace"), || {
                self.store.delete_namespace(id)
            })
            .await
    }

    pub async fn delete_namespace_by_name(&self, name: &str) -> Result<()> {
        self.calls
            .run(Call::new("DeleteNamespaceByName"), || {
                self.store.delete_namespace_by_name(name)
            })
            .await
    }

    /// Reads on until the page is full if it skips deleted namespaces.
    pub async fn list_namespaces(
        &self,
        request: &PageRequest,
        include_deleted: bool,
    ) -> Result<ListNamespacesResponse> {
        self.calls
            .run(Call::new("ListNamespaces"), || async {
                let mut page = request.clone();
                let mut namespaces = Vec::new();
                loop {
                    let response = self.store.list_namespaces(&page).await?;
                    let mut skipped = 0;
                    for row in response.namespaces {
                        let namespace = self.convert(row)?;
                        let deleted =
                            info(&namespace.detail)?.state == NamespaceState::Deleted as i32;
                        if deleted && !include_deleted {
                            skipped += 1;
                        } else {
                            namespaces.push(namespace);
                        }
                    }
                    if response.next_page_token.is_empty() || skipped == 0 {
                        return Ok(ListNamespacesResponse {
                            namespaces,
                            next_page_token: response.next_page_token,
                        });
                    }
                    page = PageRequest {
                        page_size: skipped,
                        next_page_token: response.next_page_token,
                    };
                }
            })
            .await
    }

    /// Creates the namespace of the server's own workflows if it does not exist.
    pub async fn initialize_system_namespaces(&self, current_cluster_name: &str) -> Result<()> {
        let detail = NamespaceDetail {
            info: Some(NamespaceInfo {
                id: SYSTEM_NAMESPACE_ID.into(),
                name: SYSTEM_LOCAL_NAMESPACE.into(),
                state: NamespaceState::Registered as i32,
                description: "Temporal internal system namespace".into(),
                owner: "temporal-core@temporal.io".into(),
                ..Default::default()
            }),
            config: Some(NamespaceConfig {
                retention: Some(prost_types::Duration {
                    seconds: SYSTEM_NAMESPACE_RETENTION_SECONDS,
                    nanos: 0,
                }),
                history_archival_state: ArchivalState::Disabled as i32,
                visibility_archival_state: ArchivalState::Disabled as i32,
                ..Default::default()
            }),
            replication_config: Some(NamespaceReplicationConfig {
                active_cluster_name: current_cluster_name.into(),
                clusters: vec![current_cluster_name.into()],
                ..Default::default()
            }),
            failover_notification_version: -1,
            ..Default::default()
        };
        let call = Call::new("InitializeSystemNamespaces");
        match self.create(call, &Stored::new(detail), false).await {
            Err(PersistenceError::NamespaceAlreadyExists(_)) => Ok(()),
            result => result,
        }
    }

    /// The notification version of the namespace table.
    pub async fn get_metadata(&self) -> Result<i64> {
        self.calls
            .run(Call::new("GetMetadata"), || self.store.get_metadata())
            .await
    }

    /// Go's `ConvertInternalGetNamespaceResponse`.
    fn convert(&self, row: types::GetNamespaceResponse) -> Result<Namespace> {
        let mut detail = Stored::<NamespaceDetail>::from_blob(&row.namespace)?;
        info(&detail)?;
        let config = detail.config.get_or_insert_default();
        config.bad_binaries.get_or_insert_default();
        let replication = detail.replication_config.get_or_insert_default();
        if replication.active_cluster_name.is_empty() {
            replication.active_cluster_name = self.cluster_name.clone();
        }
        if replication.clusters.is_empty() {
            replication.clusters = vec![self.cluster_name.clone()];
        }
        Ok(Namespace {
            detail,
            is_global: row.is_global,
            notification_version: row.notification_version,
        })
    }
}

fn update_request(
    namespace: &Namespace,
    notification_version: i64,
) -> Result<types::UpdateNamespaceRequest> {
    let info = info(&namespace.detail)?;
    Ok(types::UpdateNamespaceRequest {
        id: info.id.clone(),
        name: info.name.clone(),
        namespace: namespace.detail.to_blob()?,
        notification_version,
        is_global: namespace.is_global,
    })
}

/// Go dereferences a nil pointer without it.
fn info(detail: &NamespaceDetail) -> Result<&NamespaceInfo> {
    detail
        .info
        .as_ref()
        .ok_or_else(|| PersistenceError::Internal("namespace record has no info".into()))
}

#[cfg(test)]
mod tests {
    use async_trait::async_trait;
    use temporal_common::error::{ErrorKind, ServiceError};

    use super::super::RetryPolicy;
    use super::*;
    use crate::blob::DataBlob;

    /// Answers every read with the same result.
    struct FixedStore(Result<types::GetNamespaceResponse>);

    #[async_trait]
    impl MetadataStore for FixedStore {
        fn name(&self) -> &str {
            "fixed"
        }
        async fn get_namespace(
            &self,
            _: &GetNamespaceRequest,
        ) -> Result<types::GetNamespaceResponse> {
            self.0.clone()
        }
        async fn create_namespace(&self, _: &types::CreateNamespaceRequest) -> Result<()> {
            unreachable!()
        }
        async fn update_namespace(&self, _: &types::UpdateNamespaceRequest) -> Result<()> {
            unreachable!()
        }
        async fn rename_namespace(&self, _: &types::RenameNamespaceRequest) -> Result<()> {
            unreachable!()
        }
        async fn delete_namespace(&self, _: &str) -> Result<()> {
            unreachable!()
        }
        async fn delete_namespace_by_name(&self, _: &str) -> Result<()> {
            unreachable!()
        }
        async fn list_namespaces(&self, _: &PageRequest) -> Result<types::ListNamespacesResponse> {
            unreachable!()
        }
        async fn get_metadata(&self) -> Result<i64> {
            unreachable!()
        }
    }

    /// The namespace registry remembers "not found", so no other failure may look like it.
    #[tokio::test]
    async fn only_a_missing_row_is_namespace_not_found() {
        async fn read(result: Result<types::GetNamespaceResponse>) -> ServiceError {
            let calls = Calls::new(RetryPolicy::NEVER, None);
            let manager = MetadataManager::new(Arc::new(FixedStore(result)), calls, "a".into());
            let request = GetNamespaceRequest {
                id: "id".into(),
                ..Default::default()
            };
            manager.get_namespace(&request).await.unwrap_err().into()
        }

        let missing = read(Err(PersistenceError::NamespaceNotFound("id".into()))).await;
        assert!(matches!(missing.kind(), ErrorKind::NamespaceNotFound(d) if d.namespace == "id"));

        let row = |data: &[u8]| {
            Ok(types::GetNamespaceResponse {
                namespace: DataBlob::proto3(data),
                is_global: false,
                notification_version: 1,
            })
        };
        let failures = [
            (
                Err(PersistenceError::Unavailable("down".into())),
                ErrorKind::Unavailable,
            ),
            (
                Err(PersistenceError::DeadlineExceeded("late".into())),
                ErrorKind::DeadlineExceeded,
            ),
            (
                Err(PersistenceError::Timeout("late".into())),
                ErrorKind::Unknown,
            ),
            (
                Err(PersistenceError::NotFound("other".into())),
                ErrorKind::NotFound(Default::default()),
            ),
            // Does not decode, and has no info.
            (row(&[0xff]), ErrorKind::DataLoss),
            (row(&[]), ErrorKind::Internal),
        ];
        for (result, kind) in failures {
            let description = format!("{result:?}");
            assert_eq!(read(result).await.kind(), &kind, "{description}");
        }
    }
}
