//! GetNamespaceInfoActivity with the pinned default replication resolver.
use async_trait::async_trait;
use temporal_common::error::{ErrorKind, ServiceError};
use temporal_common::headers::scope;
use temporal_persistence::manager::MetadataManager;
use temporal_persistence::types::GetNamespaceRequest;
use temporal_proto::temporal::server::api::persistence::v1::NamespaceDetail;
use temporal_workflow::Error;

use super::validation::NamespaceInfo;

#[async_trait]
pub trait NamespaceReader: Sync {
    async fn read(
        &self,
        request: &GetNamespaceRequest,
    ) -> Result<Option<NamespaceDetail>, ServiceError>;
}

#[async_trait]
impl NamespaceReader for MetadataManager {
    async fn read(
        &self,
        request: &GetNamespaceRequest,
    ) -> Result<Option<NamespaceDetail>, ServiceError> {
        Ok(Some(
            self.get_namespace(request).await?.detail.into_message(),
        ))
    }
}

/// Resolve the original selector in persistence. The parent checks the returned
/// identity, which may differ from the selector after a rename.
pub async fn get_namespace_info(
    metadata: &dyn NamespaceReader,
    current_cluster: &str,
    id: &str,
    name: &str,
) -> Result<NamespaceInfo, Error> {
    let request = GetNamespaceRequest {
        id: id.to_owned(),
        name: name.to_owned(),
    };
    let mut caller = scope::current_caller();
    caller.name = name.to_owned();
    let detail = scope::with_caller(caller, metadata.read(&request))
        .await
        .map_err(|error| {
            let cause = crate::service_error(&error);
            if matches!(error.kind(), ErrorKind::NamespaceNotFound(_)) {
                let selector = if name.is_empty() { id } else { name };
                Error::application(
                    format!("namespace {selector} is not found"),
                    "InvalidArgument",
                    true,
                )
                .with_cause(cause)
            } else {
                cause
            }
        })?;
    let corrupt = || Error::application("namespace info is corrupted", "", false);
    let detail = detail.ok_or_else(corrupt)?;
    let info = detail
        .info
        .filter(|info| !info.id.is_empty())
        .ok_or_else(corrupt)?;
    // The Go factory infers global status from the detail, not the row's global flag.
    let replication = detail.replication_config;
    let allowed = detail.failover_version == 0
        || replication.as_ref().is_some_and(|config| {
            config.active_cluster_name == current_cluster
                || !config
                    .clusters
                    .iter()
                    .any(|cluster| cluster == current_cluster)
        });
    let (active_cluster, clusters) = match replication {
        Some(config) => (config.active_cluster_name, Some(config.clusters)),
        None => (String::new(), None),
    };
    Ok(NamespaceInfo {
        namespace_id: info.id,
        namespace: info.name,
        active_cluster,
        clusters,
        current_cluster: current_cluster.to_owned(),
        can_delete_from_current_cluster: allowed,
    })
}
