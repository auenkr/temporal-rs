//! Local activities from service/worker/deletenamespace/activities.go.
pub mod contract;
pub mod executions;
#[cfg(feature = "delete-namespace-eval")]
pub mod guarded;
pub mod parent;
pub mod reclaim;
mod replay;
pub use replay::replay_completed;
pub mod resolution;
pub mod validation;
pub mod workflow;

use async_trait::async_trait;
use temporal_common::error::{ErrorKind, ServiceError};
use temporal_common::headers::scope;
use temporal_persistence::manager::MetadataManager;
use temporal_persistence::manager::metadata::Namespace;
use temporal_persistence::types::GetNamespaceRequest;
use temporal_proto::temporal::api::enums::v1::NamespaceState;

pub const GENERATE_DELETED_NAMESPACE_NAME: &str = "GenerateDeletedNamespaceNameActivity";

/// Use an authoritative name lookup, including deleted namespaces.
#[async_trait]
pub trait NameLookup: Sync {
    async fn lookup(&self, name: &str) -> Result<(), ServiceError>;
}

#[async_trait]
impl NameLookup for MetadataManager {
    async fn lookup(&self, name: &str) -> Result<(), ServiceError> {
        self.get_namespace(&GetNamespaceRequest {
            name: name.to_owned(),
            ..Default::default()
        })
        .await?;
        Ok(())
    }
}

#[derive(Debug, thiserror::Error)]
pub enum NameError {
    #[error("unable to get namespace details: {0}")]
    Lookup(#[source] ServiceError),
    #[error("unable to generate new name for deleted namespace {name}. ID {id:?} is not unique")]
    Exhausted { name: String, id: String },
}

/// Generate a candidate only. The workflow performs the rename separately.
pub async fn generate_deleted_namespace_name(
    metadata: &dyn NameLookup,
    id: &str,
    name: &str,
) -> Result<String, NameError> {
    let mut caller = scope::current_caller();
    caller.name = name.to_owned();
    // Go uses byte prefixes of an ASCII namespace ID and excludes the full ID.
    for length in 5..id.len() {
        let Some(prefix) = id.get(..length) else {
            continue;
        };
        let suffix = format!("-deleted-{prefix}");
        if name.ends_with(&suffix) {
            return Ok(name.to_owned());
        }
        let candidate = format!("{name}{suffix}");
        match scope::with_caller(caller.clone(), metadata.lookup(&candidate)).await {
            Ok(()) => continue,
            Err(err) if matches!(err.kind(), ErrorKind::NamespaceNotFound(_)) => {
                return Ok(candidate);
            }
            Err(err) => return Err(NameError::Lookup(err)),
        }
    }
    Err(NameError::Exhausted {
        name: name.to_owned(),
        id: id.to_owned(),
    })
}

pub const RENAME_NAMESPACE: &str = "RenameNamespaceActivity";

#[async_trait]
pub trait NamespaceRenamer: Sync {
    async fn rename(&self, previous: &str, new: &str) -> Result<(), ServiceError>;
}

#[async_trait]
impl NamespaceRenamer for MetadataManager {
    async fn rename(&self, previous: &str, new: &str) -> Result<(), ServiceError> {
        self.rename_namespace(previous, new).await?;
        Ok(())
    }
}

/// The worker supplies its dynamic gate and namespace lifecycle event sink.
pub trait RenameEvents: Sync {
    fn enabled(&self) -> bool;
    fn emit(&self, event: NamespaceRenamed<'_>);
}

pub struct NamespaceRenamed<'a> {
    pub phase: &'static str,
    pub namespace: &'a str,
    pub namespace_id: &'a str,
    pub renamed_to: &'a str,
}

/// A retry with an already resolved tombstone name is a no-op. For different
/// names, propagate even NamespaceNotFound from the authoritative write.
pub async fn rename_namespace(
    metadata: &dyn NamespaceRenamer,
    events: Option<&dyn RenameEvents>,
    id: &str,
    previous: &str,
    new: &str,
) -> Result<(), ServiceError> {
    if previous == new {
        return Ok(());
    }
    let mut caller = scope::current_caller();
    caller.name = previous.to_owned();
    scope::with_caller(caller, metadata.rename(previous, new)).await?;
    if let Some(sink) = events.filter(|sink| sink.enabled()) {
        sink.emit(NamespaceRenamed {
            phase: "namespace_renamed",
            namespace: previous,
            namespace_id: id,
            renamed_to: new,
        });
    }
    Ok(())
}

pub const MARK_NAMESPACE_DELETED: &str = "MarkNamespaceDeletedActivity";

#[async_trait]
pub trait DeletionMetadata: Sync {
    async fn table_version(&self) -> Result<i64, ServiceError>;
    async fn read_namespace(&self, name: &str) -> Result<Namespace, ServiceError>;
    async fn write_namespace(&self, namespace: &Namespace) -> Result<(), ServiceError>;
}

#[async_trait]
impl DeletionMetadata for MetadataManager {
    async fn table_version(&self) -> Result<i64, ServiceError> {
        Ok(self.get_metadata().await?)
    }

    async fn read_namespace(&self, name: &str) -> Result<Namespace, ServiceError> {
        Ok(self
            .get_namespace(&GetNamespaceRequest {
                name: name.to_owned(),
                ..Default::default()
            })
            .await?)
    }

    async fn write_namespace(&self, namespace: &Namespace) -> Result<(), ServiceError> {
        Ok(self.update_namespace(namespace).await?)
    }
}

pub async fn mark_namespace_deleted(
    metadata: &dyn DeletionMetadata,
    name: &str,
) -> Result<(), ServiceError> {
    let mut caller = scope::current_caller();
    caller.name = name.to_owned();
    scope::with_caller(caller, async {
        // The write condition is the table version observed before the row read.
        let version = metadata.table_version().await?;
        let mut row = metadata.read_namespace(name).await?;
        let info = row
            .detail
            .info
            .as_mut()
            .ok_or_else(|| ServiceError::internal("missing namespace info"))?;
        info.state = NamespaceState::Deleted as i32;
        row.notification_version = version;
        metadata.write_namespace(&row).await
    })
    .await
}
