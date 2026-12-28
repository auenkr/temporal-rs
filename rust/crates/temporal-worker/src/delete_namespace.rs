//! Local activities from service/worker/deletenamespace/activities.go.
use async_trait::async_trait;
use temporal_common::error::{ErrorKind, ServiceError};
use temporal_common::headers::scope;
use temporal_persistence::manager::MetadataManager;
use temporal_persistence::types::GetNamespaceRequest;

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
