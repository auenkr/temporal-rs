//! Worker startup check matching Service.ensureSystemNamespaceExists.
use temporal_persistence::{
    PersistenceError, Result as PersistenceResult,
    manager::{MetadataManager, metadata::SYSTEM_LOCAL_NAMESPACE},
    types::GetNamespaceRequest,
};

const MISSING: &str = "temporal-system namespace does not exist";
const FAILED: &str = "failed to verify if temporal system namespace exists";

pub(super) async fn verify(manager: PersistenceResult<MetadataManager>) -> Result<(), String> {
    let manager = manager.map_err(|err| format!("{FAILED}: {err}"))?;
    let request = GetNamespaceRequest {
        name: SYSTEM_LOCAL_NAMESPACE.to_owned(),
        ..Default::default()
    };
    match manager.get_namespace(&request).await {
        Ok(_) => Ok(()),
        Err(err @ PersistenceError::NamespaceNotFound(_)) => Err(format!("{MISSING}: {err}")),
        Err(err) => Err(format!("{FAILED}: {err}")),
    }
}

#[cfg(test)]
mod tests;
