//! Maps the preallocated custom search attributes of the cluster metadata, such as `Keyword01`, in
//! the Elasticsearch visibility indexes (`go/service/history/preallocated_search_attributes.go`).
//!
//! The mapping of these indexes is not dynamic: values of other fields are stored, but queries do
//! not find them.
use std::sync::Arc;

use temporal_common::backoff::{self, Exponential};
use temporal_common::error::ServiceError;
use temporal_common::go::Duration;
use temporal_persistence_visibility_manager::VisibilityManager;
use temporal_searchattribute::{Provider, TypeMap, sadefs};

const ATTEMPT_TIMEOUT: Duration = Duration::from_secs(30);
const RETRIES: Exponential = Exponential::new(Duration::SECOND)
    .maximum(Duration::MINUTE)
    .expiration(Duration::from_secs(600));

/// Each index gets the fields that are registered for it. An index that fails does not prevent the
/// others. Drop the future to cancel.
pub(super) async fn register(visibility: Arc<dyn VisibilityManager>, types: Arc<dyn Provider>) {
    let managers = visibility
        .stores()
        .map_or_else(|| vec![visibility], Vec::from);
    for manager in managers {
        // Other stores have these columns from the start.
        if manager.store_names().first().map(String::as_str) != Some("elasticsearch") {
            continue;
        }
        let index = manager.index_name();
        let attempt = || register_index(&*manager, &*types);
        match backoff::retry(RETRIES, |_| true, None, attempt).await {
            Ok(()) => tracing::info!(
                index,
                "Registered pre-allocated custom search attribute mappings."
            ),
            Err(error) => tracing::error!(
                index,
                %error,
                "Failed to register pre-allocated custom search attribute mappings."
            ),
        }
    }
}

async fn register_index(
    manager: &dyn VisibilityManager,
    types: &dyn Provider,
) -> Result<(), ServiceError> {
    let types = types.search_attributes(manager.index_name(), false).await?;
    let fields: TypeMap = types
        .custom()
        .iter()
        .filter(|(name, value_type)| sadefs::is_preallocated_field(name, **value_type))
        .map(|(name, value_type)| (name.clone(), *value_type))
        .collect();
    if fields.is_empty() {
        return Ok(());
    }
    tokio::time::timeout(
        ATTEMPT_TIMEOUT.to_std(),
        manager.add_search_attributes(&fields),
    )
    .await
    .map_err(|_| ServiceError::deadline_exceeded("context deadline exceeded"))??;
    Ok(())
}
