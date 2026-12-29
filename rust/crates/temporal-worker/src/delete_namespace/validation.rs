//! Parent workflow eligibility checks and read-only deletion guards.
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use temporal_common::error::ServiceError;
use temporal_persistence::manager::metadata::{SYSTEM_LOCAL_NAMESPACE, SYSTEM_NAMESPACE_ID};
use temporal_persistence::manager::nexus_endpoint::{
    ListNexusEndpointsResponse, NexusEndpointManager,
};
use temporal_persistence::types::ListNexusEndpointsRequest;
use temporal_proto::temporal::server::api::persistence::v1::nexus_endpoint_target::Variant;
use temporal_workflow::{Context, Error, value};

use super::workflow::{DeleteNamespaceResult, mark_and_rename, options};

pub const GET_INFO: &str = "GetNamespaceInfoActivity";
pub const CHECK_PROTECTED: &str = "ValidateProtectedNamespacesActivity";
pub const CHECK_NEXUS: &str = "ValidateNexusEndpointsActivity";
const CLUSTER_VERSION: &str = "delete-namespace-cluster-eligibility-validation";

/// JSON result of the local metadata lookup. Old markers can lack the resolver decision.
#[derive(Default, Serialize, Deserialize)]
#[serde(default, rename_all = "PascalCase")]
pub struct NamespaceInfo {
    #[serde(rename = "NamespaceID")]
    pub namespace_id: String,
    pub namespace: String,
    pub clusters: Option<Vec<String>>,
    pub active_cluster: String,
    pub current_cluster: String,
    pub can_delete_from_current_cluster: bool,
}

fn denied(message: impl Into<String>) -> Error {
    Error::application(message, "FailedPrecondition", true)
}

fn eligible(info: &NamespaceInfo, version: i32) -> bool {
    if version == -1 {
        !info
            .clusters
            .as_deref()
            .unwrap_or_default()
            .contains(&info.current_cluster)
            || info.active_cluster == info.current_cluster
    } else {
        info.can_delete_from_current_cluster
    }
}

/// Enter the mutation sequence only after all checks on the resolved identity.
pub async fn validate_and_mark(
    ctx: &Context,
    id: &str,
    name: &str,
) -> Result<DeleteNamespaceResult, Error> {
    let invalid = |message: &str| Error::application(message, "InvalidArgument", true);
    match (id.is_empty(), name.is_empty()) {
        (true, true) => return Err(invalid("namespace or namespace ID is required")),
        (false, false) => return Err(invalid("only one of namespace or namespace ID must be set")),
        _ => {}
    }
    let result = ctx
        .execute_local_activity(options(), GET_INFO, [value::json(id), value::json(name)])
        .get()
        .await?;
    let info: NamespaceInfo = value::from_json(value::first(result.as_ref()))
        .map_err(|err| Error::application(err.to_string(), "", false))?;
    let (id, name) = (info.namespace_id.as_str(), info.namespace.as_str());
    if name == SYSTEM_LOCAL_NAMESPACE || id == SYSTEM_NAMESPACE_ID {
        return Err(denied("unable to delete system namespace"));
    }
    if !eligible(&info, ctx.get_version(CLUSTER_VERSION, -1, 1)) {
        let cluster = &info.current_cluster;
        return Err(denied(format!(
            "namespace {name} is passive in current cluster {cluster}: remove cluster {cluster} from cluster list or make namespace active in this cluster and retry"
        )));
    }
    ctx.execute_local_activity(options(), CHECK_PROTECTED, [value::json(name)])
        .get()
        .await?;
    ctx.execute_local_activity(options(), CHECK_NEXUS, [value::json(id), value::json(name)])
        .get()
        .await?;
    mark_and_rename(ctx, id, name).await
}

pub fn validate_protected(name: &str, protected: &[String]) -> Result<(), Error> {
    if protected.iter().any(|item| item == name) {
        return Err(denied(format!(
            "namespace {name} is protected from deletion"
        )));
    }
    Ok(())
}

#[async_trait]
pub trait EndpointPages: Sync {
    async fn list(
        &self,
        request: &ListNexusEndpointsRequest,
    ) -> Result<ListNexusEndpointsResponse, ServiceError>;
}

#[async_trait]
impl EndpointPages for NexusEndpointManager {
    async fn list(
        &self,
        request: &ListNexusEndpointsRequest,
    ) -> Result<ListNexusEndpointsResponse, ServiceError> {
        Ok(self.list_nexus_endpoints(request).await?)
    }
}

pub async fn validate_nexus(
    store: &dyn EndpointPages,
    id: &str,
    name: &str,
    allow_target: bool,
    page_size: impl Fn() -> i32 + Send,
) -> Result<(), Error> {
    if allow_target {
        return Ok(());
    }
    let mut token = Vec::new();
    loop {
        let request = ListNexusEndpointsRequest {
            last_known_table_version: 0,
            next_page_token: token,
            page_size: page_size(),
        };
        let page = store.list(&request).await.map_err(|err| {
            Error::application(
                format!("unable to list Nexus endpoints for namespace {name}: {err}"),
                "wrapError",
                false,
            )
            .with_cause(crate::service_error(&err))
        })?;
        for entry in page.entries {
            let spec = entry.endpoint.spec.as_ref();
            // Go's chained protobuf getters return the empty ID for a missing worker.
            let target = match spec
                .and_then(|s| s.target.as_ref())
                .and_then(|t| t.variant.as_ref())
            {
                Some(Variant::Worker(worker)) => worker.namespace_id.as_str(),
                _ => "",
            };
            if target == id {
                return Err(denied(format!(
                    "cannot delete a namespace that is a target of a Nexus endpoint {}",
                    spec.map_or("", |s| s.name.as_str())
                )));
            }
        }
        token = page.next_page_token;
        if token.is_empty() {
            return Ok(());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cluster_version_preserves_legacy_decision() {
        let mut info = NamespaceInfo {
            current_cluster: "west".into(),
            active_cluster: "east".into(),
            clusters: Some(vec!["west".into()]),
            can_delete_from_current_cluster: true,
            ..Default::default()
        };
        assert!(!eligible(&info, -1));
        assert!(eligible(&info, 1));
        info.clusters = None;
        info.can_delete_from_current_cluster = false;
        assert!(eligible(&info, -1));
        assert!(!eligible(&info, 1));
    }
}
