//! Namespace-bound reads for explicitly injected restore activities.
use super::{BATCH_NAMESPACE, GLOBAL_NAMESPACE, REPLICATION, Service, Shared, schedule_invariants};
use async_trait::async_trait;
use std::sync::Arc;
use temporal_common::{error::ServiceError, primitives::SYSTEM_NAMESPACE_ID};
use temporal_namespace::Namespace;
use temporal_persistence_visibility_manager::{
    CountWorkflowExecutionsRequest, ListWorkflowExecutionsRequest, VisibilityManager,
};
use temporal_proto::temporal::api::enums::v1::NamespaceState;
use temporal_worker::restore_namespace::{Page, Provider, Visibility};

fn dedicated(name: &str) -> bool {
    name.strip_prefix("evals-restore-").is_some_and(|suffix| {
        !suffix.is_empty()
            && suffix
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-')
    })
}

/// Explicit composition for one local restore target. Stock startup does not call this.
pub async fn build_scoped(shared: &Shared, target: &str) -> Result<Box<dyn Service>, String> {
    let control = std::env::var(GLOBAL_NAMESPACE).map_err(|e| e.to_string())?;
    if !dedicated(&control)
        || !dedicated(target)
        || target == control
        || std::env::var_os(BATCH_NAMESPACE).is_some()
        || std::env::var_os(REPLICATION).is_some()
    {
        return Err("restore needs distinct isolated control and target namespaces".into());
    }
    let current = shared.cluster.current_cluster_name();
    let registry = &shared.namespaces;
    let owner = registry
        .by_name(&control)
        .await
        .map_err(|e| e.to_string())?;
    let ns = registry.by_name(target).await.map_err(|e| e.to_string())?;
    if owner.id() == ns.id() {
        return Err("restore control and target share a namespace ID".into());
    }
    for (entry, name) in [(&owner, control.as_str()), (&ns, target)] {
        if entry.name() != name
            || entry.id() == SYSTEM_NAMESPACE_ID
            || entry.state() != NamespaceState::Registered
            || entry.is_global()
            || entry.active_cluster_name() != current
        {
            return Err("restore needs two distinct registered local namespaces".into());
        }
    }
    let manager = schedule_invariants::store(
        &shared.config.persistence,
        &shared.dynamic_config,
        shared.namespaces.clone(),
        shared.metrics.clone(),
    )
    .await?;
    let visibility = RestoreVisibility::new(manager, ns.id().into(), target.into())?;
    let admin = shared.clients.admin(current).map_err(|e| e.to_string())?;
    let local = current.to_owned();
    let provider = Provider::for_namespace(
        ns.id().into(),
        shared.namespaces.clone(),
        Arc::new(move |cluster| {
            if cluster != local {
                return Err(ServiceError::invalid_argument("non-local restore request"));
            }
            Ok(admin.clone())
        }),
        current.to_owned(),
        Arc::new(visibility),
        shared.dynamic_config.clone(),
    );
    super::build_with_restore(shared, Some(Arc::new(provider))).await
}

pub struct RestoreVisibility {
    manager: Arc<dyn VisibilityManager>,
    id: String,
    name: String,
}

impl RestoreVisibility {
    pub fn new(
        manager: Arc<dyn VisibilityManager>,
        id: String,
        name: String,
    ) -> Result<Self, String> {
        if id == SYSTEM_NAMESPACE_ID || uuid::Uuid::parse_str(&id).is_err() || !dedicated(&name) {
            return Err("expected a dedicated restore target namespace".into());
        }
        Ok(Self { manager, id, name })
    }

    fn check(&self, ns: &Namespace) -> Result<(), ServiceError> {
        if ns.id() != self.id || ns.name() != self.name {
            return Err(ServiceError::invalid_argument(
                "unexpected restore visibility scope",
            ));
        }
        Ok(())
    }
}

#[async_trait]
impl Visibility for RestoreVisibility {
    async fn count(&self, ns: &Namespace, query: &str) -> Result<i64, ServiceError> {
        self.check(ns)?;
        let response = self
            .manager
            .count_workflow_executions(&CountWorkflowExecutionsRequest {
                namespace_id: self.id.clone(),
                namespace: self.name.clone(),
                query: query.into(),
            })
            .await?;
        Ok(response.count)
    }

    async fn list(
        &self,
        ns: &Namespace,
        query: &str,
        size: i32,
        token: &[u8],
    ) -> Result<Page, ServiceError> {
        self.check(ns)?;
        let page = self
            .manager
            .list_workflow_executions(&ListWorkflowExecutionsRequest {
                namespace_id: self.id.clone(),
                namespace: self.name.clone(),
                query: query.into(),
                page_size: size,
                next_page_token: token.to_vec(),
            })
            .await?;
        Ok(Page {
            executions: page.executions,
            next_token: page.next_page_token,
        })
    }
}
