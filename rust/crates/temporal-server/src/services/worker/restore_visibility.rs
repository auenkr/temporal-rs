//! Namespace-bound reads for explicitly injected restore activities.
use async_trait::async_trait;
use std::sync::Arc;
use temporal_common::{error::ServiceError, primitives::SYSTEM_NAMESPACE_ID};
use temporal_namespace::Namespace;
use temporal_persistence_visibility_manager::{
    CountWorkflowExecutionsRequest, ListWorkflowExecutionsRequest, VisibilityManager,
};
use temporal_worker::restore_namespace::{Page, Visibility};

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
        if id == SYSTEM_NAMESPACE_ID
            || uuid::Uuid::parse_str(&id).is_err()
            || !name.strip_prefix("evals-restore-").is_some_and(|suffix| {
                !suffix.is_empty()
                    && suffix
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b == b'-')
            })
        {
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
