use super::*;
use temporal_dynamicconfig::{Collection, keys};
use temporal_namespace::Registry as Namespaces;

struct Verified {
    scope: Option<String>,
    inventory: PersistentBranches,
    namespaces: Arc<Namespaces>,
    admin: Arc<dyn AdminService>,
    config: Arc<Collection>,
}

impl PersistentBranches {
    /// Recheck verification after opening SQL. A config change during startup
    /// must never silently grant or drop the requested capability.
    pub fn configured(
        self,
        namespaces: Arc<Namespaces>,
        retention: Option<(String, Arc<dyn AdminService>)>,
        config: Arc<Collection>,
    ) -> Result<Arc<dyn Branches>, String> {
        let verify = keys::HISTORY_SCANNER_VERIFY_RETENTION.get(&config).get();
        match (verify, retention) {
            (false, None) => Ok(Arc::new(self)),
            (true, Some((name, admin))) => {
                crate::global::check_namespace(&name)?;
                Ok(Arc::new(Verified {
                    scope: Some(name),
                    inventory: self,
                    namespaces,
                    admin,
                    config,
                }))
            }
            _ => Err("history retention verification and scoped Admin must agree".into()),
        }
    }

    /// Supply the current cluster's Admin and namespace registry together.
    /// Plain inventories never acquire retention authority via dynamic config.
    pub fn with_retention(
        self,
        namespaces: Arc<Namespaces>,
        admin: Arc<dyn AdminService>,
        config: Arc<Collection>,
    ) -> Arc<dyn Branches> {
        Arc::new(Verified {
            scope: None,
            inventory: self,
            namespaces,
            admin,
            config,
        })
    }
}

#[async_trait::async_trait]
impl Branches for Verified {
    fn full_pages(&self) -> bool {
        self.inventory.full_pages()
    }

    async fn page(
        &self,
        size: i32,
        token: Vec<u8>,
    ) -> Result<GetAllHistoryTreeBranchesResponse, ServiceError> {
        self.inventory.page(size, token).await
    }

    async fn delete(&self, request: DeleteHistoryBranchRequest) -> Result<(), ServiceError> {
        self.inventory.delete(request).await
    }

    async fn describe(
        &self,
        namespace: &str,
        workflow: &str,
        run: &str,
    ) -> Result<(), ServiceError> {
        let response = self
            .inventory
            .describe_state(namespace, workflow, run)
            .await?;
        if !keys::HISTORY_SCANNER_VERIFY_RETENTION
            .get(&self.config)
            .get()
        {
            return Ok(());
        }
        // Only describe_state errors may enter inspect's orphan deletion arm.
        self.verify(&response, namespace, workflow, run)
            .await
            .map_err(|err| match err.kind() {
                ErrorKind::NotFound(_) | ErrorKind::NamespaceNotFound(_) => {
                    ServiceError::internal(format!("retention verification: {err}"))
                }
                _ => err,
            })
    }
}

impl Verified {
    async fn verify(
        &self,
        response: &DescribeMutableStateResponse,
        namespace: &str,
        workflow: &str,
        run: &str,
    ) -> Result<(), ServiceError> {
        let Some(state) = &response.database_mutable_state else {
            return Ok(());
        };
        let Some(execution) = &state.execution_state else {
            return Ok(());
        };
        if execution.state() != WorkflowExecutionState::Completed {
            return Ok(());
        }
        let info = state
            .execution_info
            .as_ref()
            .ok_or_else(|| ServiceError::internal("completed execution missing execution info"))?;
        let target = (&*info.namespace_id, &*info.workflow_id, &*execution.run_id);
        if target != (namespace, workflow, run) {
            return Err(ServiceError::internal("retention target mismatch"));
        }
        let resolved = self.namespaces.by_id(namespace).await;
        let buffer = keys::EXECUTION_DATA_DURATION_BUFFER.get(&self.config).get();
        apply_retention(
            self.admin.as_ref(),
            response,
            Utc::now(),
            TimeDelta::nanoseconds(buffer.as_nanos()),
            |_| {
                let ns = resolved?;
                if ns.id() != namespace {
                    return Err(ServiceError::internal("resolved namespace ID mismatch"));
                }
                if self.scope.as_deref().is_some_and(|name| name != ns.name()) {
                    return Err(ServiceError::internal("retention namespace outside scope"));
                }
                let retention = TimeDelta::nanoseconds(ns.retention().as_nanos());
                Ok((ns.name().to_owned(), retention))
            },
        )
        .await
    }
}
