use super::*;
use crate::namespace_handler::NamespaceHandler;

impl WorkflowHandler {
    pub fn with_visibility_reads(
        mut self,
        provider: temporal_persistence::archival::VisibilityProvider,
    ) -> Self {
        self.visibility_reads = Some(provider);
        self
    }

    /// Installs the namespace operations shared with OperatorService.
    pub fn with_namespaces(mut self, handler: Arc<NamespaceHandler>) -> Self {
        self.namespaces = Some(handler);
        self
    }

    pub(crate) fn namespaces(&self) -> Result<&NamespaceHandler, Status> {
        self.namespaces
            .as_deref()
            .ok_or_else(|| Status::unimplemented("namespace handler unavailable"))
    }

    pub(super) async fn register_namespace(
        &self,
        _: Context,
        request: RegisterNamespaceRequest,
    ) -> Result<RegisterNamespaceResponse, Status> {
        if self.is_too_long(&request.namespace) {
            return Err(ServiceError::invalid_argument("Namespace length exceeds limit.").into());
        }
        self.namespaces()?.register(request).await?;
        Ok(RegisterNamespaceResponse::default())
    }

    pub(super) async fn list_namespaces(
        &self,
        _: Context,
        request: ListNamespacesRequest,
    ) -> Result<ListNamespacesResponse, Status> {
        Ok(self.namespaces()?.list(request).await?)
    }

    pub(super) async fn describe_namespace(
        &self,
        _: Context,
        request: DescribeNamespaceRequest,
    ) -> Result<DescribeNamespaceResponse, Status> {
        Ok(self.namespaces()?.describe(request).await?)
    }

    pub(super) async fn update_namespace(
        &self,
        _: Context,
        request: UpdateNamespaceRequest,
    ) -> Result<UpdateNamespaceResponse, Status> {
        Ok(self.namespaces()?.update(request).await?)
    }

    pub(super) async fn deprecate_namespace(
        &self,
        _: Context,
        request: DeprecateNamespaceRequest,
    ) -> Result<DeprecateNamespaceResponse, Status> {
        self.namespaces()?.deprecate(&request.namespace).await?;
        Ok(DeprecateNamespaceResponse::default())
    }
}

impl WorkflowHandler {
    fn check_rule(
        &self,
        namespace: &str,
        method: &str,
        id: Option<&str>,
    ) -> Result<(), ServiceError> {
        if !self.limits.workflow_rules.value(namespace) {
            return Err(ServiceError::unimplemented(format!(
                "method {method} not supported"
            )));
        }
        if id == Some("") {
            return Err(ServiceError::invalid_argument(
                "Workflow Rule ID is not set.",
            ));
        }
        Ok(())
    }

    pub(super) async fn create_workflow_rule(
        &self,
        _: Context,
        request: CreateWorkflowRuleRequest,
    ) -> Result<CreateWorkflowRuleResponse, Status> {
        self.check_rule(
            &request.namespace,
            "CreateWorkflowRule",
            request.spec.as_ref().map(|s| s.id.as_str()),
        )?;
        let spec = request
            .spec
            .ok_or_else(|| ServiceError::invalid_argument("Rule Specification is not set."))?;
        if self.is_too_long(&spec.id) {
            return Err(
                ServiceError::invalid_argument("Workflow Rule Id length exceeds limit.").into(),
            );
        }
        let id = spec.id.clone();
        let rule = temporal_proto::temporal::api::rules::v1::WorkflowRule {
            spec: Some(spec),
            created_by_identity: request.identity,
            description: request.description,
            create_time: None,
        };
        let max = self.limits.max_rules.value(&request.namespace);
        let rule = self
            .namespaces()?
            .create_rule(&request.namespace, id, rule, max)
            .await?;
        Ok(CreateWorkflowRuleResponse {
            rule: Some(rule),
            job_id: String::new(),
        })
    }

    pub(super) async fn describe_workflow_rule(
        &self,
        _: Context,
        request: DescribeWorkflowRuleRequest,
    ) -> Result<DescribeWorkflowRuleResponse, Status> {
        self.check_rule(
            &request.namespace,
            "DescribeWorkflowRule",
            Some(&request.rule_id),
        )?;
        let mut rules = self.namespaces()?.rules(&request.namespace).await?;
        let rule = rules
            .remove(&request.rule_id)
            .ok_or_else(crate::namespace_handler::rules::missing_rule)?;
        Ok(DescribeWorkflowRuleResponse { rule: Some(rule) })
    }

    pub(super) async fn delete_workflow_rule(
        &self,
        _: Context,
        request: DeleteWorkflowRuleRequest,
    ) -> Result<DeleteWorkflowRuleResponse, Status> {
        self.check_rule(
            &request.namespace,
            "DeleteWorkflowRule",
            Some(&request.rule_id),
        )?;
        self.namespaces()?
            .delete_rule(&request.namespace, &request.rule_id)
            .await?;
        Ok(DeleteWorkflowRuleResponse {})
    }

    pub(super) async fn list_workflow_rules(
        &self,
        _: Context,
        request: ListWorkflowRulesRequest,
    ) -> Result<ListWorkflowRulesResponse, Status> {
        self.check_rule(&request.namespace, "ListWorkflowRules", None)?;
        let rules = self.namespaces()?.rules(&request.namespace).await?;
        Ok(ListWorkflowRulesResponse {
            rules: rules.into_values().collect(),
            ..Default::default()
        })
    }

    pub(super) async fn trigger_workflow_rule(
        &self,
        _: Context,
        _: TriggerWorkflowRuleRequest,
    ) -> Result<TriggerWorkflowRuleResponse, Status> {
        Err(ServiceError::unimplemented("method TriggerWorkflowRule not supported").into())
    }
}

impl WorkflowHandler {
    pub(super) async fn list_archived_workflow_executions(
        &self,
        _: Context,
        request: ListArchivedWorkflowExecutionsRequest,
    ) -> Result<ListArchivedWorkflowExecutionsResponse, Status> {
        let max = self.limits.archival_page_size.get() as i32;
        if request.page_size > 0 && request.page_size > max {
            return Err(ServiceError::invalid_argument(format!(
                "PageSize is larger than allowed {max}."
            ))
            .into());
        }
        self.namespaces()?.check_visibility_archival()?;
        let namespace = self.registry.by_name(&request.namespace).await?;
        if namespace.visibility_archival().state
            != temporal_proto::temporal::api::enums::v1::ArchivalState::Enabled
        {
            return Err(ServiceError::invalid_argument(
                "Namespace is not configured for visibility archival.",
            )
            .into());
        }
        let provider = self
            .visibility_reads
            .ok_or_else(|| ServiceError::unimplemented("visibility archiver unavailable"))?;
        if !request.query.trim().is_empty() {
            return Err(ServiceError::unimplemented("archived visibility filters").into());
        }
        let uri = namespace.visibility_archival().uri;
        let id = namespace.id().to_owned();
        let size = if request.page_size > 0 {
            request.page_size
        } else {
            max
        };
        let types = self.search_attributes.types().await?;
        let page = tokio::task::spawn_blocking(move || {
            let directory = provider.resolve(&uri)?;
            temporal_common::archival::read_visibility_page(
                &directory,
                &id,
                size as usize,
                &request.next_page_token,
            )
        })
        .await
        .map_err(|error| ServiceError::internal(error.to_string()))??;
        let mut executions = Vec::with_capacity(page.records.len());
        for record in page.records {
            use temporal_proto::temporal::api::common::v1::{WorkflowExecution, WorkflowType};
            use temporal_proto::temporal::api::workflow::v1::WorkflowExecutionInfo;

            let (search_attributes, error) =
                temporal_searchattribute::parse(&record.search_attributes, Some(&types));
            if let Some(error) = error {
                return Err(ServiceError::internal(error.to_string()).into());
            }
            let execution_time = record
                .execution_time
                .filter(|time| time.seconds != -62_135_596_800 || time.nanos != 0)
                .or(record.start_time);
            executions.push(WorkflowExecutionInfo {
                execution: Some(WorkflowExecution {
                    workflow_id: record.workflow_id,
                    run_id: record.run_id,
                }),
                r#type: Some(WorkflowType {
                    name: record.workflow_type_name,
                }),
                start_time: record.start_time,
                execution_time,
                close_time: record.close_time,
                execution_duration: record.execution_duration,
                status: record.status,
                history_length: record.history_length,
                memo: record.memo,
                search_attributes,
                ..Default::default()
            });
        }
        Ok(ListArchivedWorkflowExecutionsResponse {
            executions,
            next_page_token: page.next_page_token.into(),
        })
    }
}
