//! Check idempotency before charging the namespace deployment limit.
use super::*;
use history::execute_multi_operation_response::response::Response;
use temporal_common::go::strconv::quote;
use temporal_proto::temporal::api::{enums::v1::ResourceExhaustedScope, query::v1::WorkflowQuery};
use temporal_worker::deployment as worker;

fn exists(name: &str, auto: bool) -> ServiceError {
    let suffix = if auto {
        " (auto-created from worker polls)"
    } else {
        ""
    };
    ServiceError::already_exists(format!(
        "Worker Deployment with name {} already exists{suffix}",
        quote(name)
    ))
}

impl WorkflowHandler {
    async fn deployment_query<T: prost::Name + Default>(
        &self,
        context: &Context,
        namespace: &str,
        id: &str,
        workflow: &str,
        kind: &str,
    ) -> Result<T, Status> {
        let request = history::QueryWorkflowRequest {
            namespace_id: id.into(),
            request: Some(QueryWorkflowRequest {
                namespace: namespace.into(),
                execution: Some(WorkflowExecution {
                    workflow_id: workflow.into(),
                    ..Default::default()
                }),
                query: Some(WorkflowQuery {
                    query_type: kind.into(),
                    ..Default::default()
                }),
                ..Default::default()
            }),
        };
        let response = self
            .history
            .query_workflow(context.call(request))
            .await?
            .into_inner()
            .response
            .unwrap_or_default();
        if let Some(rejected) = response.query_rejected {
            return Err(ServiceError::internal(format!(
                "create request id query rejected with status {:?}",
                rejected.status()
            ))
            .into());
        }
        let result = response.query_result.ok_or_else(|| {
            ServiceError::internal("Did not receive create request id query result")
        })?;
        value::to_message(value::first(Some(&result))).map_err(|e| Status::unknown(e.to_string()))
    }

    pub(crate) async fn create_worker_deployment(
        &self,
        context: Context,
        request: CreateWorkerDeploymentRequest,
    ) -> Result<CreateWorkerDeploymentResponse, Status> {
        let namespace = request.namespace;
        let name = request.deployment_name;
        if namespace.is_empty() {
            return Err(crate::errors::namespace_not_set().into());
        }
        if name.is_empty() {
            return Err(ServiceError::invalid_argument("deployment name cannot be empty").into());
        }
        self.check_deployments(&namespace)?;
        let id = self.namespace_id(&namespace).await?;
        version::validate_field(
            version::DEPLOYMENT_NAME_FIELD,
            &name,
            self.limits.max_id_length.get(),
        )?;
        let workflow = format!("{WORKER_DEPLOYMENT_WORKFLOW_ID_PREFIX}:{name}");
        let request_id = if request.request_id.is_empty() {
            uuid::Uuid::new_v4().to_string()
        } else {
            request.request_id
        };
        let query = self.deployment_query::<deployment::CreateRequestIdQueryResponse>(
            &context,
            &namespace,
            &id,
            &workflow,
            "create-request-id",
        );
        match query.await {
            Ok(existing) if existing.request_id == request_id => {
                let current: deployment::QueryDescribeWorkerDeploymentResponse = self
                    .deployment_query(&context, &namespace, &id, &workflow, "describe-deployment")
                    .await?;
                return Ok(CreateWorkerDeploymentResponse {
                    conflict_token: current.state.unwrap_or_default().conflict_token,
                });
            }
            Ok(existing) => {
                return Err(exists(&name, existing.request_id.starts_with("_auto_create_")).into());
            }
            Err(error) if crate::errors::is_not_found(&error) => {}
            Err(error)
                if error.message() == "worker deployment deleted"
                    && matches!(
                        ServiceError::from(error.clone()).kind(),
                        ErrorKind::QueryFailed(_)
                    ) => {}
            Err(error) => return Err(error),
        }
        self.check_deployment_count(context.clone(), &namespace)
            .await?;
        let identity = request.identity;
        let args = deployment::CreateWorkerDeploymentArgs {
            identity: identity.clone(),
            request_id: request_id.clone(),
        };
        let mut update = input("create-deployment", &args, identity);
        update.meta.get_or_insert_default().update_id = format!("_create_{request_id}");
        let payloads = self
            .start_deployment_update(context, namespace, id, name, request_id, update)
            .await?;
        let result: deployment::CreateWorkerDeploymentResponse =
            value::to_message(value::first(Some(&payloads)))
                .map_err(|e| Status::unknown(e.to_string()))?;
        Ok(CreateWorkerDeploymentResponse {
            conflict_token: result.conflict_token,
        })
    }

    pub(super) async fn check_deployment_count(
        &self,
        context: Context,
        namespace: &str,
    ) -> Result<(), Status> {
        let count = self
            .count_workflow_executions(
                context,
                CountWorkflowExecutionsRequest {
                    namespace: namespace.into(),
                    query: worker::VISIBILITY_QUERY.into(),
                },
            )
            .await?;
        let limit = self.limits.max_deployments.value(namespace);
        if count.count >= limit {
            return Err(ServiceError::resource_exhausted(
                ResourceExhaustedCause::WorkerDeploymentLimits,
                ResourceExhaustedScope::Namespace,
                format!("reached maximum deployments in namespace ({limit})"),
            )
            .into());
        }
        Ok(())
    }

    pub(super) async fn start_deployment_update(
        &self,
        context: Context,
        namespace: String,
        id: String,
        name: String,
        request_id: String,
        update: update::Request,
    ) -> Result<Payloads, Status> {
        let workflow = format!("{WORKER_DEPLOYMENT_WORKFLOW_ID_PREFIX}:{name}");
        let identity = update
            .meta
            .as_ref()
            .map(|m| m.identity.clone())
            .unwrap_or_default();
        let operation = update
            .input
            .as_ref()
            .map(|i| i.name.clone())
            .unwrap_or_default();
        let args = deployment::WorkerDeploymentWorkflowArgs {
            namespace_name: namespace.clone(),
            namespace_id: id.clone(),
            deployment_name: name.clone(),
            state: Some(deployment::WorkerDeploymentLocalState {
                sync_batch_size: 25,
                create_request_id: request_id.clone(),
                last_modifier_identity: if operation == "create-deployment" {
                    identity.clone()
                } else {
                    String::new()
                },
                ..Default::default()
            }),
        };
        let start = worker::start_workflow(
            &namespace,
            workflow.clone(),
            worker::WORKFLOW_TYPE,
            &identity,
            &request_id,
            value::single(value::message(&args)),
        );
        let routing = routing::Change::from_update(&update)?;
        let update = UpdateWorkflowExecutionRequest {
            namespace,
            workflow_execution: Some(WorkflowExecution {
                workflow_id: workflow,
                ..Default::default()
            }),
            request: Some(update),
            wait_policy: Some(update::WaitPolicy {
                lifecycle_stage: Stage::Completed.into(),
            }),
            ..Default::default()
        };
        let request = worker::update_with_start(&id, start, update);
        let payloads = backoff::retry(
            Exponential::new(Duration::from_millis(100)),
            retryable,
            context.deadline(),
            || async {
                let response = self
                    .history
                    .execute_multi_operation(context.call(request.clone()))
                    .await?;
                let mut started = false;
                let mut updated = None;
                for op in response.into_inner().responses {
                    match op.response {
                        Some(Response::StartWorkflow(_)) => started = true,
                        Some(Response::UpdateWorkflow(result)) => updated = result.response,
                        None => {}
                    }
                }
                if !started {
                    return Err(ServiceError::internal(
                        "failed to start deployment workflow",
                    ));
                }
                if let Some(Value::Failure(failure)) = updated
                    .as_ref()
                    .and_then(|r| r.outcome.as_ref())
                    .and_then(|o| o.value.as_ref())
                    && let Some(FailureInfo::ApplicationFailureInfo(info)) =
                        failure.failure_info.as_ref()
                    && info.r#type == "worker deployment already exists"
                {
                    return Err(exists(&name, false));
                }
                outcome(updated, None, &operation, routing.as_ref())
            },
        )
        .await?;
        Ok(payloads)
    }
}

impl WorkflowHandler {
    pub(crate) async fn create_worker_deployment_version(
        &self,
        context: Context,
        request: CreateWorkerDeploymentVersionRequest,
    ) -> Result<CreateWorkerDeploymentVersionResponse, Status> {
        if request.namespace.is_empty() {
            return Err(crate::errors::namespace_not_set().into());
        }
        let v = request.deployment_version.unwrap_or_default();
        if v.deployment_name.is_empty() {
            return Err(ServiceError::invalid_argument("deployment name cannot be empty").into());
        }
        if v.build_id.is_empty() {
            return Err(ServiceError::invalid_argument("build ID cannot be empty").into());
        }
        self.check_deployments(&request.namespace)?;
        let id = self.namespace_id(&request.namespace).await?;
        let max = self.limits.max_id_length.get();
        version::validate_field(version::DEPLOYMENT_NAME_FIELD, &v.deployment_name, max)?;
        version::validate_field(version::BUILD_ID_FIELD, &v.build_id, max)?;
        let request_id = if request.request_id.is_empty() {
            uuid::Uuid::new_v4().to_string()
        } else {
            request.request_id
        };
        let workflow = format!(
            "{WORKER_DEPLOYMENT_WORKFLOW_ID_PREFIX}:{}",
            v.deployment_name
        );
        let args = deployment::CreateWorkerDeploymentVersionArgs {
            identity: request.identity.clone(),
            request_id,
            version: version::external_to_string_v31(Some(&v)),
            compute_config: request.compute_config,
        };
        let mut update = input("create-deployment-version", &args, request.identity);
        update.meta.get_or_insert_default().update_id =
            format!("_create_version_{}", args.request_id);
        if let Err(error) = self
            .deployment_update(
                context,
                request.namespace,
                id,
                workflow,
                update,
                Some(&args.version),
            )
            .await
        {
            if matches!(error.kind(), ErrorKind::NotFound(_)) {
                return Err(ServiceError::not_found(format!("no Worker Deployment found with name '{}'; does your Worker Deployment have pollers?", v.deployment_name)).into());
            }
            return Err(error.into());
        }
        Ok(CreateWorkerDeploymentVersionResponse {})
    }
}
