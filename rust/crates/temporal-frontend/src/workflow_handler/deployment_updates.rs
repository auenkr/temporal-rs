//! Worker deployment mutations are updates on the system workflows in the user namespace.
mod compute;
mod create;
mod delete;
mod routing;
use temporal_common::{
    backoff::{self, Exponential},
    error::{ErrorKind, ServiceError},
    go::Duration,
};
use temporal_proto::temporal::{
    api::{
        common::v1::{Payloads, WorkflowExecution},
        enums::v1::{ResourceExhaustedCause, UpdateWorkflowExecutionLifecycleStage as Stage},
        failure::v1::failure::FailureInfo,
        update::v1::{self as update, outcome::Value},
        workflowservice::v1::*,
    },
    server::api::{deployment::v1 as deployment, historyservice::v1 as history},
};
use temporal_worker_versioning::{
    WORKER_DEPLOYMENT_VERSION_WORKFLOW_ID_PREFIX, WORKER_DEPLOYMENT_WORKFLOW_ID_PREFIX, version,
};
use temporal_workflow::value;
use tonic::Status;

use super::{Context, WorkflowHandler};

fn retryable(error: &ServiceError) -> bool {
    match error.kind() {
        ErrorKind::WorkflowNotReady => true,
        ErrorKind::MultiOperationExecution(errors) => errors.iter().flatten().any(retryable),
        ErrorKind::ResourceExhausted(detail) => matches!(
            detail.cause(),
            ResourceExhaustedCause::ConcurrentLimit | ResourceExhaustedCause::BusyWorkflow
        ),
        _ => matches!(
            error.message(),
            "workflow update was aborted"
                | "workflow operation can not be applied because workflow is closing"
        ),
    }
}

fn outcome(
    response: Option<UpdateWorkflowExecutionResponse>,
    target: Option<&str>,
    operation: &str,
    routing: Option<&routing::Change>,
) -> Result<Payloads, ServiceError> {
    let response =
        response.ok_or_else(|| ServiceError::internal("failed to update deployment workflow"))?;
    if response.stage() != Stage::Completed {
        return Err(ServiceError::workflow_not_ready(
            "deployment update in progress",
        ));
    }
    let failure = match response.outcome.and_then(|o| o.value) {
        Some(Value::Success(payloads)) => return Ok(payloads),
        Some(Value::Failure(failure)) => failure,
        None => {
            return Err(ServiceError::internal(
                "outcome missing success and failure",
            ));
        }
    };
    let creating_version = operation == "create-deployment-version";
    if let Some(change) = routing
        && let Some(result) = change.failure(&failure)
    {
        return result;
    }
    let compute = operation == "update-version-compute-config";
    if operation == "delete-version" {
        if let Some(FailureInfo::ApplicationFailureInfo(info)) = failure.failure_info.as_ref()
            && info.r#type == "Version not found in deployment"
        {
            return Ok(Payloads::default());
        }
        if let Some(cause) = failure.cause.as_ref()
            && let Some(FailureInfo::ApplicationFailureInfo(info)) = cause.failure_info.as_ref()
            && info.r#type == "FailedPrecondition"
        {
            return Err(ServiceError::failed_precondition(cause.message.clone()));
        }
    }
    let internal = |message: String| {
        if creating_version {
            return ServiceError::internal(format!("create deployment version failed: {message}"));
        }
        if operation == "create-deployment" {
            return ServiceError::internal(format!("create deployment failed {message}"));
        }
        if compute {
            ServiceError::internal(format!("update version compute config failed: {message}"))
        } else {
            ServiceError::internal(message)
        }
    };
    let Some(FailureInfo::ApplicationFailureInfo(info)) = failure.failure_info else {
        return Err(internal(failure.message));
    };
    Err(match info.r#type.as_str() {
        "worker deployment version already exists" if creating_version => {
            ServiceError::already_exists(format!(
                "Worker Deployment Version {} already exists",
                temporal_common::go::strconv::quote(target.unwrap_or_default())
            ))
        }
        "errTooManyVersions" if creating_version => ServiceError::resource_exhausted(
            ResourceExhaustedCause::WorkerDeploymentLimits,
            temporal_proto::temporal::api::enums::v1::ResourceExhaustedScope::Namespace,
            failure.message,
        ),
        "errLongHistory" => ServiceError::workflow_not_ready(failure.message),
        "worker deployment version deleted" => {
            ServiceError::not_found("Worker Deployment Version not found")
        }
        "worker deployment deleted" => ServiceError::not_found("Worker Deployment not found"),
        "FailedPrecondition" => ServiceError::failed_precondition(failure.message),
        "errInvalidComputeConfig" if compute || creating_version => {
            ServiceError::invalid_argument(failure.message)
        }
        "errWCILimitExceeded" if compute || creating_version => ServiceError::resource_exhausted(
            ResourceExhaustedCause::WorkerDeploymentLimits,
            temporal_proto::temporal::api::enums::v1::ResourceExhaustedScope::Namespace,
            failure.message,
        ),
        "errNoChange" if operation == "set-manager-identity" => {
            let result = deployment::SetManagerIdentityResponse {
                previous_manager_identity: target.unwrap_or_default().into(),
                conflict_token: value::first(info.details.as_ref())
                    .map(|p| p.data.clone())
                    .unwrap_or_default(),
            };
            return Ok(value::single(value::message(&result)));
        }
        _ => internal(failure.message),
    })
}

fn input(name: &str, args: &impl prost::Name, identity: String) -> update::Request {
    update::Request {
        input: Some(update::Input {
            name: name.into(),
            args: Some(value::single(value::message(args))),
            ..Default::default()
        }),
        meta: Some(update::Meta {
            update_id: uuid::Uuid::new_v4().to_string(),
            identity,
        }),
        ..Default::default()
    }
}

impl WorkflowHandler {
    async fn deployment_update(
        &self,
        context: Context,
        namespace: String,
        namespace_id: String,
        workflow_id: String,
        update: update::Request,
        target: Option<&str>,
    ) -> Result<Payloads, ServiceError> {
        let operation = update
            .input
            .as_ref()
            .map(|input| input.name.clone())
            .unwrap_or_default();
        let routing = routing::Change::from_update(&update)?;
        let request = history::UpdateWorkflowExecutionRequest {
            namespace_id,
            request: Some(UpdateWorkflowExecutionRequest {
                namespace,
                workflow_execution: Some(WorkflowExecution {
                    workflow_id,
                    ..Default::default()
                }),
                request: Some(update),
                wait_policy: Some(update::WaitPolicy {
                    lifecycle_stage: Stage::Completed.into(),
                }),
                ..Default::default()
            }),
        };
        backoff::retry(
            Exponential::new(Duration::from_millis(100)),
            retryable,
            context.deadline(),
            || async {
                let response = self
                    .history
                    .update_workflow_execution(context.call(request.clone()))
                    .await?;
                outcome(
                    response.into_inner().response,
                    target,
                    &operation,
                    routing.as_ref(),
                )
            },
        )
        .await
    }

    #[allow(deprecated)]
    pub(super) async fn update_worker_deployment_version_metadata(
        &self,
        context: Context,
        request: UpdateWorkerDeploymentVersionMetadataRequest,
    ) -> Result<UpdateWorkerDeploymentVersionMetadataResponse, Status> {
        if request.remove_entries.is_empty() && request.upsert_entries.is_empty() {
            return Err(ServiceError::invalid_argument(
                "At least one of remove_entries or upsert_entries must be provided",
            )
            .into());
        }
        let id = self.namespace_id(&request.namespace).await?;
        let version = request
            .deployment_version
            .or_else(|| version::external_from_string_v31(&request.version))
            .unwrap_or_default();
        let version_id = version::external_to_string(Some(&version));
        let workflow = format!("{WORKER_DEPLOYMENT_VERSION_WORKFLOW_ID_PREFIX}:{version_id}");
        let args = deployment::UpdateVersionMetadataArgs {
            identity: request.identity.clone(),
            upsert_entries: request.upsert_entries,
            remove_entries: request.remove_entries,
        };
        let update = input("update-version-metadata", &args, request.identity);
        let result = self
            .deployment_update(context, request.namespace, id, workflow, update, None)
            .await?;
        let response: deployment::UpdateVersionMetadataResponse =
            value::to_message(value::first(Some(&result)))
                .map_err(|e| Status::unknown(e.to_string()))?;
        Ok(UpdateWorkerDeploymentVersionMetadataResponse {
            metadata: response.metadata,
        })
    }
}

impl WorkflowHandler {
    #[allow(deprecated)]
    pub(super) async fn set_worker_deployment_manager(
        &self,
        context: Context,
        request: SetWorkerDeploymentManagerRequest,
    ) -> Result<SetWorkerDeploymentManagerResponse, Status> {
        use set_worker_deployment_manager_request::NewManagerIdentity;
        if request.identity.is_empty() {
            return Err(ServiceError::invalid_argument("Identity is required").into());
        }
        let id = self.namespace_id(&request.namespace).await?;
        version::validate_field(
            version::DEPLOYMENT_NAME_FIELD,
            &request.deployment_name,
            self.limits.max_id_length.get(),
        )?;
        let workflow = format!(
            "{WORKER_DEPLOYMENT_WORKFLOW_ID_PREFIX}:{}",
            request.deployment_name
        );
        let manager = match request.new_manager_identity {
            Some(NewManagerIdentity::ManagerIdentity(name)) => name,
            Some(NewManagerIdentity::Self_(true)) => request.identity.clone(),
            _ => String::new(),
        };
        let args = deployment::SetManagerIdentityArgs {
            identity: request.identity.clone(),
            manager_identity: manager.clone(),
            conflict_token: request.conflict_token,
        };
        let update = input("set-manager-identity", &args, request.identity);
        let result = self
            .deployment_update(
                context,
                request.namespace,
                id,
                workflow,
                update,
                Some(&manager),
            )
            .await?;
        let response: deployment::SetManagerIdentityResponse =
            value::to_message(value::first(Some(&result)))
                .map_err(|e| Status::unknown(e.to_string()))?;
        Ok(SetWorkerDeploymentManagerResponse {
            previous_manager_identity: response.previous_manager_identity,
            conflict_token: response.conflict_token,
        })
    }
}

impl WorkflowHandler {
    pub(super) async fn update_worker_deployment_version_compute_config(
        &self,
        context: Context,
        request: UpdateWorkerDeploymentVersionComputeConfigRequest,
    ) -> Result<UpdateWorkerDeploymentVersionComputeConfigResponse, Status> {
        if request.namespace.is_empty() {
            return Err(crate::errors::namespace_not_set().into());
        }
        let version = request.deployment_version.unwrap_or_default();
        if version.deployment_name.is_empty() {
            return Err(ServiceError::invalid_argument("deployment name cannot be empty").into());
        }
        if version.build_id.is_empty() {
            return Err(ServiceError::invalid_argument("build ID cannot be empty").into());
        }
        self.check_deployments(&request.namespace)?;
        let id = self.namespace_id(&request.namespace).await?;
        let request_id = if request.request_id.is_empty() {
            uuid::Uuid::new_v4().to_string()
        } else {
            request.request_id
        };
        let args = deployment::UpdateComputeConfigArgs {
            identity: request.identity.clone(),
            request_id,
            upsert_scaling_groups: request.compute_config_scaling_groups,
            remove_scaling_groups: request.remove_compute_config_scaling_groups,
        };
        let version_id = version::external_to_string(Some(&version));
        let workflow = format!("{WORKER_DEPLOYMENT_VERSION_WORKFLOW_ID_PREFIX}:{version_id}");
        let mut update = input("update-version-compute-config", &args, request.identity);
        update.meta.get_or_insert_default().update_id =
            format!("_update_compute_config_{}", args.request_id);
        if let Err(error) = self
            .deployment_update(context, request.namespace, id, workflow, update, None)
            .await
        {
            if matches!(error.kind(), ErrorKind::NotFound(_)) {
                return Err(ServiceError::not_found(format!(
                    "build ID '{}' not found in Worker Deployment '{}'",
                    version.build_id, version.deployment_name
                ))
                .into());
            }
            return Err(error.into());
        }
        Ok(UpdateWorkerDeploymentVersionComputeConfigResponse {})
    }
}
