//! Deleting a version updates the parent deployment, not the version workflow.
use super::*;
use temporal_common::go::strconv::quote;

impl WorkflowHandler {
    pub(crate) async fn delete_worker_deployment(
        &self,
        context: Context,
        request: DeleteWorkerDeploymentRequest,
    ) -> Result<DeleteWorkerDeploymentResponse, Status> {
        let id = self.namespace_id(&request.namespace).await?;
        let name = request.deployment_name;
        version::validate_field(
            version::DEPLOYMENT_NAME_FIELD,
            &name,
            self.limits.max_id_length.get(),
        )?;
        let workflow = format!("{WORKER_DEPLOYMENT_WORKFLOW_ID_PREFIX}:{name}");
        let args = deployment::DeleteDeploymentArgs {
            identity: request.identity.clone(),
        };
        let update = input("delete-deployment", &args, request.identity);
        let result = self
            .deployment_update(context, request.namespace, id, workflow, update, None)
            .await;
        if let Err(error) = result
            && !matches!(error.kind(), ErrorKind::NotFound(_))
        {
            return Err(error.into());
        }
        Ok(DeleteWorkerDeploymentResponse {})
    }

    #[allow(deprecated)]
    pub(crate) async fn delete_worker_deployment_version(
        &self,
        context: Context,
        request: DeleteWorkerDeploymentVersionRequest,
    ) -> Result<DeleteWorkerDeploymentVersionResponse, Status> {
        let id = self.namespace_id(&request.namespace).await?;
        let raw = match request.deployment_version {
            Some(v) => version::external_to_string_v31(Some(&v)),
            None => request.version,
        };
        let parsed = version::from_string_v31(&raw).map_err(|_| {
            ServiceError::invalid_argument(format!(
                "invalid version string {}, expected format is \"<deployment_name>.<build_id>\"",
                quote(&raw)
            ))
        })?.unwrap_or_default();
        let name = &parsed.deployment_name;
        version::validate_field(
            version::DEPLOYMENT_NAME_FIELD,
            name,
            self.limits.max_id_length.get(),
        )?;
        let workflow = format!("{WORKER_DEPLOYMENT_WORKFLOW_ID_PREFIX}:{name}");
        let args = deployment::DeleteVersionArgs {
            identity: request.identity.clone(),
            version: version::to_string_v31(Some(&parsed)),
            skip_drainage: request.skip_drainage,
            ..Default::default()
        };
        let update = if request.identity.is_empty() {
            let identity = uuid::Uuid::new_v4().to_string();
            let args = deployment::DeleteVersionArgs {
                identity: identity.clone(),
                ..args
            };
            let mut update = input("delete-version", &args, identity.clone());
            update.meta.get_or_insert_default().update_id = identity;
            update
        } else {
            input("delete-version", &args, request.identity)
        };
        self.deployment_update(context, request.namespace, id, workflow, update, None)
            .await?;
        Ok(DeleteWorkerDeploymentVersionResponse {})
    }
}
