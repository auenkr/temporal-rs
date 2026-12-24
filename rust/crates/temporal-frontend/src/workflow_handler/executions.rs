//! Changes to existing executions and their activities.

use temporal_common::{backoff::cron, error::ServiceError};
use temporal_proto::temporal::{
    api::{
        common::v1::WorkflowExecution, enums::v1::ResetReapplyType,
        workflow::v1::post_reset_operation::Variant, workflowservice::v1::*,
    },
    server::api::historyservice::v1 as history,
};
use temporal_validation::{defaults, priorities, size};
use tonic::Status;

use super::{Context, WorkflowHandler, validate_execution};
use crate::{errors, field_mask};

/// They distinguish requests of users from those of the server.
pub(super) const DEFAULT_TERMINATE_REASON: &str = "terminated by user via frontend";
pub(super) const DEFAULT_TERMINATE_IDENTITY: &str = "frontend-service";

fn validate_activity(
    execution: Option<&WorkflowExecution>,
    has_activity: bool,
) -> Result<(), ServiceError> {
    if execution.is_none_or(|execution| execution.workflow_id.is_empty()) {
        return Err(errors::workflow_id_not_set());
    }
    if !has_activity {
        return Err(errors::activity_not_set());
    }
    Ok(())
}

impl WorkflowHandler {
    pub(super) async fn request_cancel_workflow_execution(
        &self,
        context: Context,
        request: RequestCancelWorkflowExecutionRequest,
    ) -> Result<RequestCancelWorkflowExecutionResponse, Status> {
        validate_execution(request.workflow_execution.as_ref())?;
        self.links
            .validate(&request.namespace, &request.links, &[])?;
        let request = history::RequestCancelWorkflowExecutionRequest {
            namespace_id: self.namespace_id(&request.namespace).await?,
            cancel_request: Some(request),
            ..Default::default()
        };
        self.history
            .request_cancel_workflow_execution(context.call(request))
            .await?;
        Ok(RequestCancelWorkflowExecutionResponse::default())
    }

    pub(super) async fn signal_workflow_execution(
        &self,
        context: Context,
        request: SignalWorkflowExecutionRequest,
    ) -> Result<SignalWorkflowExecutionResponse, Status> {
        let execution = validate_execution(request.workflow_execution.as_ref())?;
        if request.signal_name.is_empty() {
            return Err(errors::signal_name_not_set().into());
        }
        if self.is_too_long(&request.signal_name) {
            return Err(errors::signal_name_too_long().into());
        }
        if self.is_too_long(&request.request_id) {
            return Err(errors::request_id_too_long().into());
        }
        self.links
            .validate(&request.namespace, &request.links, &[])?;
        let namespace_id = self.namespace_id(&request.namespace).await?;
        self.check_blob_size(
            &context,
            "SignalWorkflowExecution",
            (&request.namespace, &namespace_id),
            execution,
            size::optional_payloads(request.input.as_ref()),
        )?;
        let request = history::SignalWorkflowExecutionRequest {
            namespace_id,
            signal_request: Some(request),
            ..Default::default()
        };
        let response = self
            .history
            .signal_workflow_execution(context.call(request))
            .await?;
        Ok(SignalWorkflowExecutionResponse {
            link: response.into_inner().link,
        })
    }

    pub(super) async fn signal_with_start_workflow_execution(
        &self,
        context: Context,
        mut request: SignalWithStartWorkflowExecutionRequest,
    ) -> Result<SignalWithStartWorkflowExecutionResponse, Status> {
        cron::validate(&request.cron_schedule)?;
        self.requests
            .validate_signal_with_start(&mut request)
            .await?;
        let request = history::SignalWithStartWorkflowExecutionRequest {
            namespace_id: self.namespace_id(&request.namespace).await?,
            signal_with_start_request: Some(request),
        };
        let response = self
            .history
            .signal_with_start_workflow_execution(context.call(request))
            .await?
            .into_inner();
        Ok(SignalWithStartWorkflowExecutionResponse {
            run_id: response.run_id,
            first_execution_run_id: response.first_execution_run_id,
            started: response.started,
            signal_link: response.signal_link,
        })
    }

    pub(super) async fn reset_workflow_execution(
        &self,
        context: Context,
        mut request: ResetWorkflowExecutionRequest,
    ) -> Result<ResetWorkflowExecutionResponse, Status> {
        if request.request_id.is_empty() {
            return Err(errors::request_id_not_set().into());
        }
        if self.is_too_long(&request.request_id) {
            return Err(errors::request_id_too_long().into());
        }
        validate_execution(request.workflow_execution.as_ref())?;
        #[allow(deprecated)]
        let reapply_type = &mut request.reset_reapply_type;
        defaults::reset_reapply_type(reapply_type);
        if ResetReapplyType::try_from(*reapply_type).is_err() {
            let message = format!("unknown reset reapply type: {reapply_type}");
            return Err(ServiceError::internal(message).into());
        }
        for operation in &mut request.post_reset_operations {
            if let Some(Variant::UpdateWorkflowOptions(update)) = &mut operation.variant {
                let options = update.workflow_execution_options.as_mut();
                self.time_skipping.validate_workflow(
                    options.and_then(|options| options.time_skipping_config.as_mut()),
                    &request.namespace,
                )?;
            }
        }
        let request = history::ResetWorkflowExecutionRequest {
            namespace_id: self.namespace_id(&request.namespace).await?,
            reset_request: Some(request),
        };
        let response = self
            .history
            .reset_workflow_execution(context.call(request))
            .await?;
        Ok(ResetWorkflowExecutionResponse {
            run_id: response.into_inner().run_id,
        })
    }

    pub(super) async fn terminate_workflow_execution(
        &self,
        context: Context,
        mut request: TerminateWorkflowExecutionRequest,
    ) -> Result<TerminateWorkflowExecutionResponse, Status> {
        validate_execution(request.workflow_execution.as_ref())?;
        self.links
            .validate(&request.namespace, &request.links, &[])?;
        let namespace_id = self.namespace_id(&request.namespace).await?;
        if request.reason.is_empty() {
            request.reason = DEFAULT_TERMINATE_REASON.into();
        }
        if request.identity.is_empty() {
            request.identity = DEFAULT_TERMINATE_IDENTITY.into();
        }
        let request = history::TerminateWorkflowExecutionRequest {
            namespace_id,
            terminate_request: Some(request),
            ..Default::default()
        };
        self.history
            .terminate_workflow_execution(context.call(request))
            .await?;
        Ok(TerminateWorkflowExecutionResponse::default())
    }

    pub(super) async fn delete_workflow_execution(
        &self,
        context: Context,
        request: DeleteWorkflowExecutionRequest,
    ) -> Result<DeleteWorkflowExecutionResponse, Status> {
        validate_execution(request.workflow_execution.as_ref())?;
        let namespace = self.registry.by_name(&request.namespace).await?;
        // A passive cluster would delete only its own copy, and get it back from the active cluster.
        if namespace.is_global() && namespace.active_cluster_name() != self.current_cluster {
            return Err(ServiceError::namespace_not_active(
                namespace.name(),
                &self.current_cluster,
                namespace.active_cluster_name(),
            )
            .into());
        }
        let request = history::DeleteWorkflowExecutionRequest {
            namespace_id: namespace.id().to_owned(),
            workflow_execution: request.workflow_execution,
            ..Default::default()
        };
        self.history
            .delete_workflow_execution(context.call(request))
            .await?;
        Ok(DeleteWorkflowExecutionResponse::default())
    }

    pub(super) async fn pause_workflow_execution(
        &self,
        context: Context,
        request: PauseWorkflowExecutionRequest,
    ) -> Result<PauseWorkflowExecutionResponse, Status> {
        let namespace = &request.namespace;
        if !self.limits.workflow_pause.value(namespace) {
            return Err(ServiceError::unimplemented(format!(
                "workflow pause is not enabled for namespace: {namespace}"
            ))
            .into());
        }
        let request = history::PauseWorkflowExecutionRequest {
            namespace_id: self.namespace_id(namespace).await?,
            pause_request: Some(request),
        };
        self.history
            .pause_workflow_execution(context.call(request))
            .await?;
        Ok(PauseWorkflowExecutionResponse::default())
    }

    /// Works even if pausing is disabled, so that paused workflows can go on.
    pub(super) async fn unpause_workflow_execution(
        &self,
        context: Context,
        request: UnpauseWorkflowExecutionRequest,
    ) -> Result<UnpauseWorkflowExecutionResponse, Status> {
        for (value, name) in [
            (&request.reason, "reason"),
            (&request.request_id, "request id"),
            (&request.identity, "identity"),
        ] {
            if self.is_too_long(value) {
                let message = format!("{name} is too long.");
                return Err(ServiceError::invalid_argument(message).into());
            }
        }
        let request = history::UnpauseWorkflowExecutionRequest {
            namespace_id: self.namespace_id(&request.namespace).await?,
            unpause_request: Some(request),
        };
        self.history
            .unpause_workflow_execution(context.call(request))
            .await?;
        Ok(UnpauseWorkflowExecutionResponse::default())
    }

    pub(super) async fn update_activity_options(
        &self,
        context: Context,
        request: UpdateActivityOptionsRequest,
    ) -> Result<UpdateActivityOptionsResponse, Status> {
        validate_activity(request.execution.as_ref(), request.activity.is_some())?;
        let options = request.activity_options.as_ref();
        priorities::validate(options.and_then(|options| options.priority.as_ref()))?;
        let request = history::UpdateActivityOptionsRequest {
            namespace_id: self.namespace_id(&request.namespace).await?,
            update_request: Some(request),
        };
        let response = self
            .history
            .update_activity_options(context.call(request))
            .await?;
        Ok(UpdateActivityOptionsResponse {
            activity_options: response.into_inner().activity_options,
        })
    }

    pub(super) async fn update_workflow_execution_options(
        &self,
        context: Context,
        mut request: UpdateWorkflowExecutionOptionsRequest,
    ) -> Result<UpdateWorkflowExecutionOptionsResponse, Status> {
        let execution = request.workflow_execution.as_ref();
        if execution.is_none_or(|execution| execution.workflow_id.is_empty()) {
            return Err(errors::workflow_id_not_set().into());
        }
        let Some(mask) = &request.update_mask else {
            return Err(ServiceError::invalid_argument("UpdateMask is required").into());
        };
        let Some(options) = &mut request.workflow_execution_options else {
            let message = "WorkflowExecutionOptions is required";
            return Err(ServiceError::invalid_argument(message).into());
        };
        field_mask::validate(mask, "temporal.api.workflow.v1.WorkflowExecutionOptions").map_err(
            |error| ServiceError::invalid_argument(format!("error parsing UpdateMask: {error}")),
        )?;
        priorities::validate(options.priority.as_ref())?;
        self.time_skipping
            .validate_workflow(options.time_skipping_config.as_mut(), &request.namespace)?;
        let request = history::UpdateWorkflowExecutionOptionsRequest {
            namespace_id: self.namespace_id(&request.namespace).await?,
            update_request: Some(request),
        };
        let response = self
            .history
            .update_workflow_execution_options(context.call(request))
            .await?;
        Ok(UpdateWorkflowExecutionOptionsResponse {
            workflow_execution_options: response.into_inner().workflow_execution_options,
            ..Default::default()
        })
    }

    pub(super) async fn pause_activity(
        &self,
        context: Context,
        request: PauseActivityRequest,
    ) -> Result<PauseActivityResponse, Status> {
        validate_activity(request.execution.as_ref(), request.activity.is_some())?;
        let request = history::PauseActivityRequest {
            namespace_id: self.namespace_id(&request.namespace).await?,
            frontend_request: Some(request),
        };
        self.history.pause_activity(context.call(request)).await?;
        Ok(PauseActivityResponse::default())
    }

    pub(super) async fn unpause_activity(
        &self,
        context: Context,
        request: UnpauseActivityRequest,
    ) -> Result<UnpauseActivityResponse, Status> {
        validate_activity(request.execution.as_ref(), request.activity.is_some())?;
        let request = history::UnpauseActivityRequest {
            namespace_id: self.namespace_id(&request.namespace).await?,
            frontend_request: Some(request),
        };
        self.history.unpause_activity(context.call(request)).await?;
        Ok(UnpauseActivityResponse::default())
    }

    pub(super) async fn reset_activity(
        &self,
        context: Context,
        request: ResetActivityRequest,
    ) -> Result<ResetActivityResponse, Status> {
        validate_activity(request.execution.as_ref(), request.activity.is_some())?;
        let request = history::ResetActivityRequest {
            namespace_id: self.namespace_id(&request.namespace).await?,
            frontend_request: Some(request),
        };
        self.history.reset_activity(context.call(request)).await?;
        Ok(ResetActivityResponse::default())
    }
}
