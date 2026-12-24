//! Starting workflows.

use chrono::Utc;
use temporal_common::{backoff::cron, error::ServiceError, headers, tqid};
use temporal_proto::temporal::{
    api::{
        common::v1::{Callback, Link, callback},
        enums::v1::WorkflowIdConflictPolicy,
        nexus::v1::PropagatedSerializationContext,
        workflowservice::v1::*,
    },
    server::api::historyservice::v1 as history,
};
use temporal_validation::{
    defaults, priorities, start,
    workflow::{validate_id_policies, validate_start_delay, validate_timeouts},
};
use tonic::{Status, metadata::MetadataMap};
use uuid::Uuid;

use super::{Context, WorkflowHandler};
use crate::errors;

/// Type and name of the principal of the services themselves.
const INTERNAL_PRINCIPAL: (&str, &str) = ("temporal", "internal");

/// Links are often on the request as well as on its Nexus callbacks. They count once.
pub(super) fn remove_links_of_callbacks(links: &mut Vec<Link>, callbacks: &[Callback]) {
    let is_nexus =
        |callback: &&Callback| matches!(callback.variant, Some(callback::Variant::Nexus(_)));
    links.retain(|link| {
        let mut callbacks = callbacks.iter().filter(is_nexus);
        !callbacks.any(|callback| callback.links.contains(link))
    });
}

/// Without a principal there is no authorization, and all callers are trusted.
fn may_propagate_skipped_time(metadata: &MetadataMap) -> bool {
    headers::get_principal(metadata).is_none_or(|principal| {
        (principal.r#type.as_str(), principal.name.as_str()) == INTERNAL_PRINCIPAL
    })
}

impl WorkflowHandler {
    pub(super) async fn convert_start_response(
        &self,
        namespace: &str,
        mut response: history::StartWorkflowExecutionResponse,
    ) -> Result<StartWorkflowExecutionResponse, ServiceError> {
        let task = response.eager_workflow_task.as_mut();
        if let Some(history) = task.and_then(|task| task.history.as_mut()) {
            self.search_attributes
                .outgoing_events(&mut history.events, namespace)
                .await?;
        }
        Ok(StartWorkflowExecutionResponse {
            run_id: response.run_id,
            first_execution_run_id: response.first_execution_run_id,
            started: response.started,
            eager_workflow_task: response.eager_workflow_task,
            link: response.link,
            status: response.status,
        })
    }

    /// Fills in a missing ID, for direct use of the API. Clients that retry must set it.
    pub(super) fn validate_request_id(&self, id: &mut String) -> Result<(), ServiceError> {
        if id.is_empty() {
            *id = Uuid::new_v4().to_string();
        }
        if self.is_too_long(id) {
            return Err(errors::request_id_too_long());
        }
        Ok(())
    }

    pub(super) fn validate_serialization_context(
        &self,
        context: Option<&PropagatedSerializationContext>,
    ) -> Result<(), ServiceError> {
        let Some(context) = context else {
            return Ok(());
        };
        for (name, value) in [
            ("endpoint", &context.endpoint),
            ("service", &context.service),
            ("operation", &context.operation),
        ] {
            if self.is_too_long(value) {
                return Err(ServiceError::invalid_argument(format!(
                    "Nexus serialization context {name} field too long (max {} characters).",
                    self.limits.max_id_length.get()
                )));
            }
        }
        Ok(())
    }

    /// `prepareStartWorkflowRequest`: checks a request and fills in defaults.
    pub(super) async fn prepare_start(
        &self,
        context: &Context,
        request: &mut StartWorkflowExecutionRequest,
    ) -> Result<(), ServiceError> {
        defaults::workflow_id_policies(
            &mut request.workflow_id_reuse_policy,
            &mut request.workflow_id_conflict_policy,
            WorkflowIdConflictPolicy::Fail,
        );
        let namespace = request.namespace.as_str();
        self.requests.validate_workflow_id(&request.workflow_id)?;
        self.requests
            .validate_retry_policy(namespace, request.retry_policy.as_mut())?;
        validate_start_delay(
            &request.cron_schedule,
            request.workflow_start_delay.as_mut(),
        )?;
        cron::validate(&request.cron_schedule)?;
        let workflow_type = request.workflow_type.as_ref();
        let workflow_type = workflow_type.map_or("", |t| &t.name);
        if workflow_type.is_empty() {
            return Err(errors::workflow_type_not_set());
        }
        if self.is_too_long(workflow_type) {
            return Err(errors::workflow_type_too_long());
        }
        tqid::normalize_and_validate_user_defined(
            request.task_queue.as_mut(),
            "",
            "",
            self.limits.max_id_length.get(),
        )?;
        validate_timeouts(
            request.workflow_execution_timeout.as_mut(),
            request.workflow_run_timeout.as_mut(),
            request.workflow_task_timeout.as_mut(),
        )?;
        self.validate_request_id(&mut request.request_id)?;
        self.validate_serialization_context(
            request.propagated_nexus_serialization_context.as_ref(),
        )?;
        validate_id_policies(
            request.workflow_id_reuse_policy,
            request.workflow_id_conflict_policy,
        )?;
        if let Some(options) = &request.on_conflict_options
            && options.attach_completion_callbacks
            && !options.attach_request_id
        {
            return Err(ServiceError::invalid_argument(
                "attaching request ID is required for attaching completion callbacks",
            ));
        }
        request.search_attributes = self
            .requests
            .unaliased_search_attributes(request.search_attributes.take(), namespace)
            .await?;
        priorities::validate(request.priority.as_ref())?;
        if !request.completion_callbacks.is_empty() {
            let kinds = self.limits.callback_kinds.value(namespace);
            self.callbacks
                .validate(namespace, &mut request.completion_callbacks, &kinds)
                .await?;
        }
        remove_links_of_callbacks(&mut request.links, &request.completion_callbacks);
        self.links
            .validate(namespace, &request.links, &request.completion_callbacks)?;
        if request.time_skipping_state_propagation.is_some()
            && !may_propagate_skipped_time(&context.metadata)
        {
            return Err(errors::time_skipping_state_propagation_not_internal());
        }
        self.time_skipping
            .validate_workflow(request.time_skipping_config.as_mut(), namespace)
    }

    pub(super) async fn start_workflow_execution(
        &self,
        context: Context,
        mut request: StartWorkflowExecutionRequest,
    ) -> Result<StartWorkflowExecutionResponse, Status> {
        self.prepare_start(&context, &mut request).await?;
        let namespace = request.namespace.clone();
        let namespace_id = self.namespace_id(&namespace).await?;
        let request = start::history_request(namespace_id, request, None, None, Utc::now());
        let response = self
            .history
            .start_workflow_execution(context.call(request))
            .await?
            .into_inner();
        Ok(self.convert_start_response(&namespace, response).await?)
    }
}
