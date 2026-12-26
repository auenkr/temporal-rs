//! Validate an existing controller by update or a proposed specification by a short workflow.
use super::*;
use serde_json::{Value as Json, json};
use temporal_common::primitives::PER_NS_WORKER_TASK_QUEUE;
use temporal_persistence::serialization::json as proto_json;
use temporal_proto::temporal::api::{
    common::v1::{Payload, SearchAttributes, WorkflowType},
    enums::v1::{HistoryEventFilterType, WorkflowIdConflictPolicy, WorkflowIdReusePolicy},
    history::v1::history_event::Attributes,
    taskqueue::v1::TaskQueue,
};
use temporal_searchattribute::{encode_keyword, sadefs::TEMPORAL_NAMESPACE_DIVISION};

fn config(payload: &Payload) -> Result<Json, Status> {
    let data = proto_json::encode(payload).map_err(|e| Status::invalid_argument(e.to_string()))?;
    serde_json::from_slice(&data).map_err(|e| Status::invalid_argument(e.to_string()))
}

fn groups(request: &ValidateWorkerDeploymentVersionComputeConfigRequest) -> Result<Json, Status> {
    let mut groups = json!({});
    for (name, update) in &request.compute_config_scaling_groups {
        let mut spec = json!({"task_types": null, "compute": {}});
        if let Some(group) = &update.scaling_group {
            if !group.task_queue_types.is_empty() {
                spec["task_types"] = json!(group.task_queue_types);
            }
            if !group.region_ids.is_empty() {
                spec["region_ids"] = json!(group.region_ids);
            }
            if let Some(provider) = &group.provider {
                if !provider.r#type.is_empty() {
                    spec["compute"]["provider_type"] = json!(provider.r#type);
                }
                if !provider.nexus_endpoint.is_empty() {
                    spec["compute"]["nexus_endpoint"] = json!(provider.nexus_endpoint);
                }
                if let Some(payload) = &provider.details {
                    spec["compute"]["config"] = config(payload)?;
                }
            }
            if let Some(scaler) = &group.scaler {
                spec["scaling"] = json!({});
                if !scaler.r#type.is_empty() {
                    spec["scaling"]["scaling_algorithm"] = json!(scaler.r#type);
                }
                if let Some(payload) = &scaler.details {
                    spec["scaling"]["config"] = config(payload)?;
                }
            }
        }
        groups[name] = json!({"spec": spec, "update_mask": update.update_mask.as_ref().map(|mask| &mask.paths)});
    }
    Ok(groups)
}

impl WorkflowHandler {
    pub(crate) async fn validate_worker_deployment_version_compute_config(
        &self,
        context: Context,
        request: ValidateWorkerDeploymentVersionComputeConfigRequest,
    ) -> Result<ValidateWorkerDeploymentVersionComputeConfigResponse, Status> {
        self.check_deployments(&request.namespace)?;
        let id = self.namespace_id(&request.namespace).await?;
        let upserts = groups(&request)?;
        let namespace = request.namespace;
        if let Some(version) = request.deployment_version {
            let workflow = format!(
                "temporal-sys-worker-controller-instance:{}:{}",
                version.deployment_name, version.build_id
            );
            let mut args = json!({"upsert_scaling_groups": upserts, "remove_scaling_groups": null});
            if !request.identity.is_empty() {
                args["identity"] = json!(request.identity);
            }
            if !request.remove_compute_config_scaling_groups.is_empty() {
                args["remove_scaling_groups"] = json!(request.remove_compute_config_scaling_groups);
            }
            let update = update::Request {
                input: Some(update::Input {
                    name: "validate-spec".into(),
                    args: Some(value::single(value::json(&args))),
                    ..Default::default()
                }),
                meta: Some(update::Meta {
                    update_id: uuid::Uuid::new_v4().to_string(),
                    identity: request.identity.clone(),
                }),
                ..Default::default()
            };
            match self
                .deployment_update(
                    context.clone(),
                    namespace.clone(),
                    id.clone(),
                    workflow,
                    update,
                    None,
                )
                .await
            {
                Ok(_) => return Ok(ValidateWorkerDeploymentVersionComputeConfigResponse {}),
                Err(e) if matches!(e.kind(), ErrorKind::NotFound(_)) => {}
                Err(e) => return Err(ServiceError::invalid_argument(e.message().to_owned()).into()),
            }
        }
        if request.compute_config_scaling_groups.is_empty()
            || !request.remove_compute_config_scaling_groups.is_empty()
        {
            return Err(ServiceError::invalid_argument("No prior compute config found, which means nothing can be removed and something needs to be added to be valid").into());
        }
        if !self.limits.controller_enabled.value(&namespace) {
            return Err(ServiceError::invalid_argument(format!(
                "worker controller is disabled in namespace {namespace}"
            ))
            .into());
        }
        let input = value::single(value::json(&json!({"upsert_scaling_groups": upserts})));
        self.validate_spec_workflow(context, namespace, id, request.identity, input)
            .await
            .map_err(|e| ServiceError::invalid_argument(e.message().to_owned()))?;
        Ok(ValidateWorkerDeploymentVersionComputeConfigResponse {})
    }

    async fn validate_spec_workflow(
        &self,
        context: Context,
        namespace: String,
        id: String,
        identity: String,
        input: Payloads,
    ) -> Result<(), Status> {
        let workflow_id = uuid::Uuid::new_v4().to_string();
        let request_id = uuid::Uuid::new_v4().to_string();
        let request = StartWorkflowExecutionRequest {
            namespace: namespace.clone(),
            workflow_id: workflow_id.clone(),
            workflow_type: Some(WorkflowType {
                name: "temporal-sys-worker-controller-instance-validate-workflow".into(),
            }),
            task_queue: Some(TaskQueue {
                name: PER_NS_WORKER_TASK_QUEUE.into(),
                ..Default::default()
            }),
            input: Some(input),
            workflow_execution_timeout: Some(prost_types::Duration {
                seconds: 30,
                nanos: 0,
            }),
            workflow_id_reuse_policy: WorkflowIdReusePolicy::AllowDuplicate.into(),
            workflow_id_conflict_policy: WorkflowIdConflictPolicy::UseExisting.into(),
            search_attributes: Some(SearchAttributes {
                indexed_fields: [(
                    TEMPORAL_NAMESPACE_DIVISION.into(),
                    encode_keyword("TemporalWorkerControllerInstance"),
                )]
                .into(),
            }),
            identity,
            request_id: request_id.clone(),
            ..Default::default()
        };
        self.history
            .start_workflow_execution(context.call(history::StartWorkflowExecutionRequest {
                namespace_id: id.clone(),
                start_request: Some(request),
                ..Default::default()
            }))
            .await?;
        let mut poll = GetWorkflowExecutionHistoryRequest {
            namespace,
            execution: Some(WorkflowExecution {
                workflow_id,
                ..Default::default()
            }),
            maximum_page_size: 1,
            wait_new_event: true,
            history_event_filter_type: HistoryEventFilterType::CloseEvent.into(),
            ..Default::default()
        };
        let timeout = std::time::Duration::from_secs(35);
        tokio::time::timeout(timeout, async {
            loop {
                let request = history::GetWorkflowExecutionHistoryRequest { namespace_id: id.clone(), request: Some(poll.clone()) };
                let response = self.history.get_workflow_execution_history(context.call_within(timeout, request)).await?.into_inner();
                let page = response.response.unwrap_or_default();
                poll.next_page_token = page.next_page_token;
                let Some(event) = response.history.or(page.history).and_then(|mut batch| batch.events.pop()) else { continue };
                let kind = event.event_type();
                let message = match event.attributes {
                    Some(Attributes::WorkflowExecutionCompletedEventAttributes(_)) => return Ok(()),
                    Some(Attributes::WorkflowExecutionFailedEventAttributes(a)) => a.failure.map_or_else(|| "workflow execution failed".into(), |f| f.message),
                    Some(Attributes::WorkflowExecutionTimedOutEventAttributes(_)) => format!("workflow execution for request {request_id} timed out"),
                    Some(Attributes::WorkflowExecutionTerminatedEventAttributes(_)) => format!("workflow execution for request {request_id} was terminated"),
                    _ => format!("workflow for request {request_id} closed unexpectedly (event type: {kind:?})"),
                };
                return Err(Status::internal(message));
            }
        }).await.map_err(|_| Status::deadline_exceeded("context deadline exceeded"))?
    }
}
