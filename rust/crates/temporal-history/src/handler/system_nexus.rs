use prost::Message;
use temporal_dynamicconfig::keys::ENABLE_SIGNAL_WITH_START_FROM_WORKFLOW;
use temporal_nexus::link::NexusLink;
use temporal_proto::temporal::api::{
    common::v1::Payload, nexus::v1 as nexus, workflowservice::v1 as wf,
};
use temporal_proto::temporal::server::api::historyservice::v1 as history;
use tonic::{Request, Status};

use super::HistoryHandler;
use history::history_service_server::HistoryService;

pub(super) fn validate_operation(service: &str, operation: &str) -> Result<(), Status> {
    if service != "temporal.api.workflowservice.v1.WorkflowService" {
        return Err(Status::unknown(format!(
            "handler error (NOT_FOUND): service {service:?} not found"
        )));
    }
    if operation != "SignalWithStartWorkflowExecution" {
        return Err(Status::unknown(format!(
            "handler error (NOT_FOUND): operation {operation:?} not found"
        )));
    }
    Ok(())
}

impl HistoryHandler {
    pub(super) async fn start_system_operation(
        &self,
        input: history::StartNexusOperationRequest,
    ) -> Result<history::StartNexusOperationResponse, Status> {
        let start = input.request.unwrap_or_default();
        validate_operation(&start.service, &start.operation)?;
        let payload = start.payload.unwrap_or_default();
        if payload.metadata.get("encoding").map(Vec::as_slice) != Some(b"binary/protobuf") {
            return Err(Status::invalid_argument("expected binary/protobuf payload"));
        }
        let signal = wf::SignalWithStartWorkflowExecutionRequest::decode(&payload.data[..])
            .map_err(|_| Status::invalid_argument("invalid SignalWithStart payload"))?;
        if !ENABLE_SIGNAL_WITH_START_FROM_WORKFLOW
            .get(&self.dynamic_config)
            .value(&signal.namespace)
        {
            return Err(Status::unimplemented("SignalWithStart operation is disabled"));
        }
        let namespace = self
            .controller
            .services()
            .namespaces
            .by_name(&signal.namespace)
            .await
            .map_err(|error| {
                Status::invalid_argument(format!("Invalid namespace {:?}: {error}", signal.namespace))
            })?;
        if !input.namespace_id.is_empty() && input.namespace_id != namespace.id() {
            return Err(Status::invalid_argument("namespace mismatch"));
        }
        if signal.time_skipping_config.is_some() {
            return Err(Status::unimplemented("workflow time skipping"));
        }
        let request = history::SignalWithStartWorkflowExecutionRequest {
            namespace_id: namespace.id().to_owned(),
            signal_with_start_request: Some(signal),
            ..Default::default()
        };
        let result = self
            .signal_with_start_workflow_execution(Request::new(request))
            .await?
            .into_inner();
        let link = result
            .signal_link
            .as_ref()
            .and_then(NexusLink::from_link)
            .ok_or_else(|| Status::internal("missing signal link"))?;
        let response = wf::SignalWithStartWorkflowExecutionResponse {
            run_id: result.run_id,
            started: result.started,
            signal_link: result.signal_link,
            ..Default::default()
        };
        let payload = Payload {
            metadata: [
                ("encoding".into(), b"binary/protobuf".to_vec()),
                (
                    "messageType".into(),
                    b"temporal.api.workflowservice.v1.SignalWithStartWorkflowExecutionResponse".to_vec(),
                ),
                ("__temporal_system_payload".into(), b"true".to_vec()),
            ]
            .into(),
            data: response.encode_to_vec(),
            ..Default::default()
        };
        let success = nexus::start_operation_response::Sync {
            payload: Some(payload),
            links: vec![nexus::Link {
                url: link.url.to_string(),
                r#type: link.r#type,
            }],
        };
        Ok(history::StartNexusOperationResponse {
            response: Some(nexus::StartOperationResponse {
                variant: Some(nexus::start_operation_response::Variant::SyncSuccess(success)),
            }),
        })
    }
}
