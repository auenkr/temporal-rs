use prost::{Message, Name};
use temporal_common::go::strconv::quote;
use temporal_common::payload::{ENCODING, MESSAGE_TYPE, encoding};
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
            "handler error (NOT_FOUND): service {} not found",
            quote(service)
        )));
    }
    if operation != "SignalWithStartWorkflowExecution" {
        return Err(Status::unknown(format!(
            "handler error (NOT_FOUND): operation {} not found",
            quote(operation)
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
        let encoding = payload
            .metadata
            .get(ENCODING)
            .and_then(|value| std::str::from_utf8(value).ok());
        let invalid = || Status::invalid_argument("invalid SignalWithStart payload");
        let signal = match encoding {
            Some(encoding::PROTO) => {
                wf::SignalWithStartWorkflowExecutionRequest::decode(payload.data)
                    .map_err(|_| invalid())?
            }
            Some(encoding::PROTO_JSON) => {
                temporal_persistence::serialization::json::decode(&payload.data, false)
                    .map_err(|_| invalid())?
            }
            _ => return Err(invalid()),
        };
        if !ENABLE_SIGNAL_WITH_START_FROM_WORKFLOW
            .get(&self.dynamic_config)
            .value(&signal.namespace)
        {
            return Err(Status::unimplemented(
                "SignalWithStart operation is disabled",
            ));
        }
        let namespace = self
            .controller
            .services()
            .namespaces
            .by_name(&signal.namespace)
            .await
            .map_err(|error| {
                Status::invalid_argument(format!(
                    "Invalid namespace {:?}: {error}",
                    signal.namespace
                ))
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
                (ENCODING.into(), encoding::PROTO.into()),
                (
                    MESSAGE_TYPE.into(),
                    wf::SignalWithStartWorkflowExecutionResponse::full_name().into(),
                ),
                ("__temporal_system_payload".into(), "true".into()),
            ]
            .into(),
            data: response.encode_to_vec().into(),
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
                variant: Some(nexus::start_operation_response::Variant::SyncSuccess(
                    success,
                )),
            }),
        })
    }
}
