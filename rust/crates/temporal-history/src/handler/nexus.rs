//! HSM completions delivered by the Frontend Nexus HTTP handler.
use temporal_chasm::transition_history::StalenessError;
use temporal_nexus::failure::NexusFailure;
use temporal_proto::temporal::server::api::historyservice::v1::complete_nexus_operation_request::Outcome;

use super::*;
use crate::engine::machines::{NexusCompletion, Unsuccessful};
use temporal_proto::temporal::server::chasm::lib::nexusoperation::proto::v1::{
    DeleteNexusOperationRequest, DeleteNexusOperationResponse,
    TerminateNexusOperationRequest, TerminateNexusOperationResponse,
    DescribeNexusOperationRequest, DescribeNexusOperationResponse, PollNexusOperationRequest,
    PollNexusOperationResponse, RequestCancelNexusOperationRequest,
    RequestCancelNexusOperationResponse, StartNexusOperationRequest, StartNexusOperationResponse,
    nexus_operation_service_server::NexusOperationService,
};

#[tonic::async_trait]
impl NexusOperationService for HistoryHandler {
    async fn terminate_nexus_operation(
        &self,
        request: Request<TerminateNexusOperationRequest>,
    ) -> std::result::Result<Response<TerminateNexusOperationResponse>, Status> {
        let input = request.into_inner();
        let terminate = input
            .frontend_request
            .ok_or_else(|| Status::invalid_argument("missing terminate request"))?;
        let engine = self
            .engine(&input.namespace_id, &terminate.operation_id)
            .await
            .map_err(|error| self.status(error))?;
        engine
            .workflows()
            .ok_or_else(|| Status::unavailable("History engine unavailable"))?
            .terminate_operation(&input.namespace_id, terminate)
            .await
            .map_err(|error| self.status(error))?;
        Ok(Response::new(TerminateNexusOperationResponse {}))
    }

    async fn delete_nexus_operation(
        &self,
        request: Request<DeleteNexusOperationRequest>,
    ) -> std::result::Result<Response<DeleteNexusOperationResponse>, Status> {
        use temporal_proto::temporal::api::common::v1::WorkflowExecution;
        let input = request.into_inner();
        let delete = input
            .frontend_request
            .ok_or_else(|| Status::invalid_argument("missing delete request"))?;
        self.remove_execution(DeleteExecutionRequest {
            namespace_id: input.namespace_id,
            execution: Some(WorkflowExecution {
                workflow_id: delete.operation_id,
                run_id: delete.run_id,
            }),
            archetype_id: temporal_chasm::type_id::generate_type_id("nexusoperation.operation"),
            reason: "Delete nexus operation execution".to_owned(),
            ..Default::default()
        })
        .await
        .map_err(|error| self.status(error))?;
        Ok(Response::new(DeleteNexusOperationResponse {}))
    }

    async fn describe_nexus_operation(
        &self,
        request: Request<DescribeNexusOperationRequest>,
    ) -> std::result::Result<Response<DescribeNexusOperationResponse>, Status> {
        let now = chrono::Utc::now();
        let deadline = crate::engine::query_deadline::deadline(request.metadata(), now);
        let input = request.into_inner();
        let describe = input
            .frontend_request
            .ok_or_else(|| Status::invalid_argument("missing describe request"))?;
        let engine = self
            .engine(&input.namespace_id, &describe.operation_id)
            .await
            .map_err(|error| self.status(error))?;
        let api = engine
            .workflows()
            .ok_or_else(|| Status::unavailable("History engine unavailable"))?;
        let response = api
            .describe_operation(&input.namespace_id, describe, deadline)
            .await
            .map_err(|error| self.status(error))?;
        Ok(Response::new(DescribeNexusOperationResponse {
            frontend_response: Some(response),
        }))
    }

    async fn poll_nexus_operation(
        &self,
        request: Request<PollNexusOperationRequest>,
    ) -> std::result::Result<Response<PollNexusOperationResponse>, Status> {
        let now = chrono::Utc::now();
        let deadline = crate::engine::query_deadline::deadline(request.metadata(), now);
        let input = request.into_inner();
        let poll = input
            .frontend_request
            .ok_or_else(|| Status::invalid_argument("missing poll request"))?;
        let engine = self
            .engine(&input.namespace_id, &poll.operation_id)
            .await
            .map_err(|error| self.status(error))?;
        let api = engine
            .workflows()
            .ok_or_else(|| Status::unavailable("History engine unavailable"))?;
        let response = api
            .poll_operation(&input.namespace_id, poll, deadline)
            .await
            .map_err(|error| self.status(error))?;
        Ok(Response::new(PollNexusOperationResponse {
            frontend_response: Some(response),
        }))
    }

    async fn start_nexus_operation(
        &self,
        request: Request<StartNexusOperationRequest>,
    ) -> std::result::Result<Response<StartNexusOperationResponse>, Status> {
        let input = request.into_inner();
        let start = input
            .frontend_request
            .as_ref()
            .ok_or_else(|| Status::invalid_argument("missing start request"))?;
        let engine = self
            .engine(&input.namespace_id, &start.operation_id)
            .await
            .map_err(|error| self.status(error))?;
        let api = engine
            .workflows()
            .ok_or_else(|| Status::unavailable("History engine unavailable"))?;
        let response = api
            .start_operation(input, &self.nexus_endpoints)
            .await
            .map_err(|error| self.status(error))?;
        Ok(Response::new(StartNexusOperationResponse {
            frontend_response: Some(response),
        }))
    }

    async fn request_cancel_nexus_operation(
        &self,
        request: Request<RequestCancelNexusOperationRequest>,
    ) -> std::result::Result<Response<RequestCancelNexusOperationResponse>, Status> {
        let input = request.into_inner();
        let cancel = input
            .frontend_request
            .ok_or_else(|| Status::invalid_argument("missing cancellation request"))?;
        let engine = self
            .engine(&input.namespace_id, &cancel.operation_id)
            .await
            .map_err(|error| self.status(error))?;
        let api = engine
            .workflows()
            .ok_or_else(|| Status::unavailable("History engine unavailable"))?;
        api.request_operation_cancel(&input.namespace_id, cancel, &self.nexus_endpoints)
            .await
            .map_err(|error| self.status(error))?;
        Ok(Response::new(RequestCancelNexusOperationResponse {}))
    }
}

impl HistoryHandler {
    pub(super) async fn complete_operation(
        &self,
        input: CompleteNexusOperationRequest,
    ) -> std::result::Result<Response<CompleteNexusOperationResponse>, Status> {
        let token = input
            .completion
            .ok_or_else(|| Status::invalid_argument("missing completion"))?;
        if token
            .r#ref
            .as_ref()
            .is_none_or(|reference| reference.path.is_empty())
        {
            return Err(Status::invalid_argument("missing state machine ref"));
        }
        let engine = self
            .engine(&token.namespace_id, &token.workflow_id)
            .await
            .map_err(|e| self.status(e))?;
        let api = engine
            .workflows()
            .ok_or_else(|| Status::unimplemented("workflow engine not configured"))?;
        let result = if input.state == "succeeded" {
            Ok(match input.outcome {
                Some(Outcome::Success(result)) => Some(result),
                _ => None,
            })
        } else {
            let failure = match input.outcome {
                Some(Outcome::Failure(failure)) => failure,
                _ => Default::default(),
            };
            let (state, cause) = NexusFailure::completion_outcome(failure, input.state)
                .map_err(|_| Status::invalid_argument("unable to convert failure to error"))?;
            let is_canceled = match state.as_str() {
                "canceled" => true,
                "failed" => false,
                _ => {
                    return Err(Status::unknown(format!(
                        "unexpected operation state: {state}"
                    )));
                }
            };
            Err(Unsuccessful { is_canceled, cause })
        };
        api.complete_nexus_operation(NexusCompletion {
            token,
            operation_token: input.operation_token,
            start_time: input.start_time,
            links: input.links,
            result,
        })
        .await
        .map_err(|error| match error {
            // The engine already retried against the current run after a reset.
            Error::Stale(stale @ StalenessError::StaleReference(_)) => {
                Status::not_found(stale.to_string())
            }
            other => self.status(other),
        })?;
        Ok(Response::new(CompleteNexusOperationResponse {}))
    }
}

impl HistoryHandler {
    pub(super) async fn complete_chasm_operation(
        &self,
        input: CompleteNexusOperationChasmRequest,
    ) -> std::result::Result<Response<CompleteNexusOperationChasmResponse>, Status> {
        use complete_nexus_operation_chasm_request::Outcome;
        use temporal_chasm::component_ref::ComponentRef;
        use temporal_proto::temporal::server::api::persistence::v1::{
            ChasmNexusCompletion, chasm_nexus_completion::Outcome as Stored,
        };

        let token = input.completion.unwrap_or_default();
        let reference = ComponentRef::deserialize(&token.component_ref).map_err(Status::from)?;
        let outcome = match input.outcome {
            Some(Outcome::Success(result)) => Stored::Success(result),
            Some(Outcome::Failure(failure)) => Stored::Failure(failure),
            None => return Err(Status::unimplemented("unhandled Nexus operation outcome")),
        };
        let completion = ChasmNexusCompletion {
            request_id: token.request_id,
            operation_token: input.operation_token,
            start_time: input.start_time,
            close_time: input.close_time,
            links: input.links,
            outcome: Some(outcome),
        };
        let engine = self
            .engine(&reference.key.namespace_id, &reference.key.business_id)
            .await
            .map_err(|e| self.status(e))?;
        let api = engine
            .workflows()
            .ok_or_else(|| Status::unimplemented("workflow engine not configured"))?;
        let name = if reference.archetype_id == temporal_chasm::type_id::workflow_archetype_id() {
            "workflow"
        } else if reference.archetype_id == temporal_chasm::scheduler::archetype() {
            "scheduler"
        } else {
            "operation"
        };
        let id = reference.key.business_id.clone();
        api.complete_chasm_operation(reference, completion)
            .await
            .map_err(|error| {
                if crate::workflow::event_loader::is_not_found(&error) {
                    Status::not_found(format!("{name} not found for ID: {id}"))
                } else {
                    self.status(error)
                }
            })?;
        Ok(Response::new(CompleteNexusOperationChasmResponse {}))
    }
}
