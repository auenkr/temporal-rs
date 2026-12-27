//! Standalone activities use the CHASM business ID for shard routing.
use super::*;
use temporal_chasm::component_ref::ComponentRef;
use temporal_proto::temporal::server::api::token::v1::Task;
use temporal_proto::temporal::server::chasm::lib::activity::proto::v1 as svc;

type Reply<T> = std::result::Result<Response<T>, Status>;

impl HistoryHandler {
    pub(super) async fn standalone_heartbeat(
        &self,
        token: Task,
        input: RecordActivityTaskHeartbeatRequest,
    ) -> Reply<RecordActivityTaskHeartbeatResponse> {
        let reference = ComponentRef::deserialize(&token.component_ref).map_err(Status::from)?;
        if !reference.path.is_empty()
            || reference.archetype_id != crate::workflow::mutable_state::standalone::archetype()
            || reference.key.namespace_id != input.namespace_id
            || token.namespace_id != input.namespace_id
            || !token.workflow_id.is_empty()
            || token.activity_id != reference.key.business_id
            || token.run_id != reference.key.run_id
        {
            return Err(Status::invalid_argument(
                "invalid standalone activity token",
            ));
        }
        let engine = self
            .engine(&input.namespace_id, &token.activity_id)
            .await
            .map_err(|e| self.status(e))?;
        let api = engine
            .workflows()
            .ok_or_else(|| Status::unavailable("History engine unavailable"))?;
        api.heartbeat_standalone(token, input)
            .await
            .map_err(|e| self.status(e))?;
        Ok(Response::new(Default::default()))
    }
}

macro_rules! activity_service {
    ($($method:ident: $req:ident => $res:ident),* $(,)?) => {
        #[tonic::async_trait]
        impl svc::activity_service_server::ActivityService for HistoryHandler {
            async fn start_activity_execution(&self, request: Request<svc::StartActivityExecutionRequest>) -> Reply<svc::StartActivityExecutionResponse> {
                let input = request.into_inner();
                let start = input.frontend_request.ok_or_else(|| Status::invalid_argument("missing activity request"))?;
                let engine = self.engine(&input.namespace_id, &start.activity_id).await.map_err(|e| self.status(e))?;
                let api = engine.workflows().ok_or_else(|| Status::unavailable("History engine unavailable"))?;
                let response = api.start_standalone(&input.namespace_id, start).await.map_err(|e| self.status(e))?;
                Ok(Response::new(svc::StartActivityExecutionResponse { frontend_response: Some(response) }))
            }
            async fn describe_activity_execution(&self, request: Request<svc::DescribeActivityExecutionRequest>) -> Reply<svc::DescribeActivityExecutionResponse> {
                let input = request.into_inner();
                let query = input.frontend_request.ok_or_else(|| Status::invalid_argument("missing activity query"))?;
                let engine = self.engine(&input.namespace_id, &query.activity_id).await.map_err(|e| self.status(e))?;
                let api = engine.workflows().ok_or_else(|| Status::unavailable("History engine unavailable"))?;
                let response = api.describe_standalone(&input.namespace_id, query).await.map_err(|e| self.status(e))?;
                Ok(Response::new(svc::DescribeActivityExecutionResponse { frontend_response: Some(response) }))
            }
            $(async fn $method(&self, _: Request<svc::$req>) -> Reply<svc::$res> {
                Err(Status::unimplemented(stringify!($method)))
            })*
        }
    };
}
activity_service! {
    poll_activity_execution: PollActivityExecutionRequest => PollActivityExecutionResponse,
    terminate_activity_execution: TerminateActivityExecutionRequest => TerminateActivityExecutionResponse,
    request_cancel_activity_execution: RequestCancelActivityExecutionRequest => RequestCancelActivityExecutionResponse,
    delete_activity_execution: DeleteActivityExecutionRequest => DeleteActivityExecutionResponse,
    pause_activity_execution: PauseActivityExecutionRequest => PauseActivityExecutionResponse,
    unpause_activity_execution: UnpauseActivityExecutionRequest => UnpauseActivityExecutionResponse,
    reset_activity_execution: ResetActivityExecutionRequest => ResetActivityExecutionResponse,
    update_activity_execution_options: UpdateActivityExecutionOptionsRequest => UpdateActivityExecutionOptionsResponse,
}
