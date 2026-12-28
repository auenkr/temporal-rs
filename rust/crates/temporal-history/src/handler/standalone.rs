//! Standalone activities use the CHASM business ID for shard routing.
use super::*;
use temporal_chasm::component_ref::ComponentRef;
use temporal_proto::temporal::server::api::token::v1::Task;
use temporal_proto::temporal::server::chasm::lib::activity::proto::v1 as svc;

type Reply<T> = std::result::Result<Response<T>, Status>;
pub(super) use crate::workflow::mutable_state::standalone::Update;

impl HistoryHandler {
    pub(super) async fn standalone_heartbeat(
        &self,
        token: Task,
        input: RecordActivityTaskHeartbeatRequest,
    ) -> Reply<RecordActivityTaskHeartbeatResponse> {
        let cancel_requested = self
            .apply_worker_update(
                token,
                &input.namespace_id,
                Update::Heartbeat(input.heartbeat_request.and_then(|r| r.details)),
            )
            .await?;
        Ok(Response::new(RecordActivityTaskHeartbeatResponse {
            cancel_requested,
            ..Default::default()
        }))
    }

    pub(super) async fn standalone_write<T: Default>(
        &self,
        token: Task,
        namespace: &str,
        update: Update,
    ) -> Reply<T> {
        self.apply_worker_update(token, namespace, update).await?;
        Ok(Response::new(Default::default()))
    }

    async fn apply_worker_update(
        &self,
        mut token: Task,
        namespace: &str,
        update: Update,
    ) -> std::result::Result<bool, Status> {
        let reference = ComponentRef::deserialize(&token.component_ref).map_err(Status::from)?;
        if !reference.path.is_empty()
            || reference.archetype_id != crate::workflow::mutable_state::standalone::archetype()
            || reference.key.namespace_id != namespace
            || token.namespace_id != namespace
            || !token.workflow_id.is_empty()
            || token.activity_id != reference.key.business_id
            || reference.key.run_id.is_empty()
            || (!token.run_id.is_empty() && token.run_id != reference.key.run_id)
        {
            return Err(Status::invalid_argument(
                "invalid standalone activity token",
            ));
        }
        token.run_id = reference.key.run_id;
        let engine = self
            .engine(namespace, &token.activity_id)
            .await
            .map_err(|e| self.status(e))?;
        let api = engine
            .workflows()
            .ok_or_else(|| Status::unavailable("History engine unavailable"))?;
        api.update_standalone(token, update)
            .await
            .map_err(|e| self.status(e))
    }
}

macro_rules! activity_service {
    ($($method:ident: $req:ident => $res:ident),* $(,)?) => {
        #[tonic::async_trait]
        impl svc::activity_service_server::ActivityService for HistoryHandler {
            async fn poll_activity_execution(&self, request: Request<svc::PollActivityExecutionRequest>) -> Reply<svc::PollActivityExecutionResponse> {
                let deadline = crate::engine::query_deadline::deadline(request.metadata(), chrono::Utc::now());
                let input = request.into_inner();
                let query = input.frontend_request.ok_or_else(|| Status::invalid_argument("missing activity query"))?;
                let engine = self.engine(&input.namespace_id, &query.activity_id).await.map_err(|e| self.status(e))?;
                let api = engine.workflows().ok_or_else(|| Status::unavailable("History engine unavailable"))?;
                let response = api.poll_standalone(&input.namespace_id, query, deadline).await.map_err(|e| self.status(e))?;
                Ok(Response::new(svc::PollActivityExecutionResponse { frontend_response: Some(response) }))
            }
            async fn start_activity_execution(&self, request: Request<svc::StartActivityExecutionRequest>) -> Reply<svc::StartActivityExecutionResponse> {
                let input = request.into_inner();
                let start = input.frontend_request.ok_or_else(|| Status::invalid_argument("missing activity request"))?;
                let engine = self.engine(&input.namespace_id, &start.activity_id).await.map_err(|e| self.status(e))?;
                let api = engine.workflows().ok_or_else(|| Status::unavailable("History engine unavailable"))?;
                let response = api.start_standalone(&input.namespace_id, start).await.map_err(|e| self.status(e))?;
                Ok(Response::new(svc::StartActivityExecutionResponse { frontend_response: Some(response) }))
            }
            async fn request_cancel_activity_execution(&self, request:Request<svc::RequestCancelActivityExecutionRequest>)->Reply<svc::RequestCancelActivityExecutionResponse>{
                let input=request.into_inner();
                let req=input.frontend_request.ok_or_else(||Status::invalid_argument("missing cancel request"))?;
                let engine=self.engine(&input.namespace_id,&req.activity_id).await.map_err(|e|self.status(e))?;
                let api=engine.workflows().ok_or_else(||Status::unavailable("History engine unavailable"))?;
                let token=Task{namespace_id:input.namespace_id,activity_id:req.activity_id.clone(),run_id:req.run_id.clone(),..Default::default()};
                api.update_standalone(token,Update::RequestCancel(req)).await.map_err(|e|self.status(e))?;
                Ok(Response::new(Default::default()))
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
    terminate_activity_execution: TerminateActivityExecutionRequest => TerminateActivityExecutionResponse,
    delete_activity_execution: DeleteActivityExecutionRequest => DeleteActivityExecutionResponse,
    pause_activity_execution: PauseActivityExecutionRequest => PauseActivityExecutionResponse,
    unpause_activity_execution: UnpauseActivityExecutionRequest => UnpauseActivityExecutionResponse,
    reset_activity_execution: ResetActivityExecutionRequest => ResetActivityExecutionResponse,
    update_activity_execution_options: UpdateActivityExecutionOptionsRequest => UpdateActivityExecutionOptionsResponse,
}
