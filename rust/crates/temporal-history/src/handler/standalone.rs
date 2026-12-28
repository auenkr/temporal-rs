//! Standalone activities use the CHASM business ID for shard routing.
use super::*;
use temporal_chasm::component_ref::ComponentRef;
use temporal_proto::temporal::server::api::token::v1::Task;
use temporal_proto::temporal::server::chasm::lib::activity::proto::v1 as svc;

type Reply<T> = std::result::Result<Response<T>, Status>;
pub(super) use crate::workflow::mutable_state::standalone::Update;
use crate::workflow::mutable_state::standalone::WriteResult;

impl HistoryHandler {
    async fn standalone_operator<T: Default>(
        &self,
        namespace_id: String,
        activity_id: String,
        run_id: String,
        update: Update,
    ) -> Reply<T> {
        let engine = self
            .engine(&namespace_id, &activity_id)
            .await
            .map_err(|err| self.status(err))?;
        let api = engine
            .workflows()
            .ok_or_else(|| Status::unavailable("History engine unavailable"))?;
        let token = Task {
            namespace_id,
            activity_id,
            run_id,
            ..Default::default()
        };
        api.update_standalone(token, update)
            .await
            .map_err(|err| self.status(err))?;
        Ok(Response::new(T::default()))
    }

    pub(super) async fn standalone_heartbeat(
        &self,
        token: Task,
        input: RecordActivityTaskHeartbeatRequest,
    ) -> Reply<RecordActivityTaskHeartbeatResponse> {
        let result = self
            .apply_worker_update(
                token,
                &input.namespace_id,
                Update::Heartbeat(input.heartbeat_request.and_then(|r| r.details)),
            )
            .await?;
        Ok(Response::new(RecordActivityTaskHeartbeatResponse {
            cancel_requested: matches!(result, WriteResult::CancelRequested),
            activity_reset: matches!(result, WriteResult::ResetRequested),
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
    ) -> std::result::Result<WriteResult, Status> {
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
                self.standalone_operator(input.namespace_id, req.activity_id.clone(), req.run_id.clone(), Update::RequestCancel(req)).await
            }
            async fn pause_activity_execution(&self, request: Request<svc::PauseActivityExecutionRequest>) -> Reply<svc::PauseActivityExecutionResponse> {
                let input = request.into_inner();
                let req = input.frontend_request.ok_or_else(|| Status::invalid_argument("missing pause request"))?;
                self.standalone_operator(input.namespace_id, req.activity_id.clone(), req.run_id.clone(), Update::Pause(req)).await
            }
            async fn unpause_activity_execution(&self, request: Request<svc::UnpauseActivityExecutionRequest>) -> Reply<svc::UnpauseActivityExecutionResponse> {
                let input = request.into_inner();
                let req = input.frontend_request.ok_or_else(|| Status::invalid_argument("missing unpause request"))?;
                self.standalone_operator(input.namespace_id, req.activity_id.clone(), req.run_id.clone(), Update::Unpause(req)).await
            }
            async fn reset_activity_execution(&self, request: Request<svc::ResetActivityExecutionRequest>) -> Reply<svc::ResetActivityExecutionResponse> {
                let input = request.into_inner();
                let req = input.frontend_request.ok_or_else(|| Status::invalid_argument("missing reset request"))?;
                self.standalone_operator(input.namespace_id, req.activity_id.clone(), req.run_id.clone(), Update::Reset(req)).await
            }
            async fn update_activity_execution_options(&self, request: Request<svc::UpdateActivityExecutionOptionsRequest>) -> Reply<svc::UpdateActivityExecutionOptionsResponse> {
                let input = request.into_inner();
                let req = input.frontend_request.ok_or_else(|| Status::invalid_argument("missing options request"))?;
                let engine = self.engine(&input.namespace_id, &req.activity_id).await.map_err(|e| self.status(e))?;
                let api = engine.workflows().ok_or_else(|| Status::unavailable("History engine unavailable"))?;
                let token = Task { namespace_id: input.namespace_id, activity_id: req.activity_id.clone(), run_id: req.run_id.clone(), ..Default::default() };
                let response = api.update_standalone_options(token, req).await.map_err(|e| self.status(e))?;
                Ok(Response::new(svc::UpdateActivityExecutionOptionsResponse { frontend_response: Some(response) }))
            }
            async fn terminate_activity_execution(&self, request: Request<svc::TerminateActivityExecutionRequest>) -> Reply<svc::TerminateActivityExecutionResponse> {
                let input = request.into_inner();
                let req = input.frontend_request.ok_or_else(|| Status::invalid_argument("missing termination request"))?;
                self.standalone_operator(input.namespace_id, req.activity_id.clone(), req.run_id.clone(), Update::Terminate(req)).await
            }
            async fn describe_activity_execution(&self, request: Request<svc::DescribeActivityExecutionRequest>) -> Reply<svc::DescribeActivityExecutionResponse> {
                let deadline = crate::engine::query_deadline::deadline(request.metadata(), chrono::Utc::now());
                let input = request.into_inner();
                let query = input.frontend_request.ok_or_else(|| Status::invalid_argument("missing activity query"))?;
                let engine = self.engine(&input.namespace_id, &query.activity_id).await.map_err(|e| self.status(e))?;
                let api = engine.workflows().ok_or_else(|| Status::unavailable("History engine unavailable"))?;
                let response = api.describe_standalone(&input.namespace_id, query, deadline).await.map_err(|e| self.status(e))?;
                Ok(Response::new(svc::DescribeActivityExecutionResponse { frontend_response: Some(response) }))
            }
            async fn delete_activity_execution(&self, request: Request<svc::DeleteActivityExecutionRequest>) -> Reply<svc::DeleteActivityExecutionResponse> {
                let input = request.into_inner();
                let req = input.frontend_request.unwrap_or_default();
                self.remove_execution(DeleteExecutionRequest {
                    namespace_id: input.namespace_id,
                    execution: Some(temporal_proto::temporal::api::common::v1::WorkflowExecution {
                        workflow_id: req.activity_id,
                        run_id: req.run_id,
                    }),
                    archetype_id: crate::workflow::mutable_state::standalone::archetype(),
                    reason: "Delete activity execution".into(),
                    identity: String::new(),
                }).await.map_err(|e| self.status(e))?;
                Ok(Response::new(Default::default()))
            }
            $(async fn $method(&self, _: Request<svc::$req>) -> Reply<svc::$res> {
                Err(Status::unimplemented(stringify!($method)))
            })*
        }
    };
}
activity_service! {}
