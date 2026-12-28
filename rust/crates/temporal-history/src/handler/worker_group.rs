use super::HistoryHandler;
use temporal_proto::temporal::server::chasm::lib::worker::proto::v1::{
    RecordHeartbeatRequest, RecordHeartbeatResponse, worker_service_server::WorkerService,
};
use tonic::{Request, Response, Status};

#[tonic::async_trait]
impl WorkerService for HistoryHandler {
    async fn record_heartbeat(
        &self,
        request: Request<RecordHeartbeatRequest>,
    ) -> Result<Response<RecordHeartbeatResponse>, Status> {
        let input = request.into_inner();
        let key = &input.worker_grouping_key;
        let engine = self
            .engine(&input.namespace_id, key)
            .await
            .map_err(|e| self.status(e))?;
        engine
            .workflows()
            .ok_or_else(|| Status::unavailable("History engine unavailable"))?
            .record_worker_heartbeat(&input.namespace_id, key)
            .await
            .map_err(|e| self.status(e))?;
        Ok(Response::new(RecordHeartbeatResponse {
            frontend_response: Some(Default::default()),
        }))
    }
}
