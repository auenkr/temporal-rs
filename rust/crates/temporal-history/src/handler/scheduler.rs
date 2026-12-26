//! The CHASM scheduler shares the History endpoint and shard owner.
use super::HistoryHandler;
use crate::engine::scheduler::Operation;
use temporal_proto::temporal::server::chasm::lib::scheduler::proto::v1::{
    CreateFromMigrationStateRequest, CreateFromMigrationStateResponse, CreateSentinelRequest,
    CreateSentinelResponse, DescribeScheduleRequest, DescribeScheduleResponse,
    scheduler_service_server::SchedulerService,
};
use tonic::{Request, Response, Status};

impl HistoryHandler {
    async fn scheduler_reservation(
        &self,
        namespace: &str,
        id: &str,
        op: Operation<'_>,
    ) -> Result<(), Status> {
        let engine = self
            .engine(namespace, id)
            .await
            .map_err(|e| self.status(e))?;
        let api = engine
            .workflows()
            .ok_or_else(|| Status::unavailable("History engine unavailable"))?;
        api.schedule_reservation(namespace, id, op)
            .await
            .map_err(|e| self.status(e))
    }
}

#[tonic::async_trait]
impl SchedulerService for HistoryHandler {
    async fn create_sentinel(
        &self,
        request: Request<CreateSentinelRequest>,
    ) -> Result<Response<CreateSentinelResponse>, Status> {
        let req = request.into_inner();
        self.scheduler_reservation(
            &req.namespace_id,
            &req.schedule_id,
            Operation::Reserve(&req),
        )
        .await?;
        Ok(Response::new(CreateSentinelResponse {}))
    }

    async fn create_from_migration_state(
        &self,
        request: Request<CreateFromMigrationStateRequest>,
    ) -> Result<Response<CreateFromMigrationStateResponse>, Status> {
        let req = request.into_inner();
        let migration = req
            .state
            .as_ref()
            .ok_or_else(|| Status::invalid_argument("missing scheduler state"))?;
        let state = migration
            .scheduler_state
            .as_ref()
            .ok_or_else(|| Status::invalid_argument("missing scheduler state"))?;
        if req.namespace_id != state.namespace_id {
            return Err(Status::invalid_argument(
                "migration namespace ID does not match execution namespace ID",
            ));
        }
        self.scheduler_reservation(
            &req.namespace_id,
            &state.schedule_id,
            Operation::Migrate(migration),
        )
        .await?;
        Ok(Response::new(CreateFromMigrationStateResponse {}))
    }

    #[cfg(feature = "eval-scheduler-chain")]
    async fn patch_schedule(&self,request:Request<temporal_proto::temporal::server::chasm::lib::scheduler::proto::v1::PatchScheduleRequest>)->Result<Response<temporal_proto::temporal::server::chasm::lib::scheduler::proto::v1::PatchScheduleResponse>,Status>{
        use temporal_proto::temporal::api::schedule::v1::{
            SchedulePatch, TriggerImmediatelyRequest,
        };
        let req = request.into_inner();
        let f = req
            .frontend_request
            .as_ref()
            .ok_or_else(|| Status::invalid_argument("missing patch request"))?;
        let patch = f
            .patch
            .as_ref()
            .ok_or_else(|| Status::invalid_argument("missing patch"))?;
        let policy = patch
            .trigger_immediately
            .as_ref()
            .ok_or_else(|| Status::unimplemented("requires an immediate trigger"))?
            .overlap_policy;
        if f.request_id.is_empty()
            || *patch
                != (SchedulePatch {
                    trigger_immediately: Some(TriggerImmediatelyRequest {
                        // Both Frontends stamp immediate triggers. Go generates the start from History time.
                        scheduled_time: patch
                            .trigger_immediately
                            .as_ref()
                            .and_then(|t| t.scheduled_time),
                        overlap_policy: policy,
                        ..Default::default()
                    }),
                    ..Default::default()
                })
        {
            return Err(Status::unimplemented(
                "only isolated immediate triggers are supported",
            ));
        }
        self.scheduler_reservation(
            &req.namespace_id,
            &f.schedule_id,
            Operation::Trigger(&f.request_id, policy),
        )
        .await?;
        Ok(Response::new(temporal_proto::temporal::server::chasm::lib::scheduler::proto::v1::PatchScheduleResponse{frontend_response:Some(Default::default())}))
    }
    async fn describe_schedule(
        &self,
        request: Request<DescribeScheduleRequest>,
    ) -> Result<Response<DescribeScheduleResponse>, Status> {
        let req = request.into_inner();
        let frontend = req
            .frontend_request
            .as_ref()
            .ok_or_else(|| Status::invalid_argument("missing schedule request"))?;
        self.scheduler_reservation(
            &req.namespace_id,
            &frontend.schedule_id,
            Operation::Describe,
        )
        .await?;
        Err(Status::unimplemented("describe real CHASM schedule"))
    }
}
