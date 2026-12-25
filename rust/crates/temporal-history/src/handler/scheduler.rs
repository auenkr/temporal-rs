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
        #[cfg(feature = "eval-scheduler-chain")]
        let import = request.metadata().get("x-evals-scheduler-run").map(|v| v.to_str().unwrap_or_default().to_owned());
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
        let op = Operation::Migrate(migration);
        #[cfg(feature = "eval-scheduler-chain")]
        let op = match import.as_deref() {
            Some(run) => Operation::Import(run, migration),
            None => op,
        };
        self.scheduler_reservation(
            &req.namespace_id,
            &state.schedule_id,
            op,
        )
        .await?;
        Ok(Response::new(CreateFromMigrationStateResponse {}))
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
