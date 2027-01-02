//! The CHASM scheduler shares the History endpoint and shard owner.
use super::HistoryHandler;
use crate::engine::scheduler::Operation;
use temporal_chasm::scheduler::Change;
use temporal_proto::temporal::server::chasm::lib::scheduler::proto::v1::{
    CreateFromMigrationStateRequest, CreateFromMigrationStateResponse, CreateSentinelRequest,
    CreateSentinelResponse, DescribeScheduleRequest, DescribeScheduleResponse,
    scheduler_service_server::SchedulerService,
};
use temporal_proto::temporal::{
    api::workflowservice::v1 as public, server::chasm::lib::scheduler::proto::v1 as pb,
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

    #[cfg(feature = "eval-scheduler-chain")]
    async fn scheduler_handoff(
        &self,
        request: DescribeScheduleRequest,
    ) -> Result<Response<DescribeScheduleResponse>, Status> {
        let id = request
            .frontend_request
            .map(|request| request.schedule_id)
            .unwrap_or_default();
        let engine = self
            .engine(&request.namespace_id, &id)
            .await
            .map_err(|e| self.status(e))?;
        let api = engine
            .workflows()
            .ok_or_else(|| Status::unavailable("History engine unavailable"))?;
        let ready = api
            .scheduler_handoff(&request.namespace_id, &id)
            .await
            .map_err(|e| self.status(e))?;
        crate::engine::scheduler_grant::handoff::reply(ready)
    }
}

#[tonic::async_trait]
impl SchedulerService for HistoryHandler {
    async fn migrate_to_workflow(
        &self,
        request: Request<pb::MigrateToWorkflowRequest>,
    ) -> Result<Response<pb::MigrateToWorkflowResponse>, Status> {
        let req = request.into_inner();
        self.scheduler_reservation(&req.namespace_id, &req.schedule_id, Operation::Reverse)
            .await?;
        Ok(Response::new(pb::MigrateToWorkflowResponse {}))
    }

    async fn update_schedule(
        &self,
        request: Request<pb::UpdateScheduleRequest>,
    ) -> Result<Response<pb::UpdateScheduleResponse>, Status> {
        let req = request.into_inner();
        let f = req
            .frontend_request
            .as_ref()
            .ok_or_else(|| Status::invalid_argument("missing schedule request"))?;
        self.scheduler_reservation(
            &req.namespace_id,
            &f.schedule_id,
            Operation::Update(Change::Replace(f)),
        )
        .await?;
        Ok(Response::new(pb::UpdateScheduleResponse {
            frontend_response: Some(Default::default()),
        }))
    }

    async fn list_schedule_matching_times(
        &self,
        request: Request<pb::ListScheduleMatchingTimesRequest>,
    ) -> Result<Response<pb::ListScheduleMatchingTimesResponse>, Status> {
        let req = request.into_inner();
        let f = req
            .frontend_request
            .as_ref()
            .ok_or_else(|| Status::invalid_argument("missing or invalid query"))?;
        let mut response = public::ListScheduleMatchingTimesResponse::default();
        self.scheduler_reservation(
            &req.namespace_id,
            &f.schedule_id,
            Operation::Times(f, &mut response),
        )
        .await?;
        Ok(Response::new(pb::ListScheduleMatchingTimesResponse {
            frontend_response: Some(response),
        }))
    }

    async fn create_schedule(
        &self,
        request: Request<pb::CreateScheduleRequest>,
    ) -> Result<Response<pb::CreateScheduleResponse>, Status> {
        let req = request.into_inner();
        let f = req
            .frontend_request
            .ok_or_else(|| Status::invalid_argument("missing schedule request"))?;
        let schedule = f
            .schedule
            .ok_or_else(|| Status::invalid_argument("missing schedule"))?;
        let paused_fixture = cfg!(feature = "eval-scheduler-chain")
            && f.schedule_id.starts_with("eval-paused-")
            && temporal_chasm::scheduler::isolated_hourly(&schedule);
        if !(paused_fixture || temporal_chasm::scheduler::active::fresh(&schedule))
            || f.request_id.is_empty()
            || f.initial_patch.is_some_and(|v| v != Default::default())
            || f.memo.is_some_and(|v| !v.fields.is_empty())
            || f.search_attributes
                .is_some_and(|v| !v.indexed_fields.is_empty())
        {
            return Err(Status::unimplemented(
                "unsupported scheduler creation options",
            ));
        }
        let mut info = temporal_proto::temporal::api::schedule::v1::ScheduleInfo::default();
        info.update_time.get_or_insert_default().seconds = -62135596800;
        let input = pb::SchedulerMigrationState {
            scheduler_state: Some(pb::SchedulerState {
                namespace_id: req.namespace_id.clone(),
                namespace: f.namespace,
                schedule_id: f.schedule_id.clone(),
                schedule: Some(schedule),
                info: Some(info),
                conflict_token: 1,
                ..Default::default()
            }),
            generator_state: Some(Default::default()),
            invoker_state: Some(Default::default()),
            ..Default::default()
        };
        self.scheduler_reservation(
            &req.namespace_id,
            &f.schedule_id,
            Operation::Create(&input, &f.request_id),
        )
        .await?;
        Ok(Response::new(pb::CreateScheduleResponse {
            frontend_response: Some(public::CreateScheduleResponse {
                conflict_token: 1_i64.to_le_bytes().to_vec().into(),
            }),
        }))
    }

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

    async fn patch_schedule(
        &self,
        request: Request<pb::PatchScheduleRequest>,
    ) -> Result<Response<pb::PatchScheduleResponse>, Status> {
        #[cfg(feature = "eval-scheduler-chain")]
        use temporal_proto::temporal::api::schedule::v1::SchedulePatch;
        let req = request.into_inner();
        let f = req
            .frontend_request
            .as_ref()
            .ok_or_else(|| Status::invalid_argument("missing patch request"))?;
        let patch = f
            .patch
            .as_ref()
            .ok_or_else(|| Status::invalid_argument("missing patch"))?;
        if patch.time_skipping_config.is_some() {
            return Err(Status::unimplemented("scheduler time skipping"));
        }
        let op = Operation::Update(Change::Patch {
            request_id: &f.request_id,
            patch,
        });
        // Keep the existing feature-only callback path for tracked triggers.
        #[cfg(feature = "eval-scheduler-chain")]
        let op = if let Some(trigger) = &patch.trigger_immediately
            && !f.request_id.is_empty()
            && f.schedule_id.starts_with("chain-buffer-")
            && *patch
                == (SchedulePatch {
                    trigger_immediately: Some(*trigger),
                    ..Default::default()
                }) {
            Operation::Trigger(&f.request_id, trigger.overlap_policy)
        } else {
            op
        };
        self.scheduler_reservation(&req.namespace_id, &f.schedule_id, op)
            .await?;
        Ok(Response::new(pb::PatchScheduleResponse {
            frontend_response: Some(Default::default()),
        }))
    }

    async fn delete_schedule(
        &self,
        request: Request<pb::DeleteScheduleRequest>,
    ) -> Result<Response<pb::DeleteScheduleResponse>, Status> {
        let req = request.into_inner();
        let f = req
            .frontend_request
            .ok_or_else(|| Status::invalid_argument("missing schedule request"))?;
        self.scheduler_reservation(&req.namespace_id, &f.schedule_id, Operation::Delete)
            .await?;
        Ok(Response::new(pb::DeleteScheduleResponse {
            frontend_response: Some(Default::default()),
        }))
    }

    async fn describe_schedule(
        &self,
        request: Request<DescribeScheduleRequest>,
    ) -> Result<Response<DescribeScheduleResponse>, Status> {
        #[cfg(feature = "eval-scheduler-chain")]
        if crate::engine::scheduler_grant::owner::is_lookup(&request) {
            use crate::engine::scheduler_grant::owner;
            let lookup = owner::authenticate(&request).await?;
            let shard = self
                .controller
                .shard_of_workflow(&lookup.key.namespace_id, &lookup.key.workflow_id)
                .map_err(|e| self.status(e))?;
            return owner::attest(shard.as_ref(), lookup).await;
        }
        #[cfg(feature = "eval-scheduler-chain")]
        if crate::engine::scheduler_grant::handoff::is_check(&request) {
            return self.scheduler_handoff(request.into_inner()).await;
        }
        let req = request.into_inner();
        let frontend = req
            .frontend_request
            .as_ref()
            .ok_or_else(|| Status::invalid_argument("missing schedule request"))?;
        let mut response = DescribeScheduleResponse::default();
        self.scheduler_reservation(
            &req.namespace_id,
            &frontend.schedule_id,
            Operation::Describe(&mut response),
        )
        .await?;
        Ok(Response::new(response))
    }
}
