//! Moves schedules between workflows and CHASM.

use std::time::Duration;

use chrono::{DateTime, Utc};
use temporal_common::{log::tags as log_tags, primitives::SCHEDULE_WORKFLOW_ID_PREFIX};
use temporal_proto::temporal::{
    api::{
        common::v1::WorkflowExecution,
        enums::v1::WorkflowExecutionStatus,
        workflowservice::v1::{DescribeWorkflowExecutionRequest, SignalWorkflowExecutionRequest},
    },
    server::chasm::lib::scheduler::proto::v1::MigrateToWorkflowRequest,
};
use temporal_worker::dummy;

use super::{migrate_schedule_request::SchedulerTarget, *};

const SIGNAL_MIGRATE_TO_CHASM: &str = "migrate-to-chasm";
/// How long a sentinel keeps the ID of a schedule.
const SENTINEL_IDLE_TIME: Duration = Duration::from_secs(15 * 60);

fn execution(schedule_id: &str) -> WorkflowExecution {
    WorkflowExecution {
        workflow_id: format!("{SCHEDULE_WORKFLOW_ID_PREFIX}{schedule_id}"),
        run_id: String::new(),
    }
}

impl AdminHandler {
    pub(super) async fn migrate_schedule(
        &self,
        context: Context,
        request: MigrateScheduleRequest,
    ) -> Result<MigrateScheduleResponse, Status> {
        if request.namespace.is_empty() {
            return Err(errors::namespace_not_set().into());
        }
        if request.schedule_id.is_empty() {
            return Err(errors::schedule_id_not_set().into());
        }
        if request.target == SchedulerTarget::Unspecified as i32 {
            return Err(errors::migration_target_not_set().into());
        }
        if request.identity.is_empty() {
            return Err(errors::identity_not_set().into());
        }
        let namespace_id = self.namespace_id(&request.namespace).await?;
        match SchedulerTarget::try_from(request.target) {
            Ok(SchedulerTarget::Chasm) => {
                let signal = SignalWorkflowExecutionRequest {
                    namespace: request.namespace,
                    workflow_execution: Some(execution(&request.schedule_id)),
                    signal_name: SIGNAL_MIGRATE_TO_CHASM.into(),
                    identity: request.identity,
                    request_id: request.request_id,
                    ..Default::default()
                };
                let request = history::SignalWorkflowExecutionRequest {
                    namespace_id,
                    signal_request: Some(signal),
                    ..Default::default()
                };
                let history = &self.parts.history;
                history
                    .signal_workflow_execution(context.call(request))
                    .await?;
            }
            Ok(SchedulerTarget::Workflow) => {
                self.migrate_to_workflow(&context, namespace_id, request)
                    .await?;
            }
            _ => {
                return Err(ServiceError::invalid_argument(format!(
                    "unknown migration target: {}",
                    request.target
                ))
                .into());
            }
        }
        Ok(MigrateScheduleResponse::default())
    }

    async fn migrate_to_workflow(
        &self,
        context: &Context,
        namespace_id: String,
        request: MigrateScheduleRequest,
    ) -> Result<(), Status> {
        let schedule_id = request.schedule_id;
        let describe = history::DescribeWorkflowExecutionRequest {
            namespace_id: namespace_id.clone(),
            request: Some(DescribeWorkflowExecutionRequest {
                namespace: request.namespace,
                execution: Some(execution(&schedule_id)),
            }),
        };
        let history = &self.parts.history;
        let described = history
            .describe_workflow_execution(context.call(describe))
            .await;
        let info = match described {
            Ok(response) => response.into_inner().workflow_execution_info,
            Err(status) if errors::is_not_found(&status) => None,
            Err(status) => return Err(status),
        };
        // A closed workflow does not keep the ID. This matters for sentinels, which can be
        // described until the retention of the namespace is over.
        let running = info.filter(|info| info.status == WorkflowExecutionStatus::Running as i32);
        if let Some(info) = running {
            let name = info.r#type.unwrap_or_default().name;
            if name == dummy::WORKFLOW_TYPE {
                let start = info.start_time.unwrap_or_default();
                let start = DateTime::from_timestamp(start.seconds, 0).unwrap_or_default();
                let age = (Utc::now() - start).to_std().unwrap_or_default();
                tracing::warn!(
                    { log_tags::SCHEDULE_ID } = schedule_id,
                    "sentinel-idle-time" = ?SENTINEL_IDLE_TIME.saturating_sub(age),
                    "sentinel-age" = ?age,
                    "schedule migration to workflow blocked by workflow sentinel"
                );
                return Err(ServiceError::unavailable(
                    "schedule is a sentinel; please retry after sentinel expires",
                )
                .into());
            }
            tracing::warn!(
                { log_tags::SCHEDULE_ID } = schedule_id,
                { log_tags::WORKFLOW_TYPE } = name,
                "schedule migration to workflow found existing workflow"
            );
        }
        let migrate = MigrateToWorkflowRequest {
            namespace_id,
            schedule_id,
            identity: request.identity,
            request_id: request.request_id,
        };
        let scheduler = &self.parts.scheduler;
        scheduler.migrate_to_workflow(context.call(migrate)).await?;
        Ok(())
    }
}
