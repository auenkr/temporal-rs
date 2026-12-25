//! The isolated eval cluster has one History endpoint for all scheduler shards.
use std::sync::Arc;
use temporal_proto::temporal::server::chasm::lib::scheduler::proto::v1::{
    self as scheduler, scheduler_service_client::SchedulerServiceClient,
    scheduler_service_server::SchedulerService,
};
use temporal_worker::scheduler::HistoryMigrationTarget;
use tonic::{Request, Response, Status, transport::Channel};

struct EvalScheduler(SchedulerServiceClient<Channel>);

pub async fn target(address: String) -> anyhow::Result<Arc<HistoryMigrationTarget>> {
    let client = SchedulerServiceClient::connect(address).await?;
    Ok(Arc::new(HistoryMigrationTarget(Arc::new(EvalScheduler(
        client,
    )))))
}

#[tonic::async_trait]
impl SchedulerService for EvalScheduler {
    async fn create_from_migration_state(
        &self,
        request: Request<scheduler::CreateFromMigrationStateRequest>,
    ) -> Result<Response<scheduler::CreateFromMigrationStateResponse>, Status> {
        self.0.clone().create_from_migration_state(request).await
    }
}
