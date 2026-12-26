use std::collections::BTreeMap;

use temporal_chasm::type_id::generate_type_id;
use temporal_common::backoff::Exponential;
use temporal_dynamicconfig::keys::nexus_operation;

use super::*;
use crate::tasks::{Chasm, Task, TaskKind};
use crate::time::Duration;

pub use temporal_chasm::nexus_operation::cancellation::Outcome;

pub struct Cancellation {
    pub endpoint_id: String,
    pub endpoint: String,
    pub service: String,
    pub operation: String,
    pub token: String,
    pub header: BTreeMap<String, String>,
    pub start_to_close: Option<Duration>,
    pub schedule_to_close: Option<Duration>,
}

pub fn is_cancellation(task: &Chasm) -> bool {
    task.info.archetype_id == generate_type_id("nexusoperation.operation")
        && task.info.type_id == generate_type_id("nexusoperation.cancellation")
}

fn outbound(task: &Task) -> Result<&Chasm> {
    match &task.kind {
        TaskKind::Chasm(task) if is_cancellation(task) => Ok(task),
        _ => Err(Error::invalid_argument("expected standalone Nexus cancellation")),
    }
}

impl WorkflowApi {
    pub async fn prepare_operation_cancel(&self, task: &Task) -> Result<Option<Cancellation>> {
        let shard = self.shard()?;
        let mut lease = self.callback_lease(&shard, task).await?;
        let state = lease.state().expect("loaded");
        let request = state.operation_cancel(outbound(task)?, &shard.services().metrics)?;
        lease.release()?;
        Ok(request)
    }

    pub async fn save_operation_cancel(&self, task: &Task, outcome: Outcome) -> Result<()> {
        let shard = self.shard()?;
        let mut lease = self.callback_lease(&shard, task).await?;
        let state = lease.state().expect("loaded");
        let config = nexus_operation::RETRY_POLICY.get(&self.dynamic).get();
        let policy = Exponential::new(config.initial_interval)
            .maximum(config.max_interval)
            .expiration(Duration::ZERO);
        if !state.save_operation_cancel(outbound(task)?, &shard.services().metrics, outcome, &policy)? {
            return lease.release();
        }
        lease
            .persist(
                shard.as_ref(),
                Write::Update(UpdateWorkflowMode::UpdateCurrent),
                TransactionPolicy::Active,
                None,
                WriteEffects::default(),
            )
            .await?
            .release()
    }
}
