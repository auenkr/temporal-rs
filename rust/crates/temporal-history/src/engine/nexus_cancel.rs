use std::collections::BTreeMap;

use temporal_chasm::type_id::generate_type_id;
use temporal_common::backoff::Exponential;
use temporal_dynamicconfig::keys::nexus_operation;
use temporal_persistence::manager::NexusEndpointManager;
use temporal_persistence::manager::nexus_endpoint::NexusEndpointEntry;
use temporal_persistence::types::ListNexusEndpointsRequest;
use temporal_proto::temporal::api::workflowservice::v1::RequestCancelNexusOperationExecutionRequest;
use temporal_proto::temporal::server::api::persistence::v1::nexus_endpoint_target::Variant;

use super::*;
use crate::tasks::{Chasm, Task, TaskKind};
use crate::time::Duration;

pub use temporal_chasm::nexus_operation::{
    InvocationResult, cancellation::Outcome as CancelResult,
};
use temporal_proto::temporal::api::nexus::v1::request;

/// Resolve a classic workflow endpoint within one version of the endpoint table.
pub async fn workflow_endpoint_by_name(
    endpoints: &NexusEndpointManager,
    name: &str,
) -> Result<Option<NexusEndpointEntry>> {
    let mut query = ListNexusEndpointsRequest {
        page_size: 100,
        ..Default::default()
    };
    loop {
        let page = endpoints.list_nexus_endpoints(&query).await?;
        for entry in page.entries {
            if entry.endpoint.spec.as_ref().is_some_and(|s| s.name == name) {
                return Ok(Some(entry));
            }
        }
        if page.next_page_token.is_empty() {
            return Ok(None);
        }
        query.next_page_token = page.next_page_token;
        query.last_known_table_version = page.table_version;
    }
}

pub enum Outcome {
    Start(InvocationResult),
    Cancel(CancelResult),
}

pub struct Delivery {
    pub endpoint_id: String,
    pub variant: request::Variant,
    pub header: BTreeMap<String, String>,
    pub start_to_close: Option<Duration>,
    pub schedule_to_start: Option<Duration>,
    pub schedule_to_close: Option<Duration>,
}

pub fn is_delivery(task: &Chasm) -> bool {
    task.info.archetype_id == generate_type_id("nexusoperation.operation")
        && (task.info.type_id == generate_type_id("nexusoperation.cancellation")
            || task.info.type_id == generate_type_id("nexusoperation.invocation"))
}

fn outbound(task: &Task) -> Result<&Chasm> {
    match &task.kind {
        TaskKind::Chasm(task) if is_delivery(task) => Ok(task),
        _ => Err(Error::invalid_argument(
            "expected standalone Nexus delivery",
        )),
    }
}

impl WorkflowApi {
    pub(crate) async fn terminate_operation(
        &self,
        namespace_id: &str,
        input: temporal_proto::temporal::api::workflowservice::v1::TerminateNexusOperationExecutionRequest,
    ) -> Result<()> {
        let shard = self.shard()?;
        let key = WorkflowKey::new(namespace_id, &input.operation_id, &input.run_id);
        let archetype = generate_type_id("nexusoperation.operation");
        let mut lease = self.any_run(&shard, &key, archetype).await?;
        let state = lease.state().expect("loaded");
        super::child::require_active(state, shard.as_ref())?;
        state.terminate_operation(
            temporal_chasm::component::TerminateRequest {
                request_id: input.request_id,
                identity: input.identity,
                reason: input.reason,
                details: None,
            },
            &shard.services().metrics,
        )?;
        persist_cancel(lease, shard.as_ref()).await
    }

    pub(crate) async fn request_operation_cancel(
        &self,
        namespace_id: &str,
        cancel: RequestCancelNexusOperationExecutionRequest,
        endpoints: &NexusEndpointManager,
    ) -> Result<()> {
        let shard = self.shard()?;
        let key = WorkflowKey::new(namespace_id, &cancel.operation_id, &cancel.run_id);
        let archetype = generate_type_id("nexusoperation.operation");
        let mut lease = self.any_run(&shard, &key, archetype).await?;
        let state = lease.state().expect("loaded");
        super::child::require_active(state, shard.as_ref())?;
        let Some(endpoint_id) =
            state.request_operation_cancel(cancel, &shard.services().metrics)?
        else {
            // Go commits the touched root and cancellation on replay without dispatching again.
            if state.is_running() {
                return persist_cancel(lease, shard.as_ref()).await;
            }
            return lease.release();
        };
        let entry = endpoints.get_nexus_endpoint(&endpoint_id).await?;
        let target = entry
            .endpoint
            .spec
            .as_ref()
            .and_then(|spec| spec.target.as_ref());
        match target.and_then(|target| target.variant.as_ref()) {
            Some(Variant::Worker(worker))
                if !worker.namespace_id.is_empty() && !worker.task_queue.is_empty() => {}
            Some(Variant::External(external)) if !external.url.is_empty() => {}
            _ => return Err(Error::invalid_argument("invalid Nexus endpoint target")),
        }
        persist_cancel(lease, shard.as_ref()).await
    }

    pub async fn prepare_operation_delivery(&self, task: &Task) -> Result<Option<Delivery>> {
        let shard = self.shard()?;
        let mut lease = self.callback_lease(&shard, task).await?;
        let state = lease.state().expect("loaded");
        let request = state.operation_delivery(outbound(task)?, &shard.services().metrics)?;
        lease.release()?;
        Ok(request)
    }

    pub async fn save_operation_delivery(&self, task: &Task, outcome: Outcome) -> Result<()> {
        let shard = self.shard()?;
        let mut lease = self.callback_lease(&shard, task).await?;
        let state = lease.state().expect("loaded");
        let config = nexus_operation::RETRY_POLICY.get(&self.dynamic).get();
        let policy = Exponential::new(config.initial_interval)
            .maximum(config.max_interval)
            .expiration(Duration::ZERO);
        if !state.save_operation_delivery(
            outbound(task)?,
            &shard.services().metrics,
            outcome,
            &policy,
        )? {
            return lease.release();
        }
        persist_cancel(lease, shard.as_ref()).await
    }
}

async fn persist_cancel(lease: Lease, shard: &dyn ShardContext) -> Result<()> {
    lease
        .persist(
            shard,
            Write::Update(UpdateWorkflowMode::UpdateCurrent),
            TransactionPolicy::Active,
            None,
            WriteEffects::default(),
        )
        .await?
        .release()
}
