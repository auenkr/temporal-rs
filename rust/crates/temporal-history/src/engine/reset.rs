//! Eligibility checks from transferQueueActiveTaskExecutor.processResetWorkflow.
use super::*;
use crate::queues::TaskError;
use crate::tasks::{Task, TaskKind};
use temporal_persistence::types::WorkflowKeyRequest;

impl WorkflowApi {
    /// The namespace's bad binaries can change between enqueue and execution.
    /// Only a reset that still needs history replay should reach the DLQ.
    pub async fn auto_reset(&self, task: &Task) -> Result<(), TaskError> {
        let TaskKind::ResetWorkflow { version } = task.kind else {
            return Err(Error::NotPorted("not an auto-reset task").into());
        };
        let shard = self.shard()?;
        let key = &task.workflow_key;
        let archetype_id = workflow_archetype_id();
        let mut lease = self.any_run(&shard, key, archetype_id).await?;
        let state = lease.state().expect("loaded");
        if !state.is_running() {
            // Read the pointer directly while holding the run lock. Taking the
            // current-execution lock here would reverse the starting lock order.
            let current = shard
                .get_current_execution(WorkflowKeyRequest {
                    shard_id: shard.shard_id(),
                    namespace_id: key.namespace_id.clone(),
                    workflow_id: key.workflow_id.clone(),
                    run_id: String::new(),
                    archetype_id,
                })
                .await?;
            if current.run_id != key.run_id {
                lease.release()?;
                return Ok(());
            }
        }
        if !state.pending().children().items().is_empty() {
            lease.release()?;
            return Ok(());
        }
        let start_version = state.start_version()?;
        if shard.services().clusters.is_global_namespace_enabled()
            && state.namespace().is_global()
            && version != start_version
        {
            lease.release()?;
            return Err(TaskError::VersionMismatch);
        }
        let namespace = shard.services().namespaces.by_id(&key.namespace_id).await?;
        let eligible = state.has_auto_reset_point(&namespace);
        lease.release()?;
        if eligible {
            return Err(Error::NotPorted("auto-reset history replay").into());
        }
        Ok(())
    }
}
