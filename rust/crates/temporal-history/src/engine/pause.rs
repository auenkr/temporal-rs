//! Pause of a whole workflow (`pauseworkflow` and `unpauseworkflow`).
use super::*;
use temporal_dynamicconfig::keys;
use temporal_proto::temporal::api::history::v1::{
    WorkflowExecutionPausedEventAttributes, WorkflowExecutionUnpausedEventAttributes,
};

impl WorkflowApi {
    fn check_pause_request(&self, reason: &str, request_id: &str, identity: &str) -> Result<()> {
        let limit = keys::MAX_ID_LENGTH_LIMIT.get(&self.dynamic).get();
        for (name, value) in [
            ("reason", reason),
            ("request id", request_id),
            ("identity", identity),
        ] {
            if value.len() as i64 > limit {
                return Err(Error::invalid_argument(format!("{name} is too long.")));
            }
        }
        Ok(())
    }

    /// The workflow gets no workflow task and starts no activity until it is unpaused.
    pub async fn pause_workflow_execution(
        &self,
        req: api::PauseWorkflowExecutionRequest,
    ) -> Result<api::PauseWorkflowExecutionResponse> {
        let shard = self.shard()?;
        Self::active_namespace(&shard, &req.namespace_id).await?;
        let request = req
            .pause_request
            .ok_or_else(|| Error::invalid_argument("pause request is nil."))?;
        self.check_pause_request(&request.reason, &request.request_id, &request.identity)?;
        let key = WorkflowKey::new(req.namespace_id, request.workflow_id, request.run_id);
        let mut lease = self.running(&shard, key, None).await?;
        let state = lease.state().expect("loaded");
        if state.is_paused() {
            let info = state.execution_info().pause_info.as_ref();
            let is_repeated = !request.request_id.is_empty()
                && info.is_some_and(|info| info.request_id == request.request_id);
            lease.release()?;
            if is_repeated {
                return Ok(api::PauseWorkflowExecutionResponse {});
            }
            return Err(ServiceError::failed_precondition("workflow is already paused.").into());
        }
        state.add_workflow_execution_paused(WorkflowExecutionPausedEventAttributes {
            identity: request.identity,
            reason: request.reason,
            request_id: request.request_id,
        })?;
        Self::persist_request(shard.as_ref(), lease, false).await?;
        Ok(api::PauseWorkflowExecutionResponse {})
    }

    pub async fn unpause_workflow_execution(
        &self,
        req: api::UnpauseWorkflowExecutionRequest,
    ) -> Result<api::UnpauseWorkflowExecutionResponse> {
        let shard = self.shard()?;
        Self::active_namespace(&shard, &req.namespace_id).await?;
        let request = req
            .unpause_request
            .ok_or_else(|| Error::invalid_argument("unpause request is nil."))?;
        self.check_pause_request(&request.reason, &request.request_id, &request.identity)?;
        let key = WorkflowKey::new(req.namespace_id, request.workflow_id, request.run_id);
        let mut lease = self.running(&shard, key, None).await?;
        let state = lease.state().expect("loaded");
        if !state.is_paused() {
            lease.release()?;
            return Err(ServiceError::failed_precondition("workflow is not paused.").into());
        }
        state.add_workflow_execution_unpaused(WorkflowExecutionUnpausedEventAttributes {
            identity: request.identity,
            reason: request.reason,
            request_id: request.request_id,
        })?;
        Self::persist_request(shard.as_ref(), lease, true).await?;
        Ok(api::UnpauseWorkflowExecutionResponse {})
    }
}
