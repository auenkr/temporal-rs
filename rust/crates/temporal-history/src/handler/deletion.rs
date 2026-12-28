use super::*;
use crate::time::{EPOCH, from_proto_timestamp};
use temporal_persistence_visibility_manager::DeleteWorkflowExecutionRequest as VisibilityDelete;

impl HistoryHandler {
    pub(super) async fn force_delete(
        &self,
        input: ForceDeleteWorkflowExecutionRequest,
    ) -> Result<ForceDeleteWorkflowExecutionResponse> {
        crate::engine::validate_namespace(&input.namespace_id)?;
        let execution = input
            .request
            .and_then(|request| request.execution)
            .ok_or_else(|| Error::invalid_argument("Missing workflow execution."))?;
        let engine = self
            .engine(&input.namespace_id, &execution.workflow_id)
            .await?;
        let api = engine
            .workflows()
            .ok_or(Error::NotPorted("workflow engine not configured"))?;
        let warnings = api
            .force_delete_execution(
                input.namespace_id,
                execution,
                input.archetype_id,
                self.visibility.as_ref(),
            )
            .await?;
        Ok(ForceDeleteWorkflowExecutionResponse {
            response: Some(temporal_proto::temporal::server::api::adminservice::v1::DeleteWorkflowExecutionResponse { warnings }),
        })
    }

    pub(super) async fn remove_visibility(
        &self,
        input: DeleteWorkflowVisibilityRecordRequest,
    ) -> Result<DeleteWorkflowVisibilityRecordResponse> {
        if input.namespace_id.is_empty() {
            return Err(Error::invalid_argument("Namespace not set on request."));
        }
        let execution = input
            .execution
            .ok_or_else(|| Error::invalid_argument("WorkflowExecution not set on request."))?;
        let close = from_proto_timestamp(input.workflow_close_time.as_ref());
        self.visibility
            .delete_workflow_execution(&VisibilityDelete {
                namespace_id: input.namespace_id,
                workflow_id: execution.workflow_id,
                run_id: execution.run_id,
                task_id: i64::MAX,
                close_time: (close > EPOCH).then_some(close),
                start_time: from_proto_timestamp(input.workflow_start_time.as_ref()),
                create_time: None,
                is_retention_delete: false,
            })
            .await?;
        Ok(DeleteWorkflowVisibilityRecordResponse {})
    }

    pub(super) async fn remove_execution(
        &self,
        input: DeleteExecutionRequest,
    ) -> Result<DeleteExecutionResponse> {
        crate::engine::validate_namespace(&input.namespace_id)?;
        let id = input
            .execution
            .as_ref()
            .map_or("", |execution| execution.workflow_id.as_str());
        if input.archetype_id == 0 {
            return Err(Error::invalid_argument("Missing archetype ID."));
        }
        if id.is_empty() {
            return Err(Error::invalid_argument(
                "Can't load workflow execution.  WorkflowId not set.",
            ));
        }
        let engine = self.engine(&input.namespace_id, id).await?;
        let api = engine
            .workflows()
            .ok_or(Error::NotPorted("workflow engine not configured"))?;
        let id = id.to_owned();
        let archetype = input.archetype_id;
        api.delete_chasm_execution(input).await.map_err(|error| {
            if id.is_empty() || !crate::workflow::event_loader::is_not_found(&error) {
                return error;
            }
            let name = if archetype == temporal_chasm::type_id::workflow_archetype_id() {
                "workflow"
            } else if archetype == crate::workflow::mutable_state::standalone::archetype() {
                "activity"
            } else if archetype == temporal_chasm::scheduler::archetype() {
                "scheduler"
            } else if archetype == temporal_chasm::concurrency::archetype() {
                "concurrency_limiter"
            } else if archetype
                == temporal_chasm::type_id::generate_type_id("nexusoperation.operation")
            {
                "operation"
            } else {
                "execution"
            };
            Error::not_found(format!("{name} not found for ID: {id}"))
        })?;
        Ok(DeleteExecutionResponse {})
    }
}
