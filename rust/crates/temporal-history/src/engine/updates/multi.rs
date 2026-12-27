use super::*;
use crate::engine::signal_with_start::{current_record, is_not_found};
use crate::engine::start::{Duplicate, check_version, event_link};
use crate::workflow::update::aborted_by_closing_workflow;
use temporal_namespace::Namespace;
use temporal_persistence::types::WorkflowKeyRequest;
use temporal_proto::temporal::api::enums::v1::{
    WorkflowExecutionStatus as Status, WorkflowIdConflictPolicy as Conflict,
};
use temporal_proto::temporal::server::api::historyservice::v1::{
    execute_multi_operation_request::operation::Operation,
    execute_multi_operation_response::{Response, response::Response as Answer},
};
use uuid::Uuid;

fn failure(error: Error, index: usize, started: bool) -> Error {
    let cause = match error {
        Error::Service(cause) => cause,
        Error::Persistence(cause) => ServiceError::from(cause),
        other => return other,
    };
    let operation = if index == 0 { "Start" } else { "Update" };
    let message = format!("MultiOperation could not be executed: {operation} failed: {cause}");
    let mut errors = vec![None, None];
    if !started {
        errors[1 - index] = Some(ServiceError::multi_operation_aborted(
            "Operation was aborted.",
        ));
    }
    errors[index] = Some(cause);
    ServiceError::multi_operation_execution(message, errors).into()
}

fn start_error(error: Error) -> Error {
    failure(error, 0, false)
}

fn update_error(error: Error) -> Error {
    failure(error, 1, false)
}

fn response(
    start: api::StartWorkflowExecutionResponse,
    update: api::UpdateWorkflowExecutionResponse,
) -> api::ExecuteMultiOperationResponse {
    let responses = [Answer::StartWorkflow(start), Answer::UpdateWorkflow(update)];
    api::ExecuteMultiOperationResponse {
        responses: responses
            .into_iter()
            .map(|answer| Response {
                response: Some(answer),
            })
            .collect(),
    }
}

impl WorkflowApi {
    pub async fn execute_multi_operation(
        &self,
        input: api::ExecuteMultiOperationRequest,
        client: &dyn MatchingService,
    ) -> Result<api::ExecuteMultiOperationResponse> {
        let shard = self.shard()?;
        let namespace = Self::active_namespace(&shard, &input.namespace_id).await?;
        let first = self.multi_attempt(&input, client, &shard, &namespace).await;
        let Err(error) = first else {
            return first;
        };
        if error != aborted_by_closing_workflow() {
            return Err(error);
        }
        if !keys::ENABLE_UPDATE_WITH_START_RETRY_ON_CLOSED_WORKFLOW_ABORT
            .get(&self.dynamic)
            .value(namespace.name())
        {
            return Err(update_error(error));
        }
        match self.multi_attempt(&input, client, &shard, &namespace).await {
            Err(error) if error == aborted_by_closing_workflow() => {
                let retryable =
                    keys::ENABLE_UPDATE_WITH_START_RETRYABLE_ERROR_ON_CLOSED_WORKFLOW_ABORT
                        .get(&self.dynamic)
                        .value(namespace.name());
                Err(update_error(if retryable {
                    ServiceError::aborted(error.to_string()).into()
                } else {
                    error
                }))
            }
            result => result,
        }
    }

    async fn multi_attempt(
        &self,
        input: &api::ExecuteMultiOperationRequest,
        client: &dyn MatchingService,
        shard: &Arc<dyn ShardContext>,
        namespace: &Arc<Namespace>,
    ) -> Result<api::ExecuteMultiOperationResponse> {
        if input.operations.len() != 2 {
            return Err(Error::invalid_argument("expected exactly 2 operations"));
        }
        let Some(Operation::UpdateWorkflow(update)) = &input.operations[1].operation else {
            return Err(Error::invalid_argument(
                "expected second operation to be Update Workflow",
            ));
        };
        let Some(Operation::StartWorkflow(start)) = &input.operations[0].operation else {
            return Err(Error::invalid_argument(
                "expected first operation to be Start Workflow",
            ));
        };
        let mut start = start.clone();
        let request = start
            .start_request
            .as_mut()
            .ok_or_else(|| start_error(Error::invalid_argument("Missing start request.")))?;
        let update_request = update
            .request
            .as_ref()
            .ok_or_else(|| update_error(Error::invalid_argument("missing update request")))?;
        let workflow_id = &input.workflow_id;
        if start.namespace_id != input.namespace_id
            || update.namespace_id != input.namespace_id
            || request.workflow_id != *workflow_id
            || update_request
                .workflow_execution
                .as_ref()
                .is_none_or(|execution| {
                    execution.workflow_id != *workflow_id || !execution.run_id.is_empty()
                })
        {
            return Err(Error::invalid_argument(
                "inconsistent multi-operation target",
            ));
        }
        let id = update_request
            .request
            .as_ref()
            .and_then(|request| request.meta.as_ref())
            .map_or("", |meta| meta.update_id.as_str());
        let key = WorkflowKey::new(&input.namespace_id, workflow_id, "");
        let pointer = self
            .cache
            .acquire(key, workflow_archetype_id(), Priority::High)
            .await
            .map_err(start_error)?;
        let lookup = WorkflowKeyRequest {
            namespace_id: input.namespace_id.clone(),
            workflow_id: workflow_id.clone(),
            run_id: String::new(),
            archetype_id: workflow_archetype_id(),
            shard_id: shard.shard_id(),
        };
        let mut previous = None;
        let mut replacement = None;
        match shard.get_current_execution(lookup).await {
            Ok(current) => {
                let key = WorkflowKey::new(&input.namespace_id, workflow_id, &current.run_id);
                let mut lease = self.request_lease(shard, key).await.map_err(start_error)?;
                let events = loader(shard.as_ref());
                let (state, registry) = self.update_registry(&mut lease, shard.as_ref(), &events);
                let known = registry
                    .find(
                        &StoredUpdates {
                            state,
                            events: &events,
                        },
                        id,
                    )
                    .await;
                let completed = known.as_ref().is_some_and(|update| update.is_completed());
                if completed
                    || state.is_running()
                        && (known.is_some()
                            || state.execution_state().create_request_id == request.request_id
                            || request.workflow_id_conflict_policy() == Conflict::UseExisting)
                {
                    let result = api::StartWorkflowExecutionResponse {
                        clock: Some(shard.new_vector_clock()?),
                        link: (!completed)
                            .then(|| event_link(namespace.name(), workflow_id, &current.run_id)),
                        run_id: current.run_id,
                        status: state.execution_state().status,
                        ..Default::default()
                    };
                    pointer.release()?;
                    let updated = self
                        .update_locked(shard, lease, update_request, client)
                        .await
                        .map_err(|error| {
                            if error == aborted_by_closing_workflow() {
                                error
                            } else {
                                update_error(error)
                            }
                        })?;
                    return Ok(response(result, updated));
                }
                self.prepare_start(namespace.name(), request)
                    .map_err(start_error)?;
                let record = current_record(state);
                let policy = self
                    .resolve_duplicate(
                        shard.now(),
                        namespace.name(),
                        workflow_id,
                        &record,
                        request.workflow_id_reuse_policy(),
                        request.workflow_id_conflict_policy(),
                    )
                    .map_err(start_error)?;
                match policy {
                    Duplicate::Terminate => replacement = Some(lease),
                    Duplicate::Follow => {
                        let version = state.close_version().map_err(start_error)?;
                        check_version(shard.as_ref(), namespace, version).map_err(start_error)?;
                        previous = Some((current.run_id, version));
                        lease.release()?;
                    }
                    Duplicate::UseExisting => {
                        return Err(start_error(Error::unavailable("Workflow was not started")));
                    }
                }
            }
            Err(error) if is_not_found(&error) => {
                self.prepare_start(namespace.name(), request)
                    .map_err(start_error)?;
            }
            Err(error) => return Err(start_error(error)),
        }
        let run_id = Uuid::new_v4().to_string();
        let state = self
            .new_run(shard, namespace, &start, &run_id, None)
            .map_err(start_error)?;
        let mut lease = self
            .cache
            .acquire(
                state.workflow_key(),
                workflow_archetype_id(),
                Priority::High,
            )
            .await
            .map_err(start_error)?;
        lease.install(state).map_err(start_error)?;
        let (lease, pending) = self
            .prepare_update(shard.as_ref(), lease, update_request)
            .await
            .map_err(update_error)?;
        if let Some(current) = replacement {
            self.replace_locked(
                shard,
                current,
                namespace,
                &run_id,
                Write::Replace(Box::new(lease)),
            )
            .await
            .map_err(start_error)?;
        } else {
            Self::create_locked(shard, lease, previous.as_ref())
                .await
                .map_err(start_error)?;
        }
        pointer.release()?;
        let updated = self
            .finish_update(shard.as_ref(), pending, client)
            .await
            .map_err(|error| failure(error, 1, true))?;
        Ok(response(
            api::StartWorkflowExecutionResponse {
                clock: Some(shard.new_vector_clock()?),
                link: Some(event_link(namespace.name(), workflow_id, &run_id)),
                first_execution_run_id: run_id.clone(),
                run_id,
                started: true,
                status: Status::Running as i32,
                ..Default::default()
            },
            updated,
        ))
    }
}
