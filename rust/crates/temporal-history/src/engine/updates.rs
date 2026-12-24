//! An admitted update lives in the run cache until a worker accepts or rejects
//! it. Publish acceptance and completion only after the history write commits.
use super::*;
use crate::workflow::event_loader::EventLoader;
use crate::workflow::update::{Limits, Registry, StoredUpdates, WithEffects};
use temporal_proto::temporal::api::enums::v1::UpdateWorkflowExecutionLifecycleStage as Stage;
use temporal_proto::temporal::api::protocol::v1::Message;
use temporal_proto::temporal::api::update::v1::UpdateRef;
use temporal_proto::temporal::api::workflowservice::v1 as public;
use temporal_proto::temporal::server::api::enums::v1::WorkflowTaskType;

use temporal_dynamicconfig::keys;

pub(super) fn loader(shard: &dyn ShardContext) -> EventLoader {
    EventLoader {
        cache: shard.event_cache().clone(),
        shard_id: shard.shard_id(),
        shard_uuid: shard.owner().to_owned(),
    }
}

pub(super) async fn process(
    state: &mut MutableState,
    registry: &Registry,
    events: &EventLoader,
    effects: &mut WriteEffects,
    message: &Message,
) -> Result<()> {
    let update = match registry
        .find(
            &StoredUpdates { state, events },
            &message.protocol_instance_id,
        )
        .await
    {
        Some(update) => update,
        None => registry
            .try_resurrect(message)?
            .ok_or_else(|| Error::invalid_argument("unknown update instance"))?,
    };
    update.on_protocol_message(
        message,
        &mut WithEffects {
            state,
            effects: &mut effects.0,
        },
    )
}

impl WorkflowApi {
    pub(super) fn update_registry<'a>(
        &self,
        lease: &'a mut Lease,
        shard: &dyn ShardContext,
        events: &EventLoader,
    ) -> (&'a mut MutableState, &'a Registry) {
        let namespace = lease.state().expect("loaded").namespace().name().to_owned();
        let config = self.dynamic.clone();
        lease
            .with_updates(
                events,
                shard.services().metrics.clone(),
                Box::new(move || Limits {
                    total: keys::WORKFLOW_EXECUTION_MAX_TOTAL_UPDATES
                        .get(&config)
                        .value(&namespace),
                    in_flight: keys::WORKFLOW_EXECUTION_MAX_IN_FLIGHT_UPDATES
                        .get(&config)
                        .value(&namespace),
                    in_flight_size: keys::WORKFLOW_EXECUTION_MAX_IN_FLIGHT_UPDATE_PAYLOADS
                        .get(&config)
                        .value(&namespace),
                    suggest_continue_as_new:
                        keys::WORKFLOW_EXECUTION_MAX_TOTAL_UPDATES_SUGGEST_CONTINUE_AS_NEW_THRESHOLD
                            .get(&config)
                            .value(&namespace),
                }),
            )
            .expect("loaded")
    }

    pub async fn update_workflow_execution(
        &self,
        req: api::UpdateWorkflowExecutionRequest,
    ) -> Result<api::UpdateWorkflowExecutionResponse> {
        let input = req
            .request
            .ok_or_else(|| Error::invalid_argument("missing update request"))?;
        let key = key(req.namespace_id, input.workflow_execution)?;
        let request = input
            .request
            .ok_or_else(|| Error::invalid_argument("missing update"))?;
        let id = request
            .meta
            .as_ref()
            .map(|m| m.update_id.as_str())
            .filter(|id| !id.is_empty())
            .ok_or_else(|| Error::invalid_argument("missing update ID"))?;
        if !request.completion_callbacks.is_empty() {
            return Err(Error::NotPorted("update completion callbacks"));
        }
        let stage = input
            .wait_policy
            .map_or(Stage::Completed, |p| p.lifecycle_stage());
        let shard = self.shard()?;
        let mut lease = self.request_lease(&shard, key).await?;
        let events = loader(shard.as_ref());
        let (state, registry) = self.update_registry(&mut lease, shard.as_ref(), &events);
        let timeout = keys::HISTORY_LONG_POLL_EXPIRATION_INTERVAL
            .get(&self.dynamic)
            .value(state.namespace().name())
            .to_std();
        if !input.first_execution_run_id.is_empty()
            && input.first_execution_run_id != state.execution_info().first_execution_run_id
        {
            return Err(Error::not_found("Workflow execution not found"));
        }
        let run = state.workflow_key();
        let reference = UpdateRef {
            workflow_execution: Some(WorkflowExecution {
                workflow_id: run.workflow_id,
                run_id: run.run_id,
            }),
            update_id: id.to_owned(),
        };
        let (update, existed) = registry
            .find_or_create(
                &StoredUpdates {
                    state,
                    events: &events,
                },
                id,
            )
            .await?;
        if !existed {
            let mut effects = WriteEffects::default();
            update.admit(
                &request,
                &mut WithEffects {
                    state,
                    effects: &mut effects.0,
                },
            )?;
            if state.has_pending_workflow_task() {
                effects.0.apply();
            } else {
                state.add_workflow_task_scheduled(false, WorkflowTaskType::Normal)?;
                lease = lease
                    .persist(
                        shard.as_ref(),
                        Write::Update(UpdateWorkflowMode::UpdateCurrent),
                        TransactionPolicy::Active,
                        None,
                        effects,
                    )
                    .await?;
            }
        }
        lease.release()?;
        let status = update.wait_lifecycle_stage(stage, timeout, None).await?;
        Ok(api::UpdateWorkflowExecutionResponse {
            response: Some(public::UpdateWorkflowExecutionResponse {
                update_ref: Some(reference),
                stage: status.stage as i32,
                outcome: status.outcome,
                propagated_nexus_serialization_context: update.nexus_context(),
                ..Default::default()
            }),
        })
    }

    pub async fn poll_workflow_execution_update(
        &self,
        req: api::PollWorkflowExecutionUpdateRequest,
    ) -> Result<api::PollWorkflowExecutionUpdateResponse> {
        let input = req
            .request
            .ok_or_else(|| Error::invalid_argument("missing poll request"))?;
        let mut reference = input
            .update_ref
            .ok_or_else(|| Error::invalid_argument("missing update reference"))?;
        let key = key(req.namespace_id, reference.workflow_execution.take())?;
        let stage = input
            .wait_policy
            .map_or(Stage::Unspecified, |p| p.lifecycle_stage());
        let shard = self.shard()?;
        let mut lease = self.request_lease(&shard, key).await?;
        let events = loader(shard.as_ref());
        let (state, registry) = self.update_registry(&mut lease, shard.as_ref(), &events);
        let timeout = keys::HISTORY_LONG_POLL_EXPIRATION_INTERVAL
            .get(&self.dynamic)
            .value(state.namespace().name())
            .to_std();
        let run = state.workflow_key();
        reference.workflow_execution = Some(WorkflowExecution {
            workflow_id: run.workflow_id,
            run_id: run.run_id,
        });
        let update = registry
            .find(
                &StoredUpdates {
                    state,
                    events: &events,
                },
                &reference.update_id,
            )
            .await;
        lease.release()?;
        let update = update.ok_or_else(|| Error::not_found("Update not found"))?;
        let status = update.wait_lifecycle_stage(stage, timeout, None).await?;
        Ok(api::PollWorkflowExecutionUpdateResponse {
            response: Some(public::PollWorkflowExecutionUpdateResponse {
                update_ref: Some(reference),
                stage: status.stage as i32,
                outcome: status.outcome,
                propagated_nexus_serialization_context: update.nexus_context(),
            }),
        })
    }
}
