//! External requests can arrive while a worker holds a workflow task.
//! MutableState buffers their events until the task finishes.
use super::*;
use crate::time::time_value;
use temporal_proto::temporal::api::common::v1::{Link, link};
use temporal_proto::temporal::api::enums::v1::EventType;
use temporal_proto::temporal::api::history::v1::WorkflowExecutionSignaledEventAttributes;
use temporal_proto::temporal::server::api::enums::v1::WorkflowTaskType;

fn verify_parent(
    state: &MutableState,
    child_only: bool,
    parent: Option<&WorkflowExecution>,
) -> Result<()> {
    let info = state.execution_info();
    if child_only
        && parent.is_none_or(|p| {
            p.workflow_id != info.parent_workflow_id || p.run_id != info.parent_run_id
        })
    {
        return Err(Error::not_found("Workflow parent does not match"));
    }
    Ok(())
}

impl WorkflowApi {
    pub(super) async fn request_lease(
        &self,
        shard: &Arc<dyn ShardContext>,
        key: WorkflowKey,
    ) -> Result<Lease> {
        let mut lease = self
            .cache
            .acquire_run(
                shard.as_ref(),
                key.clone(),
                workflow_archetype_id(),
                Priority::High,
            )
            .await?
            .load_ready(shard.clone(), (self.settings)(&key.namespace_id))
            .await?;
        let namespace = lease.state().expect("loaded").namespace();
        let cluster = shard.current_cluster_name();
        if !namespace.is_active_in(&cluster) {
            return Err(ServiceError::namespace_not_active(
                namespace.name(),
                &cluster,
                namespace.active_cluster_name(),
            )
            .into());
        }
        Ok(lease)
    }

    async fn persist_request(
        shard: &dyn ShardContext,
        mut lease: Lease,
        schedule: bool,
    ) -> Result<()> {
        let state = lease.state().expect("loaded");
        if schedule && !state.has_pending_workflow_task() {
            state.add_workflow_task_scheduled(false, WorkflowTaskType::Normal)?;
        }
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

    pub async fn signal_workflow_execution(
        &self,
        req: api::SignalWorkflowExecutionRequest,
    ) -> Result<api::SignalWorkflowExecutionResponse> {
        let signal = req
            .signal_request
            .ok_or_else(|| Error::invalid_argument("Missing signal request"))?;
        if signal.signal_name.is_empty() {
            return Err(Error::invalid_argument("Missing signal name"));
        }
        let shard = self.shard()?;
        let key = key(req.namespace_id, signal.workflow_execution)?;
        let mut lease = self.request_lease(&shard, key).await?;
        let state = lease.state().expect("loaded");
        let run = state.workflow_key();
        let response = api::SignalWorkflowExecutionResponse {
            link: Some(Link {
                variant: Some(link::Variant::WorkflowEvent(link::WorkflowEvent {
                    namespace: signal.namespace,
                    workflow_id: run.workflow_id,
                    run_id: run.run_id,
                    reference: Some(link::workflow_event::Reference::RequestIdRef(
                        link::workflow_event::RequestIdReference {
                            request_id: signal.request_id.clone(),
                            event_type: EventType::WorkflowExecutionSignaled as i32,
                        },
                    )),
                })),
            }),
        };
        if !signal.request_id.is_empty()
            && state
                .pending()
                .signal_requests()
                .ids
                .contains(&signal.request_id)
        {
            lease.release()?;
            return Ok(response);
        }
        if !state.is_running() {
            return Err(Error::not_found("workflow execution already completed"));
        }
        verify_parent(
            state,
            req.child_workflow_only,
            req.external_workflow_execution.as_ref(),
        )?;
        let backoff = !state.had_or_has_workflow_task()
            && time_value(state.execution_info().execution_time.as_ref())
                > time_value(state.execution_state().start_time.as_ref());
        if !signal.request_id.is_empty() {
            state.add_signal_requested(&signal.request_id);
        }
        state.add_workflow_execution_signaled(
            WorkflowExecutionSignaledEventAttributes {
                signal_name: signal.signal_name,
                input: signal.input,
                identity: signal.identity,
                header: signal.header,
                external_workflow_execution: req.external_workflow_execution,
                request_id: signal.request_id,
                ..Default::default()
            },
            signal.links,
        )?;
        Self::persist_request(shard.as_ref(), lease, !backoff).await?;
        Ok(response)
    }

    pub async fn request_cancel_workflow_execution(
        &self,
        req: api::RequestCancelWorkflowExecutionRequest,
    ) -> Result<api::RequestCancelWorkflowExecutionResponse> {
        let cancel = req
            .cancel_request
            .as_ref()
            .ok_or_else(|| Error::invalid_argument("Missing cancel request"))?;
        let mut key = key(req.namespace_id.clone(), cancel.workflow_execution.clone())?;
        let first = &cancel.first_execution_run_id;
        if !first.is_empty() {
            key.run_id.clear();
        }
        let shard = self.shard()?;
        let mut lease = self.request_lease(&shard, key).await?;
        let state = lease.state().expect("loaded");
        if state.is_running() {
            if !first.is_empty() && *first != state.execution_info().first_execution_run_id {
                return Err(Error::not_found("Workflow execution not found"));
            }
            verify_parent(
                state,
                req.child_workflow_only,
                req.external_workflow_execution.as_ref(),
            )?;
            if !state.execution_info().cancel_requested {
                state.add_workflow_execution_cancel_requested(req)?;
                Self::persist_request(shard.as_ref(), lease, true).await?;
                return Ok(Default::default());
            }
        }
        lease.release()?;
        Ok(Default::default())
    }
}
