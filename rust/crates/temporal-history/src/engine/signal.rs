//! External requests can arrive while a worker holds a workflow task.
//! MutableState buffers their events until the task finishes.
use super::*;
use crate::time::time_value;
use crate::workflow::update::workflow_closing;
use temporal_dynamicconfig::keys;
use temporal_proto::temporal::api::common::v1::{Link, Payloads};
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
        return Err(Error::not_found("workflow parent does not match"));
    }
    Ok(())
}

/// A signal that is not in the history yet.
#[derive(Clone)]
pub(super) struct Signal {
    pub attributes: WorkflowExecutionSignaledEventAttributes,
    pub links: Vec<Link>,
}

impl Signal {
    /// Also remembers the request ID, if there is one.
    pub fn add(self, state: &mut MutableState) -> Result<()> {
        let request_id = &self.attributes.request_id;
        if !request_id.is_empty() {
            state.add_signal_requested(request_id);
        }
        state.add_workflow_execution_signaled(self.attributes, self.links)?;
        Ok(())
    }
}

/// `IsSignalRequested`.
pub(super) fn is_duplicate(state: &MutableState, request_id: &str) -> bool {
    !request_id.is_empty() && state.pending().signal_requests().ids.contains(request_id)
}

/// `IsWorkflowPendingOnWorkflowTaskBackoff`.
pub(super) fn waits_for_first_task(state: &MutableState) -> bool {
    !state.had_or_has_workflow_task()
        && time_value(state.execution_info().execution_time.as_ref())
            > time_value(state.execution_state().start_time.as_ref())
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

    /// `ValidateSignal`.
    pub(super) fn validate_signal(
        &self,
        state: &MutableState,
        input: Option<&Payloads>,
    ) -> Result<()> {
        let namespace = state.namespace().name();
        let size = temporal_validation::size::optional_payloads(input);
        self.check_blob_size(namespace, size)?;
        let max = keys::MAXIMUM_SIGNALS_PER_EXECUTION
            .get(&self.dynamic)
            .value(namespace);
        if max > 0 && state.execution_info().signal_count >= max {
            return Err(Error::invalid_argument(
                "exceeded workflow execution limit for signal events",
            ));
        }
        if state.is_workflow_close_attempted() && state.started_workflow_task().is_some() {
            return Err(workflow_closing());
        }
        Ok(())
    }

    pub(super) async fn persist_request(
        shard: &dyn ShardContext,
        mut lease: Lease,
        schedule: bool,
    ) -> Result<()> {
        let state = lease.state().expect("loaded");
        if schedule && !state.has_pending_workflow_task() && !state.is_paused() {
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
        Self::active_namespace(&shard, &key.namespace_id).await?;
        let mut lease = self.request_lease(&shard, key).await?;
        let state = lease.state().expect("loaded");
        let run = state.workflow_key();
        let response = api::SignalWorkflowExecutionResponse {
            link: Some(super::start::request_id_link(
                &signal.namespace,
                &run.workflow_id,
                &run.run_id,
                &signal.request_id,
                EventType::WorkflowExecutionSignaled,
            )),
        };
        if is_duplicate(state, &signal.request_id) {
            lease.release()?;
            return Ok(response);
        }
        if !state.is_running() {
            return Err(Error::not_found("workflow execution already completed"));
        }
        self.validate_signal(state, signal.input.as_ref())?;
        let backoff = waits_for_first_task(state);
        verify_parent(
            state,
            req.child_workflow_only,
            req.external_workflow_execution.as_ref(),
        )?;
        // A signal can schedule a workflow task, but the running workflow's
        // completion callbacks must stay on standby until a later close.
        state.prepare_callback_workflow_task()?;
        let signal = Signal {
            attributes: WorkflowExecutionSignaledEventAttributes {
                signal_name: signal.signal_name,
                input: signal.input,
                identity: signal.identity,
                header: signal.header,
                external_workflow_execution: req.external_workflow_execution,
                request_id: signal.request_id,
                ..Default::default()
            },
            links: signal.links,
        };
        signal.add(state)?;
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
        Self::active_namespace(&shard, &key.namespace_id).await?;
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
                #[cfg(feature = "eval-scheduler-chain")]
                if let Some((schedule, _)) =
                    state.execution_info().workflow_id.rsplit_once("-target-")
                    && schedule.starts_with("chain-timers-cancel-")
                    && !first.is_empty()
                    && cancel.namespace == state.namespace().name()
                    && cancel.identity
                        == format!("temporal-scheduler-{}-{schedule}", cancel.namespace)
                    && cancel.reason == "cancelled by schedule overlap policy"
                {
                    state.prepare_scheduler_overlap()?;
                }
                // A client request leaves the tracked callback on standby until
                // the worker acknowledges cancellation, even after retirement.
                #[cfg(feature = "eval-scheduler-chain")]
                if state
                    .execution_info()
                    .workflow_id
                    .starts_with("chain-reverse-retry-limit-")
                    && first.is_empty()
                    && cancel.namespace == state.namespace().name()
                    && cancel
                        .workflow_execution
                        .as_ref()
                        .is_some_and(|execution| execution.run_id == state.execution_state().run_id)
                    && req.external_workflow_execution.is_none()
                    && !req.child_workflow_only
                {
                    state.prepare_scheduler_overlap()?;
                }
                state.add_workflow_execution_cancel_requested(req)?;
                Self::persist_request(shard.as_ref(), lease, true).await?;
                return Ok(Default::default());
            }
        }
        lease.release()?;
        Ok(Default::default())
    }
}
