//! Runs that are bound to one worker (sessions).
use super::*;
use temporal_common::error::ErrorKind;
use temporal_proto::temporal::api::enums::v1::TaskQueueKind;
use temporal_proto::temporal::api::session::v1::worker_session_options::Admission;
use temporal_proto::temporal::api::workflowservice::v1::PollWorkflowTaskQueueRequest;
use temporal_proto::temporal::server::api::enums::v1::WorkflowTaskType;
use temporal_worker_versioning::overrides::is_pinned;

fn obsolete(message: &str) -> Error {
    ServiceError::new(ErrorKind::ObsoleteMatchingTask, message).into()
}

/// The sticky queue of a worker with sessions, and whether it runs one workflow only.
pub(super) fn worker_queue(poll: &PollWorkflowTaskQueueRequest) -> Option<(&str, bool)> {
    let queue = match poll.session_options.as_ref()?.admission.as_ref()? {
        Admission::MultiSession(_) => (&*poll.worker_instance_key, false),
        Admission::SingleSession(session) => (&*session.stable_identity, true),
    };
    Some(queue)
}

/// Whether a worker may start a workflow task of the run, as far as sessions are concerned. Also
/// checked for a repeated request.
pub(super) fn check_worker(
    state: &MutableState,
    poll: &PollWorkflowTaskQueueRequest,
) -> Result<()> {
    let worker = worker_queue(poll);
    let exclusive = worker.filter(|(_, is_exclusive)| *is_exclusive);
    if state.has_exclusive_binding()
        && exclusive
            .is_none_or(|(queue, _)| queue.is_empty() || queue != state.session_worker_queue())
    {
        return Err(obsolete(
            "workflow is bound to another single-session destination",
        ));
    }
    let versioning = state.execution_info().versioning_info.as_ref();
    if exclusive.is_some()
        && versioning
            .and_then(|info| info.versioning_override.as_ref())
            .is_some_and(|versioning| !is_pinned(versioning))
    {
        return Err(ServiceError::failed_precondition(
            "a workflow with a versioning override that is not pinned cannot run on a \
             single-session worker",
        )
        .into());
    }
    if worker.is_none()
        && state.session_worker_queue().is_empty()
        && state.has_pending_session_activities()
    {
        return Err(ServiceError::failed_precondition(
            "session activities are waiting for a worker servicing sessions to bind the workflow",
        )
        .into());
    }
    Ok(())
}

/// Leaves the sticky queue if the worker polled another one.
pub(super) fn check_queue(
    state: &mut MutableState,
    poll: &PollWorkflowTaskQueueRequest,
) -> Result<()> {
    let polled = poll.task_queue.clone().unwrap_or_default();
    if !state.is_sticky_task_queue_set() {
        if polled.kind() == TaskQueueKind::Sticky {
            return Err(obsolete(
                "rejecting sticky poller because workflow has moved to normal queue",
            ));
        }
        return Ok(());
    }
    if state.current_task_queue().name == polled.name {
        return Ok(());
    }
    if !state.session_worker_queue().is_empty() {
        return Err(obsolete(
            "workflow task started off its bound worker's sticky queue",
        ));
    }
    state.clear_sticky_task_queue(StickyClearReason::StartedOffStickyQueue);
    Ok(())
}

/// Binds the run to the worker that just started a workflow task. Returns whether the binding
/// changed.
pub(super) fn bind(state: &mut MutableState, poll: &PollWorkflowTaskQueueRequest) -> Result<bool> {
    let Some((queue, true)) = worker_queue(poll) else {
        return state
            .update_worker_binding(poll.session_options.as_ref(), &poll.worker_instance_key);
    };
    let is_new = !state.has_exclusive_binding();
    if is_new {
        state.bind_exclusive_worker(queue);
    }
    Ok(is_new)
}

/// Whether the worker has no history of the run although the run has a sticky queue: it polled
/// another queue and got bound by that.
pub(super) fn has_no_cache(state: &MutableState, poll: &PollWorkflowTaskQueueRequest) -> bool {
    let polled = poll.task_queue.as_ref().map_or("", |queue| &*queue.name);
    let bound = state.session_worker_queue();
    !bound.is_empty() && bound != polled
}

impl WorkflowApi {
    /// Ends the binding to a worker that is gone. Session activities wait for a workflow task on
    /// another one.
    pub async fn unbind_session(
        &self,
        req: api::UnbindSessionRequest,
    ) -> Result<api::UnbindSessionResponse> {
        validate_namespace(&req.namespace_id)?;
        let shard = self.shard()?;
        let mut lease = self
            .running(&shard, key(req.namespace_id, req.execution)?, None)
            .await?;
        let state = lease.state().expect("loaded");
        super::child::require_active(state, shard.as_ref())?;
        if state.session_worker_queue() != req.worker_queue
            || !state.update_worker_binding(None, "")?
        {
            lease.release()?;
            return Ok(api::UnbindSessionResponse {});
        }
        if state.has_pending_session_activities()
            && !state.has_pending_workflow_task()
            && !state.is_paused()
        {
            state.add_workflow_task_scheduled(false, WorkflowTaskType::Normal)?;
        }
        super::activity::persist_active(lease, shard.as_ref())
            .await?
            .release()?;
        Ok(api::UnbindSessionResponse {})
    }

    /// For Matching's report that the worker of `worker_queue` is gone. A run that is gone too has
    /// no binding.
    pub async fn unbind_from_dead_worker(
        &self,
        namespace_id: &str,
        execution: Option<WorkflowExecution>,
        worker_queue: &str,
    ) -> Result<()> {
        let request = api::UnbindSessionRequest {
            namespace_id: namespace_id.to_owned(),
            execution,
            worker_queue: worker_queue.to_owned(),
        };
        match self.unbind_session(request).await {
            Err(error) if !crate::workflow::event_loader::is_not_found(&error) => Err(error),
            _ => Ok(()),
        }
    }
}
