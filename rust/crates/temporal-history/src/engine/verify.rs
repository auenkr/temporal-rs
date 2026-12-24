//! Checks of standby clusters that a parent or a child has what the other one needs, and the repair
//! of runs that lost their tasks (`refreshworkflow`).
use super::updates::loader;
use super::*;
use temporal_common::enums::GoEnum;
use temporal_common::error::ErrorKind;
use temporal_dynamicconfig::keys;
use temporal_persistence::version_history;
use temporal_proto::temporal::api::enums::v1::NamespaceState;
use temporal_proto::temporal::server::api::enums::v1::WorkflowExecutionState as State;

fn not_ready() -> Error {
    ServiceError::workflow_not_ready("Workflow state is not ready to handle the request.").into()
}

/// Whether the other cluster could have what is missing here.
fn is_behind(error: &Error) -> bool {
    matches!(error, Error::Service(error)
        if matches!(error.kind(), ErrorKind::NotFound(_) | ErrorKind::WorkflowNotReady))
}

/// Neither open nor hidden behind another run: nothing can wait for it.
fn is_over(state: &MutableState) -> bool {
    !state.is_running() && state.execution_state().state() != State::Zombie
}

/// `IsHistoryEventOnCurrentBranch`. `None` if no branch has the event.
fn on_current_branch(state: &MutableState, event_id: i64, version: i64) -> Result<Option<bool>> {
    if version == 0 {
        return Ok((event_id < state.next_event_id()).then_some(true));
    }
    let histories = state.execution_info().version_histories.as_ref();
    let histories = histories.ok_or_else(|| Error::internal("missing version histories"))?;
    let item = version_history::item(event_id, version);
    if version_history::find_first_index_with_item(histories, &item).is_err() {
        return Ok(None);
    }
    let current = version_history::current(histories)?;
    Ok(Some(version_history::contains_item(current, &item)))
}

fn verify_child(
    state: &MutableState,
    req: &api::VerifyChildExecutionCompletionRecordedRequest,
) -> Result<()> {
    if is_over(state) {
        return Ok(());
    }
    let id = req.parent_initiated_id;
    match on_current_branch(state, id, req.parent_initiated_version)? {
        None => return Err(not_ready()),
        // Another branch won, which does not know the child.
        Some(false) => return Ok(()),
        Some(true) => {}
    }
    let Some(pending) = state.pending().child(id) else {
        return Ok(());
    };
    let child = req.child_execution.as_ref().map_or("", |c| &c.workflow_id);
    if pending.started_event_id != EMPTY_EVENT_ID && pending.started_workflow_id != child {
        return Err(Error::not_found("Pending child execution not found."));
    }
    Err(not_ready())
}

impl WorkflowApi {
    pub async fn verify_first_workflow_task_scheduled(
        &self,
        req: api::VerifyFirstWorkflowTaskScheduledRequest,
    ) -> Result<api::VerifyFirstWorkflowTaskScheduledResponse> {
        validate_namespace(&req.namespace_id)?;
        let shard = self.shard()?;
        let key = key(req.namespace_id, req.workflow_execution)?;
        let verified = match self.located(&shard, key, req.clock).await {
            Ok(mut lease) => {
                let state = lease.state().expect("loaded");
                let is_scheduled = is_over(state) || state.had_or_has_workflow_task();
                lease.release()?;
                is_scheduled.then_some(()).ok_or_else(not_ready)
            }
            Err(error) => Err(error),
        };
        match verified {
            Err(error)
                if is_behind(&error)
                    && req.resend_child
                    && keys::ENABLE_CHILD_WORKFLOW_RESEND.get(&self.dynamic).get() =>
            {
                Err(Error::NotPorted("resend of a child from another cluster"))
            }
            verified => verified.map(|()| api::VerifyFirstWorkflowTaskScheduledResponse {}),
        }
    }

    pub async fn verify_child_execution_completion_recorded(
        &self,
        req: api::VerifyChildExecutionCompletionRecordedRequest,
    ) -> Result<api::VerifyChildExecutionCompletionRecordedResponse> {
        validate_namespace(&req.namespace_id)?;
        let shard = self.shard()?;
        let key = key(req.namespace_id.clone(), req.parent_execution.clone())?;
        let verified = match self.located(&shard, key, req.clock).await {
            Ok(mut lease) => {
                let verified = verify_child(lease.state().expect("loaded"), &req);
                lease.release()?;
                verified
            }
            Err(error) => Err(error),
        };
        match verified {
            Err(error) if is_behind(&error) && req.resend_parent => {
                Err(Error::NotPorted("resend of a parent from another cluster"))
            }
            verified => verified.map(|()| api::VerifyChildExecutionCompletionRecordedResponse {}),
        }
    }

    pub async fn refresh_workflow_tasks(
        &self,
        req: api::RefreshWorkflowTasksRequest,
    ) -> Result<api::RefreshWorkflowTasksResponse> {
        validate_namespace(&req.namespace_id)?;
        if req.archetype_id != 0 && req.archetype_id != workflow_archetype_id() {
            return Err(Error::NotPorted("task refresh of CHASM executions"));
        }
        let shard = self.shard()?;
        let request = req.request.unwrap_or_default();
        let minimum = request.min_namespace_config_version;
        if minimum != 0 {
            // Restore tasks are discarded while a shard still sees SoftDeleted.
            let ns = shard.services().namespaces.by_id(&req.namespace_id).await?;
            let version = ns.config_version();
            if version < minimum {
                return Err(ServiceError::unavailable(format!("namespace {} is at config version {version} on this host, below the required {minimum}", ns.name())).into());
            }
            if ns.state() != NamespaceState::Registered {
                return Err(ServiceError::failed_precondition(format!(
                    "namespace {} is in state {} at config version {version}",
                    ns.name(),
                    ns.state().go_name()
                ))
                .into());
            }
        }
        let key = key(req.namespace_id, request.execution)?;
        let mut lease = self.located(&shard, key, None).await?;
        let events = loader(shard.as_ref());
        let state = lease.state().expect("loaded");
        state.refresh_tasks(&events, false).await?;
        // The run may be closed, and another one may be the current run.
        lease
            .persist(
                shard.as_ref(),
                Write::Update(UpdateWorkflowMode::IgnoreCurrent),
                TransactionPolicy::Passive,
                None,
                WriteEffects::default(),
            )
            .await?
            .release()?;
        Ok(api::RefreshWorkflowTasksResponse {})
    }
}
