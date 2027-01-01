use super::*;
mod remote;
use crate::workflow::mutable_state::PartialRefresh;
use temporal_chasm::transition_history;
use temporal_common::error::ErrorKind;
use temporal_proto::temporal::server::api::errordetails::v1::{
    RetryReplicationFailure, SyncStateFailure,
};
use temporal_proto::temporal::server::api::persistence::v1::{
    VersionedTransition, WorkflowExecutionInfo,
};

fn transition_list(history: &[VersionedTransition]) -> String {
    let entries = history
        .iter()
        .map(|item| {
            let mut fields = Vec::new();
            if item.namespace_failover_version != 0 {
                fields.push(format!(
                    "namespace_failover_version:{}",
                    item.namespace_failover_version
                ));
            }
            if item.transition_count != 0 {
                fields.push(format!("transition_count:{}", item.transition_count));
            }
            fields.join(" ")
        })
        .collect::<Vec<_>>();
    format!("[{}]", entries.join(" "))
}

fn current(info: &WorkflowExecutionInfo) -> Result<&VersionHistory> {
    let histories = info
        .version_histories
        .as_ref()
        .ok_or_else(|| Error::internal("version histories index is out of range."))?;
    Ok(version_history::current(histories)?)
}

impl WorkflowApi {
    pub async fn replicate_workflow_state(
        &self,
        input: api::ReplicateWorkflowStateRequest,
    ) -> Result<api::ReplicateWorkflowStateResponse> {
        let snapshot = input
            .workflow_state
            .ok_or_else(|| Error::invalid_argument("Missing workflow state."))?;
        let info = snapshot
            .execution_info
            .as_ref()
            .ok_or_else(|| Error::invalid_argument("Missing workflow execution info."))?;
        let execution = snapshot
            .execution_state
            .as_ref()
            .ok_or_else(|| Error::invalid_argument("Missing workflow execution state."))?;
        if execution.state() != State::Completed {
            return Err(Error::internal(
                "Replicate non completed workflow state is not supported.",
            ));
        }
        let key = WorkflowKey::new(&info.namespace_id, &info.workflow_id, &execution.run_id);
        let shard = self.shard()?;
        let mut lease = self
            .cache
            .acquire_run(
                shard.as_ref(),
                key.clone(),
                workflow_archetype_id(),
                Priority::High,
            )
            .await?;
        match lease
            .load(shard.clone(), (self.settings)(&key.namespace_id))
            .await
        {
            Ok(Start::FlushBeforeUse) => {
                return Err(Error::NotPorted("replication during failover"));
            }
            Ok(_) => {}
            Err(error) if is_not_found(&error) => {
                let history = current(info)?;
                if info.transition_history.is_empty() {
                    version_history::last_item(history)?;
                }
                if !history.items.is_empty() {
                    temporal_persistence::manager::history_branch::parse_history_branch(
                        &history.branch_token,
                    )?;
                    self.replication_clients
                        .as_ref()
                        .ok_or(Error::NotPorted("workflow snapshot replication client"))?
                        .admin(&input.remote_cluster)?;
                }
                return self
                    .backfill_snapshot(
                        lease,
                        input.remote_cluster,
                        snapshot,
                        false,
                        input.is_force_replication,
                    )
                    .await;
            }
            Err(error) => return Err(error),
        }
        let state = lease.state().expect("loaded");
        let local = current(state.execution_info())?;
        let incoming = current(info)?;
        if info.transition_history.is_empty() {
            let last = version_history::last_item(local)?;
            if last != version_history::last_item(incoming)? {
                return Err(ServiceError::new(
                    ErrorKind::RetryReplication(RetryReplicationFailure {
                        namespace_id: key.namespace_id,
                        workflow_id: key.workflow_id,
                        run_id: key.run_id,
                        start_event_id: last.event_id,
                        start_event_version: last.version,
                        end_event_id: 0,
                        end_event_version: 0,
                    }),
                    "Failed to sync workflow state due to version history mismatch",
                )
                .into());
            }
            let stored = state.execution_info();
            if !stored.update_infos.is_empty()
                && state.execution_state().state() == State::Completed
                && (info.first_execution_run_id != stored.first_execution_run_id
                    || info.new_execution_run_id != stored.new_execution_run_id
                    || info.successor_run_id != stored.successor_run_id
                    || execution.status() != state.execution_state().status())
            {
                return Err(Error::invalid_argument("update replay ancestry mismatch"));
            }
            if state.execution_state().state() == State::Completed
                && (info.update_count != stored.update_count
                    || info.update_infos != stored.update_infos)
            {
                return Err(Error::invalid_argument("update replay mismatch"));
            }
            let children = state.pending().children().items();
            if state.execution_state().state() == State::Completed
                && (!children.is_empty() || !snapshot.child_execution_infos.is_empty())
                && (info.child_execution_count != state.execution_info().child_execution_count
                    || snapshot.child_execution_infos.len() != children.len()
                    || children
                        .iter()
                        .any(|(id, row)| snapshot.child_execution_infos.get(id) != Some(&**row)))
            {
                return Err(Error::invalid_argument("pending child replay mismatch"));
            }
            let timers = state.pending().timers().items();
            if state.execution_state().state() == State::Completed
                && (!timers.is_empty() || !snapshot.timer_infos.is_empty())
                && (info.user_timer_count != state.execution_info().user_timer_count
                    || snapshot.timer_infos.len() != timers.len()
                    || timers
                        .iter()
                        .any(|(id, row)| snapshot.timer_infos.get(id) != Some(&**row)))
            {
                return Err(Error::invalid_argument("pending timer replay mismatch"));
            }
            let activities = state.pending().activities().items();
            if state.execution_state().state() == State::Completed
                && (!activities.is_empty() || !snapshot.activity_infos.is_empty())
                && (info.activity_count != state.execution_info().activity_count
                    || snapshot.activity_infos.len() != activities.len()
                    || activities
                        .iter()
                        .any(|(id, row)| snapshot.activity_infos.get(id) != Some(&**row)))
            {
                return Err(Error::invalid_argument("pending activity replay mismatch"));
            }
            let signals = state.pending().signals().items();
            if state.execution_state().state() == State::Completed
                && (!signals.is_empty() || !snapshot.signal_infos.is_empty())
                && (signals.len() != snapshot.signal_infos.len()
                    || state.execution_info().signal_external_count != info.signal_external_count
                    || signals
                        .iter()
                        .any(|(id, signal)| snapshot.signal_infos.get(id) != Some(&**signal)))
            {
                return Err(Error::invalid_argument("outgoing signal replay mismatch"));
            }
            if !info.sub_state_machines_by_type.is_empty()
                && info.sub_state_machines_by_type
                    != state.execution_info().sub_state_machines_by_type
            {
                return Err(Error::NotPorted("legacy HSM synchronization"));
            }
            lease.release()?;
            return Ok(api::ReplicateWorkflowStateResponse {});
        }
        if local.items != incoming.items && state.execution_info().transition_history.is_empty() {
            return self
                .backfill_snapshot(lease, input.remote_cluster, snapshot, true, false)
                .await;
        }
        if local.items != incoming.items
            || snapshot.next_event_id != state.next_event_id()
            || state.execution_state().state() != State::Completed
        {
            return Err(Error::NotPorted(
                "workflow snapshot branch switch or event backfill",
            ));
        }
        let previous = state.execution_info().transition_history.last().copied();
        let previous_children = state.pending().children().items().keys().copied().collect();
        if let Some(reference) = previous {
            match transition_history::check_staleness(&info.transition_history, &reference) {
                Ok(()) => {}
                Err(transition_history::StalenessError::StaleState(_)) => {
                    let local = state.execution_info();
                    return Err(ServiceError::new(ErrorKind::SyncState(SyncStateFailure {
                        namespace_id: key.namespace_id,
                        workflow_id: key.workflow_id,
                        run_id: key.run_id,
                        archetype_id: workflow_archetype_id(),
                        versioned_transition: Some(reference),
                        version_histories: local.version_histories.clone(),
                    }), format!("apply snapshot encountered stale snapshot. local transition history: {}, source transition history: {}", transition_list(&local.transition_history), transition_list(&info.transition_history))).into());
                }
                Err(_) => return Err(Error::NotPorted("workflow snapshot transition conflict")),
            }
        }
        let events = super::super::updates::loader(shard.as_ref());
        state.apply_snapshot(snapshot)?;
        if let Some(mut since) = previous {
            since.transition_count = since.transition_count.saturating_add(1);
            state
                .refresh_some_tasks(
                    &events,
                    &PartialRefresh {
                        since,
                        previous_children,
                        skip_parent_verification: false,
                    },
                )
                .await?;
        } else {
            state.refresh_tasks(&events, false).await?;
        }
        Box::pin(lease.persist(
            shard.as_ref(),
            Write::Update(UpdateWorkflowMode::IgnoreCurrent),
            TransactionPolicy::Passive,
            None,
            WriteEffects::default(),
        ))
        .await?
        .release()?;
        Ok(api::ReplicateWorkflowStateResponse {})
    }
}
