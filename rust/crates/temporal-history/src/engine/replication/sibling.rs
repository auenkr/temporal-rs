//! Advance a parked reset without reapplying signals or synthesizing a close.
use super::*;
use temporal_proto::temporal::api::enums::v1::WorkflowExecutionStatus as Status;
use temporal_proto::temporal::api::history::v1::WorkflowTaskStartedEventAttributes;
use temporal_proto::temporal::server::api::workflow::v1::BaseExecutionInfo;

impl WorkflowApi {
    pub(super) async fn advance_sibling(
        &self,
        key: WorkflowKey,
        remote: &VersionHistory,
        base: &BaseExecutionInfo,
        batches: Vec<Vec<Stored<HistoryEvent>>>,
    ) -> Result<()> {
        let shard = self.shard()?;
        let lookup = WorkflowKeyRequest {
            shard_id: shard.shard_id(),
            namespace_id: key.namespace_id.clone(),
            workflow_id: key.workflow_id.clone(),
            run_id: String::new(),
            archetype_id: workflow_archetype_id(),
        };
        let current = shard.get_current_execution(lookup.clone()).await?.run_id;
        if current.is_empty() || current == key.run_id {
            return Err(Error::unavailable("suppressed reset changed current"));
        }
        let other = WorkflowKey {
            run_id: current.clone(),
            ..key.clone()
        };
        // A competing promotion can swap these roles. Lock in stable order,
        // then verify both the pointer and the incoming prefix again.
        let acquire = |id| {
            self.cache
                .acquire(id, workflow_archetype_id(), Priority::High)
        };
        let (mut incoming, mut incumbent) = if key < other {
            (acquire(key.clone()).await?, acquire(other).await?)
        } else {
            let old = acquire(other).await?;
            (acquire(key.clone()).await?, old)
        };
        let settings = (self.settings)(&key.namespace_id);
        if shard.get_current_execution(lookup).await?.run_id != current
            || !matches!(
                incoming.load(shard.clone(), settings.clone()).await?,
                Start::Ready
            )
            || !matches!(incumbent.load(shard.clone(), settings).await?, Start::Ready)
        {
            return Err(Error::unavailable(
                "reset selection changed during replication",
            ));
        }
        let target = incoming.state().expect("loaded");
        let old = incumbent.state().expect("loaded");
        let event = &batches[0][0];
        let started = WorkflowTaskStartedEventAttributes::of(event)?;
        let info = target.execution_info();
        let old_info = old.execution_info();
        let histories = info
            .version_histories
            .as_ref()
            .ok_or_else(|| Error::internal("missing reset history"))?;
        let branch = version_history::current(histories)?;
        let prefix = version_history::last_item(branch)?;
        let owner = target.namespace().active_cluster_name();
        let old_version = old.last_write_version()?;
        if target.execution_state().state() != State::Zombie
            || !old.is_running()
            || target.execution_state().status() != Status::Running
            || old.execution_state().status() != Status::Running
            || info.base_execution_info.as_ref() != Some(base)
            || old_info.base_execution_info.as_ref() != Some(base)
            || info.first_execution_run_id != old_info.first_execution_run_id
            || target.has_buffered_events()
            || old.has_buffered_events()
            || !info.transition_history.is_empty()
            || !old_info.transition_history.is_empty()
            || histories.histories.len() != 1
            || old_info
                .version_histories
                .as_ref()
                .is_none_or(|h| h.histories.len() != 1)
            || version_history::copy_until_lca(remote, &prefix)?.items != branch.items
            || event.task_id <= 0
            || event.event_id != target.next_event_id()
            || event.version < prefix.version
            || !target.has_pending_workflow_task()
            || target.has_started_workflow_task()
            || started.scheduled_event_id != info.workflow_task_scheduled_event_id
            || target.namespace().failover_version() != old.namespace().failover_version()
            || owner == shard.current_cluster_name()
            || old.namespace().active_cluster_name() != owner
            || [prefix.version, event.version, old_version]
                .into_iter()
                .any(|v| shard.cluster_name_for_failover_version(true, v) != owner)
            || event.version > target.namespace().failover_version()
            || (event.version < target.namespace().failover_version()
                && event.version >= old_version)
        {
            return Err(Error::NotPorted("unsafe suppressed reset advancement"));
        }
        let wins = (event.version, event.task_id) > (old_version, old_info.last_running_clock);
        target.apply_events(
            &uuid::Uuid::new_v4().to_string(),
            batches,
            NewRun::default(),
        )?;
        let policy = TransactionPolicy::Passive;
        if !wins {
            target.update_state_status(State::Zombie, Status::Running)?;
            incoming
                .persist(
                    shard.as_ref(),
                    Write::Update(UpdateWorkflowMode::BypassCurrent),
                    policy,
                    None,
                    WriteEffects::default(),
                )
                .await?
                .release()?;
            return incumbent.release();
        }
        target.update_state_status(State::Running, Status::Running)?;
        target
            .refresh_tasks(&super::super::updates::loader(shard.as_ref()), false)
            .await?;
        old.update_state_status(State::Zombie, Status::Running)?;
        let (snapshot, events) = target.close_transaction_as_snapshot(policy, None)?;
        let (mutation, previous) = old.close_transaction_as_mutation(policy, None)?;
        shard
            .conflict_resolve_workflow_execution(ConflictResolveWorkflowExecutionRequest {
                shard_id: shard.shard_id(),
                range_id: 0,
                archetype_id: workflow_archetype_id(),
                mode: ConflictResolveWorkflowMode::UpdateCurrent,
                reset_workflow_snapshot: snapshot,
                reset_workflow_events: events,
                new_workflow_snapshot: None,
                new_workflow_events: Vec::new(),
                current_workflow_mutation: Some(mutation),
                current_workflow_events: previous,
            })
            .await?;
        incumbent.notify();
        incoming.notify();
        Ok(())
    }
}
