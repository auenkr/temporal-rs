//! Passive reset replication. The active cluster has already emitted the failure,
//! reapplied inputs and scheduled the next task. Only rebuild the common prefix.
use super::*;
use crate::engine::reset::ReplayPrefix;
use crate::engine::updates::loader;
use temporal_proto::temporal::api::enums::v1::WorkflowTaskFailedCause;
use temporal_proto::temporal::api::history::v1::{
    WorkflowTaskFailedEventAttributes, WorkflowTaskStartedEventAttributes,
};
use temporal_proto::temporal::server::api::history::v1::VersionHistoryItem;
use temporal_proto::temporal::server::api::workflow::v1::BaseExecutionInfo;

fn ancestor(base: &BaseExecutionInfo) -> VersionHistoryItem {
    version_history::item(
        base.lowest_common_ancestor_event_id,
        base.lowest_common_ancestor_event_version,
    )
}

pub(super) fn validate(
    base: &BaseExecutionInfo,
    key: &WorkflowKey,
    remote: &VersionHistory,
    first: &HistoryEvent,
    second: Option<&HistoryEvent>,
) -> Result<()> {
    let last = ancestor(base);
    if uuid::Uuid::parse_str(&base.run_id).is_err()
        || base.run_id == key.run_id
        || last.event_id < 1
        || last.event_id >= first.event_id
        || !version_history::contains_item(remote, &last)
    {
        return Err(Error::invalid_argument("invalid replicated reset ancestor"));
    }
    if first.event_id != last.event_id + 1 {
        return Ok(());
    }
    // Go may publish the synthetic start and failure as separate history nodes.
    if first.event_type() == EventType::WorkflowTaskStarted {
        let start = WorkflowTaskStartedEventAttributes::of(first)?;
        if start.scheduled_event_id <= 0
            || start.scheduled_event_id > last.event_id
            || start.identity != "history-service"
        {
            return Err(Error::invalid_argument("invalid synthetic reset start"));
        }
        if let Some(failure) = second {
            validate_failure(base, key, failure)?;
        }
        return Ok(());
    }
    validate_failure(base, key, first)
}

pub(super) fn validate_failure(
    base: &BaseExecutionInfo,
    key: &WorkflowKey,
    failure: &HistoryEvent,
) -> Result<()> {
    let failed = WorkflowTaskFailedEventAttributes::of(failure)?;
    if failure.event_type() != EventType::WorkflowTaskFailed
        || failed.cause() != WorkflowTaskFailedCause::ResetWorkflow
        || failed.base_run_id != base.run_id
        || failed.new_run_id != key.run_id
        || failed.fork_event_version != base.lowest_common_ancestor_event_version
        || failed.started_event_id != failure.event_id - 1
    {
        return Err(Error::invalid_argument(
            "replicated reset failure does not match fork",
        ));
    }
    Ok(())
}

pub(super) enum Placement {
    Create(Write),
    Suppress(WorkflowKey),
}

impl WorkflowApi {
    // Go SuppressBy leaves a remote incumbent's history intact. Recheck the
    // clock under the incumbent lease before the current-row and record CAS.
    pub(super) async fn suppress_for_reset(
        &self,
        incumbent: WorkflowKey,
        incoming: MutableState,
    ) -> Result<()> {
        let shard = self.shard()?;
        let settings = (self.settings)(&incumbent.namespace_id);
        let mut lease = self
            .cache
            .acquire(incumbent, workflow_archetype_id(), Priority::High)
            .await?;
        if !matches!(lease.load(shard.clone(), settings).await?, Start::Ready) {
            return Err(Error::NotPorted("reset suppression during failover"));
        }
        let old = lease.state().expect("loaded");
        let version = old.last_write_version()?;
        let owner = shard.cluster_name_for_failover_version(true, version);
        if !old.is_running()
            || !incoming.is_running()
            || version != incoming.last_write_version()?
            || owner != incoming.namespace().active_cluster_name()
            || owner == shard.current_cluster_name()
            || old.has_buffered_events()
            || !old.execution_info().transition_history.is_empty()
            || old.execution_info().first_execution_run_id
                != incoming.execution_info().first_execution_run_id
            || old.execution_info().last_running_clock
                >= incoming.execution_info().last_running_clock
        {
            return Err(Error::NotPorted("unsafe replicated reset suppression"));
        }
        old.update_state_status(
            State::Zombie,
            temporal_proto::temporal::api::enums::v1::WorkflowExecutionStatus::Running,
        )?;
        // The passive two-run write checks the incumbent's record version and
        // current ID, and creates the fork in the same transaction.
        lease
            .persist(
                shard.as_ref(),
                Write::ContinueAsNew(Box::new(incoming)),
                TransactionPolicy::Passive,
                None,
                WriteEffects::default(),
            )
            .await?
            .release()
    }

    pub(super) async fn replicated_reset(
        &self,
        key: &WorkflowKey,
        remote: &VersionHistory,
        base: BaseExecutionInfo,
        first: &HistoryEvent,
        clock: (i64, i64),
        time: crate::time::Time,
    ) -> Result<(MutableState, Placement)> {
        let last = ancestor(&base);
        if first.event_id != last.event_id + 1 {
            return Err(backfill::retry(
                key,
                last.event_id,
                last.version,
                first,
                "Resend events due to missing mutable state",
            ));
        }
        let shard = self.shard()?;
        let namespace = shard.services().namespaces.by_id(&key.namespace_id).await?;
        let lookup = WorkflowKeyRequest {
            shard_id: shard.shard_id(),
            namespace_id: key.namespace_id.clone(),
            workflow_id: key.workflow_id.clone(),
            run_id: base.run_id.clone(),
            archetype_id: workflow_archetype_id(),
        };
        let missing = || backfill::retry(key, 0, 0, first, "Resend events due to reset workflow");
        let record = match shard.get_workflow_execution(lookup.clone()).await {
            Err(err) if is_not_found(&err) => return Err(missing()),
            result => result?,
        };
        let old = MutableState::from_record(
            shard.clone(),
            (self.settings)(&key.namespace_id),
            namespace.clone(),
            record.state,
            record.db_record_version,
        )?;
        if old.has_buffered_events() || !old.execution_info().transition_history.is_empty() {
            return Err(Error::NotPorted(
                "replicated reset needs an unbuffered event-based predecessor",
            ));
        }
        let histories = old
            .execution_info()
            .version_histories
            .as_ref()
            .ok_or_else(|| Error::internal("reset base missing version histories"))?;
        let prefix = version_history::copy_until_lca(remote, &last)?;
        let branch = histories
            .histories
            .iter()
            .find(|branch| {
                version_history::contains_item(branch, &last)
                    && version_history::copy_until_lca(branch, &last)
                        .is_ok_and(|local| local.items == prefix.items)
            })
            .ok_or_else(missing)?;
        let current = shard.get_current_execution(lookup.clone()).await?;
        let other;
        let incumbent = if current.run_id == base.run_id {
            &old
        } else {
            let record = shard
                .get_workflow_execution(WorkflowKeyRequest {
                    run_id: current.run_id.clone(),
                    ..lookup
                })
                .await?;
            other = MutableState::from_record(
                shard.clone(),
                (self.settings)(&key.namespace_id),
                namespace.clone(),
                record.state,
                record.db_record_version,
            )?;
            if other.execution_info().first_execution_run_id
                != old.execution_info().first_execution_run_id
                || !other.execution_info().transition_history.is_empty()
            {
                return Err(Error::NotPorted("reset across unrelated histories"));
            }
            &other
        };
        let version = if incumbent.is_running() {
            incumbent.last_write_version()?
        } else {
            incumbent.close_version()?
        };
        let wins = clock > (version, incumbent.execution_info().last_running_clock);
        if old.is_running() && (current.run_id != base.run_id || !wins) {
            return Err(Error::NotPorted("unrelated running reset base"));
        }
        if wins
            && incumbent.is_running()
            && (version != clock.0
                || incumbent.has_buffered_events()
                || shard.cluster_name_for_failover_version(true, version)
                    != namespace.active_cluster_name())
        {
            return Err(Error::NotPorted("reset needs current termination"));
        }
        let request_id = uuid::Uuid::new_v4().to_string();
        let mut rebuilt = self
            .replay(
                &shard,
                &namespace,
                ReplayPrefix {
                    workflow: key,
                    token: &branch.branch_token,
                    last,
                    request_id: &request_id,
                    time,
                },
            )
            .await?;
        rebuilt.restart_timeouts(&loader(shard.as_ref())).await?;
        rebuilt.set_base_run(base);
        if wins && incumbent.is_running() {
            return Ok((rebuilt, Placement::Suppress(incumbent.workflow_key())));
        }
        let write = Write::Create {
            mode: if wins {
                CreateWorkflowMode::UpdateCurrent
            } else {
                CreateWorkflowMode::BypassCurrent
            },
            previous_run_id: if wins { current.run_id } else { String::new() },
            previous_last_write_version: if wins { version } else { 0 },
            check_run_already_exists: true,
        };
        Ok((rebuilt, Placement::Create(write)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reset_suffix_must_identify_both_runs_and_the_exact_ancestor() {
        let key = WorkflowKey::new("ns", "workflow", uuid::Uuid::new_v4().to_string());
        let mut base = BaseExecutionInfo {
            run_id: uuid::Uuid::new_v4().to_string(),
            lowest_common_ancestor_event_id: 3,
            lowest_common_ancestor_event_version: 1,
        };
        let history = version_history::new_history(
            Vec::new(),
            vec![version_history::item(3, 1), version_history::item(5, 2)],
        );
        let failure = HistoryEvent {
            event_id: 4,
            event_type: EventType::WorkflowTaskFailed as i32,
            version: 2,
            attributes: Some(
                WorkflowTaskFailedEventAttributes {
                    started_event_id: 3,
                    cause: WorkflowTaskFailedCause::ResetWorkflow as i32,
                    base_run_id: base.run_id.clone(),
                    new_run_id: key.run_id.clone(),
                    fork_event_version: 1,
                    ..Default::default()
                }
                .into_attributes(),
            ),
            ..Default::default()
        };
        validate(&base, &key, &history, &failure, None).unwrap();
        let mut other = key.clone();
        other.run_id = uuid::Uuid::new_v4().to_string();
        assert!(validate(&base, &other, &history, &failure, None).is_err());
        base.lowest_common_ancestor_event_version = 2;
        assert!(validate(&base, &key, &history, &failure, None).is_err());
        base.lowest_common_ancestor_event_version = 1;
        base.lowest_common_ancestor_event_id = 2;
        let mut start = HistoryEvent {
            event_id: 3,
            event_type: EventType::WorkflowTaskStarted as i32,
            ..Default::default()
        };
        assert!(validate(&base, &key, &history, &start, None).is_err());
        start.attributes = Some(
            WorkflowTaskStartedEventAttributes {
                scheduled_event_id: 2,
                identity: "history-service".into(),
                ..Default::default()
            }
            .into_attributes(),
        );
        validate(&base, &key, &history, &start, None).unwrap();
        validate_failure(&base, &key, &failure).unwrap();
        assert!(validate_failure(&base, &other, &failure).is_err());
        validate(&base, &key, &history, &start, Some(&failure)).unwrap();
        base.run_id.clone_from(&key.run_id);
        assert!(validate(&base, &key, &history, &start, Some(&failure)).is_err());
    }
}
