use super::*;
use crate::workflow::mutable_state::standalone::{Import, WriteResult, archetype};
use temporal_chasm::component_ref::ComponentRef;
use temporal_common::error::ErrorKind;
use temporal_persistence::{
    PersistenceError,
    types::{CreateWorkflowMode, WorkflowKeyRequest},
};
use temporal_proto::temporal::api::common::v1::{Link, link};
use temporal_proto::temporal::api::enums::v1::{ActivityIdConflictPolicy, ActivityIdReusePolicy};
use temporal_proto::temporal::api::errordetails::v1::ActivityExecutionAlreadyStartedFailure;
use temporal_proto::temporal::api::workflowservice::v1 as wf;
use temporal_proto::temporal::server::api::enums::v1::WorkflowExecutionState;
use temporal_proto::temporal::server::api::token::v1::Task;
use temporal_proto::temporal::server::api::{
    adminservice::v1::SyncWorkflowStateRequest, persistence::v1::VersionedTransition,
    replication::v1 as rep,
};

impl WorkflowApi {
    pub(crate) async fn poll_standalone(
        &self,
        namespace: &str,
        query: wf::PollActivityExecutionRequest,
        deadline: Option<crate::time::Time>,
    ) -> Result<wf::PollActivityExecutionResponse> {
        use temporal_dynamicconfig::keys::activity::{LONG_POLL_BUFFER, LONG_POLL_TIMEOUT};

        let timeout = LONG_POLL_TIMEOUT.get(&self.dynamic).value(&query.namespace);
        let buffer = LONG_POLL_BUFFER.get(&self.dynamic).value(&query.namespace);
        let budget = deadline.map_or(timeout, |end| {
            timeout.min(crate::time::sub(end, chrono::Utc::now()) - buffer)
        });
        if budget.to_std().is_zero() {
            return Ok(Default::default());
        }
        let shard = self.shard()?;
        let mut key = WorkflowKey::new(namespace, &query.activity_id, &query.run_id);
        let wait = async {
            loop {
                let mut lease = self.any_run(&shard, &key, archetype()).await?;
                let state = lease.state().expect("loaded");
                if !state.is_running() {
                    let response = state.standalone_poll_response()?;
                    lease.release()?;
                    return Ok(response);
                }
                key = state.workflow_key();
                let mut watch = self.cache.notifier.watch(key.clone());
                lease.release()?;
                watch.next().await;
            }
        };
        tokio::time::timeout(budget.to_std(), wait)
            .await
            .unwrap_or_else(|_| Ok(Default::default()))
    }

    pub(super) async fn standalone_lease(&self, data: &[u8]) -> Result<Lease> {
        let reference = ComponentRef::deserialize(data)?;
        Self::active_namespace(&self.shard()?, &reference.key.namespace_id).await?;
        self.load_standalone(&reference).await
    }

    async fn load_standalone(&self, reference: &ComponentRef) -> Result<Lease> {
        let shard = self.shard()?;
        let key = &reference.key;
        validate_namespace(&key.namespace_id)?;
        let workflow = WorkflowKey::new(&key.namespace_id, &key.business_id, &key.run_id);
        use temporal_chasm::transition_history::{StalenessError, check_staleness};
        let mut lease = self.any_run(&shard, &workflow, archetype()).await?;
        // Like Go getExecutionLeaseInShard, resolve execution consistency before
        // looking up the child. Only a potentially stale cache warrants a reload.
        if let Some(transition) = &reference.execution_last_update {
            let check = |lease: &mut Lease| {
                let state = lease.state().expect("loaded");
                check_staleness(&state.execution_info().transition_history, transition)
            };
            let mut result = check(&mut lease);
            if matches!(result, Err(StalenessError::StaleState(_))) {
                lease.clear();
                lease = lease
                    .load_ready(self.shard()?, (self.settings)(&reference.key.namespace_id))
                    .await?;
                result = check(&mut lease);
            }
            if let Err(error) = result {
                lease.release()?;
                return Err(match error {
                    StalenessError::StaleState(_) => {
                        Error::unavailable("stale state, please retry")
                    }
                    StalenessError::StaleReference(_) => Error::not_found(format!(
                        "activity not found for ID: {}",
                        reference.key.business_id
                    )),
                    StalenessError::EmptyHistory => Error::internal(error.to_string()),
                });
            }
        }
        Ok(lease)
    }

    pub(super) async fn standalone_validity(&self, data: &[u8], stamp: i32) -> Result<bool> {
        let reference = ComponentRef::deserialize(data)?;
        let mut lease = self.load_standalone(&reference).await?;
        let result = lease
            .state()
            .expect("loaded")
            .validate_activity_reference(&reference, stamp);
        lease.release()?;
        result
    }

    pub fn is_standalone_dispatch(task: &crate::tasks::Task) -> bool {
        matches!(&task.kind, crate::tasks::TaskKind::Chasm(chasm)
            if chasm.info.archetype_id == archetype() && chasm.info.path.is_empty()
                && chasm.info.type_id == temporal_chasm::type_id::generate_type_id("activity.dispatch"))
    }

    pub async fn prepare_standalone_dispatch(
        &self,
        task: &crate::tasks::Task,
    ) -> Result<
        Option<temporal_proto::temporal::server::api::matchingservice::v1::AddActivityTaskRequest>,
    > {
        let crate::tasks::TaskKind::Chasm(chasm) = &task.kind else {
            return Err(Error::internal("expected activity dispatch"));
        };
        let shard = self.shard()?;
        let ns = Self::active_namespace(&shard, &task.workflow_key.namespace_id).await?;
        let mut lease = self
            .any_run(&shard, &task.workflow_key, archetype())
            .await?;
        let state = lease.state().expect("loaded");
        // A scheduled dispatch is a side effect. Replaying it must preserve
        // the queued component reference and the original retry deadline.
        if chasm.category == crate::tasks::Category::TIMER {
            if state.last_write_version()? > ns.failover_version() {
                return Err(Error::unavailable(
                    "standalone timer ahead of namespace ownership",
                ));
            }
            if !state.standalone_dispatch_due(task.visibility_time)? {
                lease.release()?;
                return Ok(None);
            }
        }
        let request = state.standalone_dispatch(&chasm.info)?;
        lease.release()?;
        Ok(request)
    }

    /// Go may send a verification task after losing a stream even when the
    /// original mutation never arrived. Never hold the run lease across RPC.
    /// Return the remote repair failure separately so the stream never
    /// dead-letters local validation, ownership or persistence failures.
    pub async fn verify_standalone_transition(
        &self,
        source: &str,
        remote: &dyn temporal_client::AdminClient,
        target_cluster_id: i32,
        verify: rep::VerifyVersionedTransitionTaskAttributes,
        expected: VersionedTransition,
    ) -> Result<Option<tonic::Status>> {
        if verify.archetype_id != archetype()
            || verify.workflow_id.is_empty()
            || verify.run_id.is_empty()
            || !verify.new_run_id.is_empty()
            || !verify.event_version_history.is_empty()
            || verify.next_event_id != EMPTY_EVENT_ID
            || expected.transition_count <= 0
        {
            return Err(Error::NotPorted("non-eventless activity verification"));
        }
        let key = WorkflowKey::new(verify.namespace_id, verify.workflow_id, verify.run_id);
        self.repair_standalone(source, remote, target_cluster_id, key, expected)
            .await
    }

    async fn repair_standalone(
        &self,
        source: &str,
        remote: &dyn temporal_client::AdminClient,
        target_cluster_id: i32,
        key: WorkflowKey,
        expected: VersionedTransition,
    ) -> Result<Option<tonic::Status>> {
        use temporal_chasm::transition_history::{StalenessError, check_staleness};
        let shard = self.shard()?;
        let ns = shard.services().namespaces.by_id(&key.namespace_id).await?;
        let local = shard.current_cluster_name();
        if !ns.is_global()
            || source == local
            || !ns.cluster_names().iter().any(|n| n == source)
            || !ns.cluster_names().iter().any(|n| n == &local)
            || shard.cluster_name_for_failover_version(true, expected.namespace_failover_version)
                != source
        {
            return Err(Error::unavailable("invalid activity verification source"));
        }
        let base = match self.any_run(&shard, &key, archetype()).await {
            Ok(mut lease) => {
                let history = &lease
                    .state()
                    .expect("loaded")
                    .execution_info()
                    .transition_history;
                match check_staleness(history, &expected) {
                    Ok(()) => {
                        tracing::info!(run_id=%key.run_id, count=expected.transition_count,"verified covered standalone transition");
                        lease.release()?;
                        return Ok(None);
                    }
                    Err(StalenessError::StaleState(_)) => (),
                    Err(_) => {
                        return Err(Error::unavailable(
                            "incompatible activity verification history",
                        ));
                    }
                }
                let base = history.last().copied();
                lease.release()?;
                base
            }
            // Go verification requests full state when even the first frame was lost.
            // Creation still checks ownership, current run and the complete eager tree.
            Err(Error::Persistence(PersistenceError::NotFound(_))) => None,
            Err(err) => return Err(err),
        };
        let request = SyncWorkflowStateRequest {
            namespace_id: key.namespace_id.clone(),
            execution: Some(WorkflowExecution {
                workflow_id: key.workflow_id.clone(),
                run_id: key.run_id.clone(),
            }),
            versioned_transition: base,
            version_histories: None,
            target_cluster_id,
            archetype_id: archetype(),
        };
        let artifact = match remote
            .sync_workflow_state(tonic::Request::new(request))
            .await
        {
            Ok(reply) => reply.into_inner().versioned_transition_artifact,
            Err(status) => return Ok(Some(status)),
        };
        let sync = rep::SyncVersionedTransitionTaskAttributes {
            namespace_id: key.namespace_id.clone(),
            workflow_id: key.workflow_id.clone(),
            run_id: key.run_id.clone(),
            archetype_id: archetype(),
            versioned_transition_artifact: artifact,
        };
        Box::pin(self.apply_standalone_snapshot(source, sync, None)).await?;
        let mut lease = self.any_run(&shard, &key, archetype()).await?;
        check_staleness(
            &lease
                .state()
                .expect("loaded")
                .execution_info()
                .transition_history,
            &expected,
        )
        .map_err(|_| Error::unavailable("activity repair did not cover verification"))?;
        tracing::info!(run_id=%key.run_id, count=expected.transition_count,"repaired standalone transition");
        lease.release()?;
        Ok(None)
    }

    /// Apply eventless eager state only along a verified transition history.
    pub async fn apply_standalone_snapshot(
        &self,
        source: &str,
        sync: rep::SyncVersionedTransitionTaskAttributes,
        repair: Option<(&dyn temporal_client::AdminClient, i32)>,
    ) -> Result<()> {
        use temporal_proto::temporal::server::api::replication::v1::versioned_transition_artifact::StateAttributes;
        if sync.archetype_id != archetype() {
            return Err(Error::NotPorted("non-activity versioned replication"));
        }
        let artifact = sync
            .versioned_transition_artifact
            .ok_or_else(|| Error::invalid_argument("missing standalone artifact"))?;
        if !artifact.event_batches.is_empty() || artifact.new_run_info.is_some() {
            return Err(Error::NotPorted(
                "standalone snapshot with events or successor",
            ));
        }
        let mut incremental = None;
        let snapshot = match artifact.state_attributes {
            Some(StateAttributes::SyncWorkflowStateSnapshotAttributes(snapshot)) => snapshot
                .state
                .ok_or_else(|| Error::invalid_argument("missing standalone snapshot"))?,
            // Go's first sync can encode the entire tree as a delta from zero.
            Some(StateAttributes::SyncWorkflowStateMutationAttributes(delta)) => {
                let base = delta
                    .exclusive_start_versioned_transition
                    .filter(|v| {
                        v.transition_count >= 0
                            && (v.transition_count == 0) == artifact.is_first_sync
                    })
                    .ok_or_else(|| Error::invalid_argument("invalid standalone mutation base"))?;
                if base.transition_count > 0 {
                    incremental = Some(base);
                }
                let m = delta
                    .state_mutation
                    .ok_or_else(|| Error::invalid_argument("missing standalone mutation"))?;
                let mut info = m
                    .execution_info
                    .ok_or_else(|| Error::invalid_argument("missing standalone info"))?;
                if temporal_chasm::transition_history::check_staleness(
                    &info.transition_history,
                    &base,
                )
                .is_err()
                    || info
                        .transition_history
                        .last()
                        .is_none_or(|t| t.transition_count <= base.transition_count)
                    || !m.updated_sub_state_machines.is_empty()
                    || !m.updated_update_infos.is_empty()
                    || m.sub_state_machine_tombstone_batches
                        .iter()
                        .any(|b| !b.state_machine_tombstones.is_empty())
                {
                    return Err(Error::NotPorted("complex standalone mutation"));
                }
                info.sub_state_machine_tombstone_batches = m.sub_state_machine_tombstone_batches;
                temporal_proto::temporal::server::api::persistence::v1::WorkflowMutableState {
                    execution_info: Some(info),
                    execution_state: m.execution_state,
                    next_event_id: crate::constants::FIRST_EVENT_ID,
                    chasm_nodes: m.updated_chasm_nodes,
                    activity_infos: m.updated_activity_infos,
                    timer_infos: m.updated_timer_infos,
                    child_execution_infos: m.updated_child_execution_infos,
                    request_cancel_infos: m.updated_request_cancel_infos,
                    signal_infos: m.updated_signal_infos,
                    signal_requested_ids: m.signal_requested_ids,
                    ..Default::default()
                }
            }
            _ => return Err(Error::NotPorted("standalone mutation")),
        };
        let key = WorkflowKey::new(sync.namespace_id, sync.workflow_id, sync.run_id);
        let info = snapshot
            .execution_info
            .as_ref()
            .ok_or_else(|| Error::invalid_argument("missing standalone execution info"))?;
        if key.workflow_id.is_empty()
            || uuid::Uuid::parse_str(&key.run_id).is_err()
            || info.namespace_id != key.namespace_id
            || info.workflow_id != key.workflow_id
            || snapshot
                .execution_state
                .as_ref()
                .is_none_or(|s| s.run_id != key.run_id)
        {
            return Err(Error::invalid_argument("invalid standalone snapshot key"));
        }
        let transition = info
            .transition_history
            .last()
            .copied()
            .ok_or_else(|| Error::invalid_argument("missing activity transition"))?;
        let shard = self.shard()?;
        let ns = shard.services().namespaces.by_id(&key.namespace_id).await?;
        let local = shard.current_cluster_name();
        if !ns.is_global()
            || source == local
            || !ns.cluster_names().iter().any(|n| n == source)
            || !ns.cluster_names().iter().any(|n| n == &local)
            || shard.cluster_name_for_failover_version(true, transition.namespace_failover_version)
                != source
        {
            return Err(Error::unavailable("invalid standalone replication source"));
        }
        let pointer = self
            .cache
            .acquire(
                WorkflowKey::new(&key.namespace_id, &key.workflow_id, ""),
                archetype(),
                Priority::High,
            )
            .await?;
        match shard
            .get_current_execution(WorkflowKeyRequest {
                namespace_id: key.namespace_id.clone(),
                workflow_id: key.workflow_id.clone(),
                run_id: String::new(),
                archetype_id: archetype(),
                shard_id: shard.shard_id(),
            })
            .await
        {
            Ok(current) if current.run_id == key.run_id => {
                let mut lease = self.any_run(&shard, &key, archetype()).await?;
                use temporal_chasm::transition_history::{StalenessError, check_staleness};
                let state = lease.state().expect("loaded");
                let history = &state.execution_info().transition_history;
                let relation = check_staleness(history, &transition);
                if relation.is_ok() {
                    tracing::info!(run_id = %key.run_id, incoming = transition.transition_count, current = history.last().map(|t|t.transition_count), "ignored covered standalone transition");
                    lease.release()?;
                    return pointer.release();
                }
                let local_tip = history
                    .last()
                    .ok_or_else(|| Error::unavailable("missing local activity history"))?;
                let newer_owner =
                    transition.namespace_failover_version > local_tip.namespace_failover_version;
                // Go backfills events on a losing branch. These activities have
                // no event batches, so an older owner's late write is a no-op.
                if matches!(relation, Err(StalenessError::StaleReference(_)))
                    && transition.namespace_failover_version < local_tip.namespace_failover_version
                    && transition.transition_count > 0
                {
                    tracing::info!(run_id=%key.run_id, incoming=?transition, current=?local_tip, "ignored losing activity branch");
                    lease.release()?;
                    return pointer.release();
                }
                let incoming = &info.transition_history;
                let fork = history
                    .iter()
                    .any(|t| check_staleness(incoming, t).is_err());
                let ordered = incoming[0].transition_count > 0
                    && incoming.windows(2).all(|pair| {
                        pair[0].transition_count < pair[1].transition_count
                            && pair[0].namespace_failover_version
                                < pair[1].namespace_failover_version
                    });
                // Only a complete snapshot from the promoted owner can erase
                // changes on a divergent suffix. Require a shared initial run.
                let replace_fork = fork
                    && incremental.is_none()
                    && newer_owner
                    && history[0].namespace_failover_version
                        == incoming[0].namespace_failover_version
                    && history[0].transition_count > 0
                    && ordered;
                // A closed run can switch to a competing close, never back to
                // running. Require the winner's outcome in the full snapshot.
                let replace_closed = replace_fork
                    && state.execution_state().state() == WorkflowExecutionState::Completed
                    && snapshot
                        .execution_state
                        .as_ref()
                        .is_some_and(|s| s.state() == WorkflowExecutionState::Completed)
                    && info.close_time.is_some()
                    && snapshot
                        .chasm_nodes
                        .get("Outcome")
                        .and_then(|node| node.metadata.as_ref())
                        .and_then(|meta| meta.last_update_versioned_transition)
                        == Some(transition);
                // Promotion may precede the previous owner’s last mutation. Only
                // accept the direct successor of the untouched former-owner tip.
                let current_owner = ns.active_cluster_name() == source
                    && ns.failover_version() == transition.namespace_failover_version;
                let delayed = ns.active_cluster_name() == local
                    && ns.failover_version() > transition.namespace_failover_version
                    && incremental == Some(*local_tip)
                    && local_tip.namespace_failover_version
                        == transition.namespace_failover_version
                    && local_tip.transition_count.checked_add(1)
                        == Some(transition.transition_count)
                    && !ns
                        .replication_config()
                        .failover_history
                        .iter()
                        .any(|entry| {
                            entry.failover_version > local_tip.namespace_failover_version
                                && entry.failover_version < ns.failover_version()
                        });
                if !(current_owner || delayed)
                    || incremental.is_some_and(|base| check_staleness(history, &base).is_err())
                    || (fork && !replace_fork)
                    || (!state.is_running() && !replace_closed)
                {
                    return Err(Error::NotPorted("standalone mutation gap or fork"));
                }
                if replace_fork {
                    tracing::info!(run_id=%key.run_id, incoming=?incoming, current=?history, "switching standalone activity branch");
                }
                let mode = if incremental.is_some() {
                    Import::Mutation
                } else if current_owner
                    && !fork
                    && ordered
                    && transition.transition_count > local_tip.transition_count
                {
                    // A fresh sender stream can send a full snapshot at retry
                    // backoff even when the receiver has the previous attempt.
                    Import::DescendantSnapshot
                } else {
                    Import::Replace
                };
                state.import_standalone(snapshot, mode)?;
                lease
                    .persist(
                        shard.as_ref(),
                        Write::Update(UpdateWorkflowMode::UpdateCurrent),
                        TransactionPolicy::Passive,
                        None,
                        WriteEffects::default(),
                    )
                    .await?
                    .release()?;
                return pointer.release();
            }
            Ok(current) => {
                let gap = Box::pin(self.resolve_activity_runs(
                    key,
                    current.run_id,
                    snapshot,
                    incremental,
                ))
                .await?;
                pointer.release()?;
                if let Some(key) = gap {
                    let (remote, cluster) = repair.ok_or_else(|| {
                        Error::unavailable("standalone repair still missing mutation base")
                    })?;
                    if let Some(status) =
                        Box::pin(self.repair_standalone(source, remote, cluster, key, transition))
                            .await?
                    {
                        return Err(Error::unavailable(status.to_string()));
                    }
                }
                return Ok(());
            }
            Err(Error::Persistence(PersistenceError::NotFound(_))) => (),
            Err(err) => return Err(err),
        }
        if incremental.is_some() {
            return Err(Error::NotPorted("standalone mutation without local base"));
        }
        if ns.active_cluster_name() != source
            || ns.failover_version() != transition.namespace_failover_version
        {
            return Err(Error::unavailable("standalone source is not current owner"));
        }
        let mut state = MutableState::new(
            shard.clone(),
            (self.settings)(&key.namespace_id),
            ns,
            &key.workflow_id,
            &key.run_id,
            shard.now(),
        );
        state.import_standalone(snapshot, Import::Create)?;
        let mut lease = self.cache.acquire(key, archetype(), Priority::High).await?;
        lease.install(state)?;
        let write = Write::Create {
            mode: CreateWorkflowMode::BrandNew,
            previous_run_id: String::new(),
            previous_last_write_version: 0,
            check_run_already_exists: true,
        };
        lease
            .persist(
                shard.as_ref(),
                write,
                TransactionPolicy::Passive,
                None,
                WriteEffects::default(),
            )
            .await?
            .release()?;
        pointer.release()
    }

    // Called with the current pointer locked. A completed ID may be reused by
    // the same owner. Go orders these runs by their last-running clocks.
    async fn resolve_activity_runs(
        &self,
        key: WorkflowKey,
        current_id: String,
        snapshot: temporal_proto::temporal::server::api::persistence::v1::WorkflowMutableState,
        base: Option<VersionedTransition>,
    ) -> Result<Option<WorkflowKey>> {
        use temporal_chasm::transition_history::{StalenessError, check_staleness};
        use temporal_proto::temporal::api::enums::v1::WorkflowExecutionStatus;
        let shard = self.shard()?;
        let ns = shard.services().namespaces.by_id(&key.namespace_id).await?;
        let current_key = WorkflowKey::new(&key.namespace_id, &key.workflow_id, current_id);
        let mut current = self.any_run(&shard, &current_key, archetype()).await?;
        let old = current.state().expect("loaded");
        let version = old.last_write_version()?;
        let info = snapshot.execution_info.as_ref().expect("validated");
        let history = &info.transition_history;
        let tip = *history.last().expect("validated");
        let incoming = tip.namespace_failover_version;
        let completed = old.execution_state().state() == WorkflowExecutionState::Completed;
        let same_owner = incoming == version;
        let prior_clock = old.execution_info().last_running_clock;
        let loses_tie = same_owner && info.last_running_clock <= prior_clock;
        let state = snapshot.execution_state.as_ref().expect("validated");
        // The owner may have closed the displaced run before starting the
        // current run. Apply its delayed close only to that existing replica.
        // A full snapshot has no mutation base. Require the same immediate
        // predecessor in storage as for the corresponding incremental close.
        let close_base = VersionedTransition {
            namespace_failover_version: version,
            transition_count: tip.transition_count.saturating_sub(1),
        };
        let success = state.status() == WorkflowExecutionStatus::Completed;
        let terminal = match (tip.transition_count, base) {
            (2, None) => success && old.is_running(),
            (2, Some(v)) if v == close_base => {
                (success && (old.is_running() || completed))
                    || (old.is_running() && state.status() == WorkflowExecutionStatus::Failed)
            }
            (3, Some(v)) if v == close_base => {
                old.is_running() && state.status() == WorkflowExecutionStatus::Failed
            }
            _ => false,
        };
        let late_close = loses_tie
            && info.last_running_clock < prior_clock
            && terminal
            && state.state() == WorkflowExecutionState::Completed
            && info.close_time.is_some()
            && snapshot
                .chasm_nodes
                .get("Outcome")
                .and_then(|node| node.metadata.as_ref())
                .and_then(|meta| meta.last_update_versioned_transition)
                == Some(tip);
        let initial = base.is_none()
            && tip.transition_count == 1
            && state.state() == WorkflowExecutionState::Running
            && (completed || old.is_running());
        if same_owner
            && (prior_clock <= 0
                || info.last_running_clock <= 0
                || incoming != ns.failover_version()
                || !(initial || late_close))
        {
            return Err(Error::NotPorted("unsupported activity clock conflict"));
        }
        if incoming > ns.failover_version() || tip.transition_count <= 0 {
            return Err(Error::NotPorted("ambiguous activity run precedence"));
        }
        if incoming < version || loses_tie {
            current.release()?;
            match self.any_run(&shard, &key, archetype()).await {
                Ok(mut existing) => {
                    let prior = existing.state().expect("loaded");
                    let local = &prior.execution_info().transition_history;
                    if check_staleness(local, &tip).is_ok() {
                        existing.release()?;
                        return Ok(None);
                    }
                    if late_close
                        && (local.last() != Some(&close_base)
                            || prior.execution_info().last_running_clock >= info.last_running_clock)
                    {
                        return Err(Error::NotPorted("invalid displaced activity close"));
                    }
                    if prior.execution_state().state() != WorkflowExecutionState::Zombie
                        || !matches!(
                            snapshot.execution_state.as_ref().map(|s| s.state()),
                            Some(
                                WorkflowExecutionState::Running | WorkflowExecutionState::Completed
                            )
                        )
                        || local.is_empty()
                        || local.iter().any(|v| check_staleness(history, v).is_err())
                    {
                        return Err(Error::NotPorted("unsupported noncurrent activity update"));
                    }
                    if let Some(base) = base {
                        match check_staleness(local, &base) {
                            Ok(()) => (),
                            Err(StalenessError::StaleState(_)) => {
                                existing.release()?;
                                return Ok(Some(key));
                            }
                            Err(err) => return Err(err.into()),
                        }
                    }
                    prior.import_standalone(
                        snapshot,
                        if base.is_some() {
                            Import::Mutation
                        } else {
                            Import::Replace
                        },
                    )?;
                    if late_close {
                        use temporal_proto::temporal::api::enums::v1::ActivityExecutionStatus;
                        let status = prior.standalone_info(false)?.status();
                        let expected = if success {
                            ActivityExecutionStatus::Completed
                        } else if tip.transition_count == 3 {
                            ActivityExecutionStatus::Canceled
                        } else if status == ActivityExecutionStatus::Terminated {
                            // Go records operator termination as a failed execution
                            // with a terminated activity and a typed failure.
                            use temporal_proto::temporal::api::{
                                activity::v1::activity_execution_outcome::Value,
                                failure::v1::failure::FailureInfo::TerminatedFailureInfo,
                            };
                            let outcome = prior.standalone_outcome()?.and_then(|o| o.value);
                            if !matches!(
                                outcome,
                                Some(Value::Failure(f))
                                    if matches!(f.failure_info, Some(TerminatedFailureInfo(_)))
                            ) {
                                return Err(Error::NotPorted("missing displaced termination"));
                            }
                            ActivityExecutionStatus::Terminated
                        } else {
                            ActivityExecutionStatus::Failed
                        };
                        if status != expected {
                            return Err(Error::NotPorted("unexpected displaced activity outcome"));
                        }
                    }
                    // The source still owned this run when it wrote the update.
                    // Suppress it locally until the conflict termination arrives.
                    if prior.is_running() {
                        prior.update_state_status(
                            WorkflowExecutionState::Zombie,
                            WorkflowExecutionStatus::Running,
                        )?;
                    }
                    existing
                        .persist(
                            shard.as_ref(),
                            Write::Update(UpdateWorkflowMode::BypassCurrent),
                            TransactionPolicy::Passive,
                            None,
                            WriteEffects::default(),
                        )
                        .await?
                        .release()?;
                    return Ok(None);
                }
                Err(Error::Persistence(PersistenceError::NotFound(_))) => (),
                Err(err) => return Err(err),
            }
            if base.is_some() || tip.transition_count != 1 {
                return Err(Error::NotPorted("missing noncurrent activity start"));
            }
            let mut state = MutableState::new(
                shard.clone(),
                (self.settings)(&key.namespace_id),
                ns,
                &key.workflow_id,
                &key.run_id,
                shard.now(),
            );
            state.import_standalone(snapshot, Import::Create)?;
            state.update_state_status(
                WorkflowExecutionState::Zombie,
                WorkflowExecutionStatus::Running,
            )?;
            let mut lease = self.cache.acquire(key, archetype(), Priority::High).await?;
            lease.install(state)?;
            let write = Write::Create {
                mode: CreateWorkflowMode::BypassCurrent,
                previous_run_id: String::new(),
                previous_last_write_version: 0,
                check_run_already_exists: true,
            };
            lease
                .persist(
                    shard.as_ref(),
                    write,
                    TransactionPolicy::Passive,
                    None,
                    WriteEffects::default(),
                )
                .await?
                .release()?;
            return Ok(None);
        }
        let prior_owner = shard.cluster_name_for_failover_version(true, version);
        if incoming != ns.failover_version()
            || base.is_some()
            || tip.transition_count != 1
            || (!completed && !old.is_running())
            || (!same_owner && prior_owner != shard.current_cluster_name())
        {
            return Err(Error::NotPorted("unsupported activity run replacement"));
        }
        let mut state = MutableState::new(
            shard.clone(),
            (self.settings)(&key.namespace_id),
            ns,
            &key.workflow_id,
            &key.run_id,
            shard.now(),
        );
        state.import_standalone(snapshot, Import::Create)?;
        let mut next = self.cache.acquire(key, archetype(), Priority::High).await?;
        next.install(state)?;
        if completed {
            let write = Write::Create {
                mode: CreateWorkflowMode::UpdateCurrent,
                previous_run_id: current_key.run_id,
                previous_last_write_version: version,
                check_run_already_exists: true,
            };
            next.persist(
                shard.as_ref(),
                write,
                TransactionPolicy::Passive,
                None,
                WriteEffects::default(),
            )
            .await?
            .release()?;
            current.release()?;
            return Ok(None);
        }
        // Only the owner can write a termination. If its close has not
        // arrived yet, keep the displaced replica for that later update.
        let policy = if same_owner {
            old.update_state_status(
                WorkflowExecutionState::Zombie,
                WorkflowExecutionStatus::Running,
            )?;
            TransactionPolicy::Passive
        } else {
            old.terminate_standalone_conflict(version)?;
            TransactionPolicy::Active
        };
        current
            .persist(
                shard.as_ref(),
                Write::ReplaceWithReplica(Box::new(next)),
                policy,
                None,
                WriteEffects::default(),
            )
            .await?
            .release()?;
        Ok(None)
    }

    pub(crate) async fn start_standalone(
        &self,
        namespace: &str,
        start: wf::StartActivityExecutionRequest,
    ) -> Result<wf::StartActivityExecutionResponse> {
        let shard = self.shard()?;
        let ns = Self::active_namespace(&shard, namespace).await?;
        let id = start.activity_id.as_str();
        let activity_link = |run_id: &str| Link {
            variant: Some(link::Variant::Activity(link::Activity {
                namespace: start.namespace.clone(),
                activity_id: id.to_owned(),
                run_id: run_id.to_owned(),
            })),
        };
        if id.is_empty()
            || start.request_id.is_empty()
            || start.activity_type.is_none()
            || start.task_queue.is_none()
        {
            return Err(Error::invalid_argument(
                "missing standalone activity start fields",
            ));
        }
        if !start.completion_callbacks.is_empty() || !start.links.is_empty() {
            return Err(Error::NotPorted("standalone activity callbacks or links"));
        }
        if start
            .start_delay
            .is_some_and(|d| d.seconds < 0 || !(0..1_000_000_000).contains(&d.nanos))
        {
            return Err(Error::invalid_argument("invalid StartDelay"));
        }
        let pointer = self
            .cache
            .acquire(
                WorkflowKey::new(namespace, id, ""),
                archetype(),
                Priority::High,
            )
            .await?;
        let previous = match shard
            .get_current_execution(WorkflowKeyRequest {
                namespace_id: namespace.into(),
                workflow_id: id.into(),
                run_id: String::new(),
                archetype_id: archetype(),
                shard_id: shard.shard_id(),
            })
            .await
        {
            Ok(current) => {
                let key = WorkflowKey::new(namespace, id, &current.run_id);
                let mut lease = self.any_run(&shard, &key, archetype()).await?;
                let state = lease.state().expect("loaded");
                // Attachments were excluded above. Reusing a running execution
                // returns its identity without creating another eager task.
                if state.execution_state().create_request_id == start.request_id
                    || (state.is_running()
                        && start.id_conflict_policy() == ActivityIdConflictPolicy::UseExisting)
                {
                    lease.release()?;
                    pointer.release()?;
                    return Ok(wf::StartActivityExecutionResponse {
                        link: Some(activity_link(&current.run_id)),
                        run_id: current.run_id,
                        started: false,
                        ..Default::default()
                    });
                }
                if (state.is_running()
                    && start.id_conflict_policy() == ActivityIdConflictPolicy::Fail)
                    || (state.execution_state().state() == WorkflowExecutionState::Completed
                        && start.id_reuse_policy() == ActivityIdReusePolicy::RejectDuplicate)
                {
                    let detail = ActivityExecutionAlreadyStartedFailure {
                        start_request_id: state.execution_state().create_request_id.clone(),
                        run_id: current.run_id,
                    };
                    lease.release()?;
                    pointer.release()?;
                    return Err(ServiceError::new(
                        ErrorKind::ActivityExecutionAlreadyStarted(detail),
                        "activity execution already started",
                    )
                    .into());
                }
                if state.execution_state().state() != WorkflowExecutionState::Completed
                    || start.id_reuse_policy() != ActivityIdReusePolicy::AllowDuplicate
                {
                    lease.release()?;
                    pointer.release()?;
                    return Err(Error::NotPorted("standalone activity ID conflict policy"));
                }
                let version = state.last_write_version()?;
                lease.release()?;
                Some((current.run_id, version))
            }
            Err(Error::Persistence(PersistenceError::NotFound(_))) => None,
            Err(err) => return Err(err),
        };
        let run_id = uuid::Uuid::new_v4().to_string();
        let mut state = MutableState::new(
            shard.clone(),
            (self.settings)(namespace),
            ns,
            id,
            &run_id,
            shard.now(),
        );
        let link = activity_link(&run_id);
        let task = state.create_standalone(start)?;
        let mut lease = self
            .cache
            .acquire(state.workflow_key(), archetype(), Priority::High)
            .await?;
        lease.install(state)?;
        let mode = if previous.is_some() {
            CreateWorkflowMode::UpdateCurrent
        } else {
            CreateWorkflowMode::BrandNew
        };
        let (previous_run_id, previous_last_write_version) = previous.unwrap_or_default();
        let write = Write::Create {
            mode,
            previous_run_id,
            previous_last_write_version,
            check_run_already_exists: false,
        };
        lease
            .persist(
                shard.as_ref(),
                write,
                TransactionPolicy::Active,
                None,
                WriteEffects::default(),
            )
            .await?
            .release()?;
        pointer.release()?;
        Ok(wf::StartActivityExecutionResponse {
            run_id,
            started: true,
            eager_activity_task: task,
            link: Some(link),
        })
    }

    // CHASM exposes the business ID even when the backing execution is gone.
    async fn activity_execution(
        &self,
        shard: &Arc<dyn ShardContext>,
        key: &WorkflowKey,
    ) -> Result<Lease> {
        self.any_run(shard, key, archetype()).await.map_err(|err| {
            if crate::workflow::event_loader::is_not_found(&err) {
                Error::not_found(format!("activity not found for ID: {}", key.workflow_id))
            } else {
                err
            }
        })
    }

    pub(crate) async fn describe_standalone(
        &self,
        namespace: &str,
        query: wf::DescribeActivityExecutionRequest,
        deadline: Option<crate::time::Time>,
    ) -> Result<wf::DescribeActivityExecutionResponse> {
        use temporal_dynamicconfig::keys;

        let shard = self.shard()?;
        let key = WorkflowKey::new(namespace, &query.activity_id, &query.run_id);
        let mut lease = if query.long_poll_token.is_empty() {
            self.activity_execution(&shard, &key).await?
        } else {
            let mut timeout = keys::activity::LONG_POLL_TIMEOUT
                .get(&self.dynamic)
                .value(&query.namespace)
                .to_std();
            if let Some(end) = deadline {
                let buffer = keys::activity::LONG_POLL_BUFFER
                    .get(&self.dynamic)
                    .value(&query.namespace)
                    .to_std();
                let remaining = crate::time::sub(end, chrono::Utc::now()).to_std();
                timeout = timeout.min(remaining.saturating_sub(buffer));
            }
            let submitted =
                temporal_chasm::component_ref::ComponentRef::deserialize(&query.long_poll_token)
                    .map_err(|_| Error::invalid_argument("invalid long poll token"))?;
            let wait = async {
                loop {
                    let mut lease = self.activity_execution(&shard, &key).await?;
                    let state = lease.state().expect("loaded");
                    let current = state.standalone_reference();
                    if submitted.key != current.key {
                        lease.release()?;
                        return Err(Error::invalid_argument(
                            "long poll token does not match execution",
                        ));
                    }
                    match temporal_chasm::transition_history::compare(
                        submitted.execution_last_update.as_ref(),
                        current.execution_last_update.as_ref(),
                    ) {
                        std::cmp::Ordering::Less => return Ok(lease),
                        std::cmp::Ordering::Greater => {
                            lease.release()?;
                            return Err(Error::unavailable(
                                "activity state behind long poll token",
                            ));
                        }
                        std::cmp::Ordering::Equal => {
                            let mut watch = self.cache.notifier.watch(state.workflow_key());
                            lease.release()?;
                            watch.next().await;
                        }
                    }
                }
            };
            match tokio::time::timeout(timeout, wait).await {
                Ok(result) => result?,
                Err(_) => return Ok(Default::default()),
            }
        };
        let state = lease.state().expect("loaded");
        let mut info = state.standalone_info(query.include_heartbeat_details)?;
        let long_poll_token = state.standalone_reference().serialize().into();
        if !query.include_last_failure {
            info.last_failure = None;
        }
        let outcome = if query.include_outcome {
            state.standalone_outcome()?
        } else {
            None
        };
        lease.release()?;
        Ok(wf::DescribeActivityExecutionResponse {
            run_id: info.run_id.clone(),
            long_poll_token,
            info: Some(info),
            outcome,
            ..Default::default()
        })
    }

    pub async fn process_standalone_timer(&self, task: &crate::tasks::Task) -> Result<()> {
        let shard = self.shard()?;
        let key = &task.workflow_key;
        let mut lease = self.any_run(&shard, key, archetype()).await?;
        let ns = Self::active_namespace(&shard, &key.namespace_id).await?;
        let state = lease.state().expect("loaded");
        if state.last_write_version()? > ns.failover_version() {
            return Err(Error::unavailable(
                "standalone timer ahead of namespace ownership",
            ));
        }
        if !state.expire_standalone(task.visibility_time)? {
            return lease.release();
        }
        lease
            .persist(
                shard.as_ref(),
                Write::Update(UpdateWorkflowMode::UpdateCurrent),
                TransactionPolicy::Active,
                None,
                WriteEffects::default(),
            )
            .await?
            .release()
    }

    pub(crate) async fn update_standalone(
        &self,
        token: Task,
        update: crate::workflow::mutable_state::standalone::Update,
    ) -> Result<WriteResult> {
        self.mutate_standalone(&token, |state| {
            let result = state.apply_standalone(&token, update)?;
            Ok((!matches!(result, WriteResult::Duplicate), result))
        })
        .await
    }

    pub(crate) async fn update_standalone_options(
        &self,
        token: Task,
        request: wf::UpdateActivityExecutionOptionsRequest,
    ) -> Result<wf::UpdateActivityExecutionOptionsResponse> {
        if !request.workflow_id.is_empty() {
            return Err(Error::NotPorted(
                "workflow-bound activity option forwarding",
            ));
        }
        self.mutate_standalone(&token, |state| {
            state.update_standalone_options(&request, |options| {
                let mask = request
                    .update_mask
                    .as_ref()
                    .ok_or_else(|| Error::invalid_argument("UpdateMask is not provided"))?;
                let fields = activity_options::Fields::new(mask);
                if fields.is_empty()
                    || fields.paths().any(|path| {
                        !matches!(
                            path,
                            "taskQueue.name"
                                | "heartbeatTimeout"
                                | "startToCloseTimeout"
                                | "priority"
                                | "priority.priorityKey"
                                | "priority.fairnessKey"
                                | "priority.fairnessWeight"
                        )
                    })
                {
                    return Err(Error::NotPorted("standalone timer or policy update"));
                }
                let changes = request
                    .activity_options
                    .as_ref()
                    .ok_or_else(|| Error::invalid_argument("ActivityOptions are not provided"))?;
                activity_options::merge(options, changes, &fields)
            })
        })
        .await
    }

    async fn mutate_standalone<T>(
        &self,
        token: &Task,
        apply: impl FnOnce(&mut MutableState) -> Result<(bool, T)>,
    ) -> Result<T> {
        let shard = self.shard()?;
        let key = WorkflowKey::new(&token.namespace_id, &token.activity_id, &token.run_id);
        let mut lease = self.activity_execution(&shard, &key).await?;
        let state = lease.state().expect("loaded");
        let ns = shard
            .services()
            .namespaces
            .by_id(&token.namespace_id)
            .await?;
        let version = state.last_write_version()?;
        let owner = if version > ns.failover_version() {
            shard.cluster_name_for_failover_version(ns.is_global(), version)
        } else {
            ns.active_cluster_name().to_owned()
        };
        let cluster = shard.current_cluster_name();
        if owner != cluster {
            lease.release()?;
            return Err(ServiceError::namespace_not_active(ns.name(), &cluster, &owner).into());
        }
        let (changed, result) = apply(state)?;
        if !changed {
            lease.release()?;
            return Ok(result);
        }
        lease
            .persist(
                shard.as_ref(),
                Write::Update(UpdateWorkflowMode::UpdateCurrent),
                TransactionPolicy::Active,
                None,
                WriteEffects::default(),
            )
            .await?
            .release()?;
        Ok(result)
    }
}
