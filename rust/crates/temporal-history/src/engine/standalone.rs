use super::*;
use crate::workflow::mutable_state::standalone::archetype;
use temporal_chasm::component_ref::ComponentRef;
use temporal_persistence::{
    PersistenceError,
    types::{CreateWorkflowMode, WorkflowKeyRequest},
};
use temporal_proto::temporal::api::workflowservice::v1 as wf;
use temporal_proto::temporal::server::api::token::v1::Task;

impl WorkflowApi {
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
            if !state.standalone_retry_due(task.visibility_time)? {
                lease.release()?;
                return Ok(None);
            }
        }
        let request = state.standalone_dispatch(&chasm.info)?;
        lease.release()?;
        Ok(request)
    }

    /// Apply eventless eager state only along a verified transition history.
    pub async fn apply_standalone_snapshot(
        &self,
        source: &str,
        sync:temporal_proto::temporal::server::api::replication::v1::SyncVersionedTransitionTaskAttributes,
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
                use temporal_chasm::transition_history::check_staleness;
                let state = lease.state().expect("loaded");
                let history = &state.execution_info().transition_history;
                if check_staleness(history, &transition).is_ok() {
                    tracing::info!(run_id = %key.run_id, incoming = transition.transition_count, current = history.last().map(|t|t.transition_count), "ignored covered standalone transition");
                    lease.release()?;
                    return pointer.release();
                }
                let base =
                    incremental.ok_or(Error::NotPorted("standalone snapshot replacement"))?;
                // Promotion can precede the previous owner's last mutation. Accept
                // only a direct successor of the untouched former-owner tip.
                let current_owner = ns.active_cluster_name() == source
                    && ns.failover_version() == transition.namespace_failover_version;
                let delayed = ns.active_cluster_name() == local
                    && ns.failover_version() > transition.namespace_failover_version
                    // Go records the new version on promotion. Registration may
                    // leave no entry for the initial owner, proven by the base.
                    && !ns.replication_config().failover_history.iter().any(|entry| {
                        entry.failover_version > base.namespace_failover_version
                            && entry.failover_version < ns.failover_version()
                    })
                    && history.last() == Some(&base)
                    && base.namespace_failover_version == transition.namespace_failover_version
                    && base.transition_count.checked_add(1) == Some(transition.transition_count);
                if !(current_owner || delayed)
                    || check_staleness(history, &base).is_err()
                    || history
                        .iter()
                        .any(|t| check_staleness(&info.transition_history, t).is_err())
                    || !state.is_running()
                {
                    return Err(Error::NotPorted("standalone mutation gap or fork"));
                }
                state.import_standalone(snapshot, true)?;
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
            Ok(_) => return Err(Error::NotPorted("standalone current run conflict")),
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
        state.import_standalone(snapshot, false)?;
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

    pub(crate) async fn start_standalone(
        &self,
        namespace: &str,
        start: wf::StartActivityExecutionRequest,
    ) -> Result<wf::StartActivityExecutionResponse> {
        let shard = self.shard()?;
        let ns = Self::active_namespace(&shard, namespace).await?;
        let id = start.activity_id.as_str();
        if id.is_empty()
            || start.request_id.is_empty()
            || start.activity_type.is_none()
            || start.task_queue.is_none()
        {
            return Err(Error::invalid_argument(
                "missing standalone activity start fields",
            ));
        }
        if !start.completion_callbacks.is_empty()
            || !start.links.is_empty()
            || start
                .start_delay
                .is_some_and(|d| d.seconds != 0 || d.nanos != 0)
            || (!start.request_eager_execution
                && start
                    .heartbeat_timeout
                    .is_some_and(|d| d.seconds != 0 || d.nanos != 0)
                && !start
                    .retry_policy
                    .as_ref()
                    .is_some_and(|policy| policy.maximum_attempts == 1))
        {
            return Err(Error::NotPorted(
                "standalone activity requires immediate dispatch without callbacks, links or non-eager retryable heartbeat timers",
            ));
        }
        let pointer = self
            .cache
            .acquire(
                WorkflowKey::new(namespace, id, ""),
                archetype(),
                Priority::High,
            )
            .await?;
        match shard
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
                let same = lease
                    .state()
                    .expect("loaded")
                    .execution_state()
                    .create_request_id
                    == start.request_id;
                lease.release()?;
                pointer.release()?;
                if !same {
                    return Err(Error::NotPorted("standalone activity ID conflict policy"));
                }
                return Ok(wf::StartActivityExecutionResponse {
                    run_id: current.run_id,
                    started: false,
                    ..Default::default()
                });
            }
            Err(Error::Persistence(PersistenceError::NotFound(_))) => (),
            Err(err) => return Err(err),
        }
        let run_id = uuid::Uuid::new_v4().to_string();
        let mut state = MutableState::new(
            shard.clone(),
            (self.settings)(namespace),
            ns,
            id,
            &run_id,
            shard.now(),
        );
        let task = state.create_standalone(start)?;
        let mut lease = self
            .cache
            .acquire(state.workflow_key(), archetype(), Priority::High)
            .await?;
        lease.install(state)?;
        let write = Write::Create {
            mode: CreateWorkflowMode::BrandNew,
            previous_run_id: String::new(),
            previous_last_write_version: 0,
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
            ..Default::default()
        })
    }

    pub(crate) async fn describe_standalone(
        &self,
        namespace: &str,
        query: wf::DescribeActivityExecutionRequest,
    ) -> Result<wf::DescribeActivityExecutionResponse> {
        let shard = self.shard()?;
        let key = WorkflowKey::new(namespace, &query.activity_id, &query.run_id);
        let mut lease = self.any_run(&shard, &key, archetype()).await?;
        let mut info = lease
            .state()
            .expect("loaded")
            .standalone_info(query.include_heartbeat_details)?;
        if !query.include_last_failure {
            info.last_failure = None;
        }
        let outcome = if query.include_outcome {
            lease.state().expect("loaded").standalone_outcome()?
        } else {
            None
        };
        lease.release()?;
        Ok(wf::DescribeActivityExecutionResponse {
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
    ) -> Result<bool> {
        let shard = self.shard()?;
        let key = WorkflowKey::new(&token.namespace_id, &token.activity_id, &token.run_id);
        let mut lease = self.any_run(&shard, &key, archetype()).await?;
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
        use crate::workflow::mutable_state::standalone::WriteResult;
        let result = state.apply_standalone(&token, update)?;
        if matches!(result, WriteResult::Duplicate) {
            lease.release()?;
            return Ok(false);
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
        Ok(matches!(result, WriteResult::CancelRequested))
    }
}
