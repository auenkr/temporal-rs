//! Applies the state of a run in another cluster (state-based replication), and changes of single
//! activities (`SyncActivity`). Nothing here adds events or creates tasks.

use std::cmp::Ordering;

use temporal_chasm::transition_history::compare;
use temporal_proto::temporal::server::api::enums::v1::WorkflowTaskType;
use temporal_proto::temporal::server::api::historyservice::v1::ActivitySyncInfo;
use temporal_proto::temporal::server::api::persistence::v1::state_machine_tombstone::StateMachineKey;
use temporal_proto::temporal::server::api::persistence::v1::{
    ActivityInfo, ResetChildInfo, StateMachineTombstoneBatch, UpdateInfo,
    WorkflowMutableState as StateSnapshot, WorkflowMutableStateMutation as StateMutation,
};
use temporal_proto::temporal::server::api::workflow::v1::BaseExecutionInfo;

use super::*;
use crate::constants::EMPTY_EVENT_ID;
use crate::workflow::activity::timer_task_status;
use crate::workflow::event_loader::EventLoader;
use crate::workflow::pending::SyncedItems;
use crate::workflow::timer_sequence::changed_timers;

impl MutableState {
    pub(crate) fn check_backfill_root(&self) -> Result<()> {
        if self.chasm_nodes.keys().any(|path| !path.is_empty()) {
            return Err(Error::NotPorted("backfill with CHASM children"));
        }
        self.check_chasm_write()
    }

    pub(crate) fn apply_rebuilt_snapshot(&mut self, snapshot: StateSnapshot) -> Result<()> {
        self.check_backfill_root()?;
        if snapshot.chasm_nodes.keys().any(|path| !path.is_empty()) {
            return Err(Error::NotPorted("backfill with CHASM children"));
        }
        if let Some(root) = snapshot.chasm_nodes.get("") {
            let metadata = root.metadata.clone().ok_or_else(incomplete)?;
            self.chasm_nodes.insert(
                String::new(),
                temporal_persistence::manager::execution::ChasmNode {
                    metadata: Stored::new(metadata),
                    data: root.data.clone().map(TryInto::try_into).transpose()?,
                },
            );
            self.new_chasm_root = None;
        }
        self.apply_snapshot(snapshot)
    }

    /// Applies what changed in the other cluster since the current transition of this state.
    pub fn apply_mutation(&mut self, mutation: StateMutation) -> Result<()> {
        self.check_chasm_write()?;
        if !mutation.updated_chasm_nodes.is_empty() {
            return Err(Error::NotPorted("a run with CHASM nodes"));
        }
        let info = mutation.execution_info.ok_or_else(incomplete)?;
        let state = mutation.execution_state.ok_or_else(incomplete)?;
        let size_before = self.execution_info.encoded_len() as i64;

        self.sync_signal_requests(mutation.signal_requested_ids, &info);
        self.apply_tombstones(mutation.sub_state_machine_tombstone_batches)?;
        self.sync_execution_info(info, false)?;
        self.sync_updates(mutation.updated_update_infos, false);
        self.replace_execution_state(state);
        let items = SyncedItems {
            activities: mutation.updated_activity_infos,
            timers: mutation.updated_timer_infos,
            children: mutation.updated_child_execution_infos,
            request_cancels: mutation.updated_request_cancel_infos,
            signals: mutation.updated_signal_infos,
        };
        self.sync_pending(items, false);
        self.sync_machine_nodes(mutation.updated_sub_state_machines)?;
        self.base_size += self.execution_info.encoded_len() as i64 - size_before;
        Ok(())
    }

    /// Replaces this state by that of the other cluster, except what is local to a cluster.
    pub fn apply_snapshot(&mut self, snapshot: StateSnapshot) -> Result<()> {
        self.check_chasm_write()?;
        if !snapshot.chasm_nodes.is_empty()
            && (snapshot.chasm_nodes.len() != 1
                || self.chasm_nodes.len() != 1
                || !self
                    .chasm_nodes
                    .get("")
                    .zip(snapshot.chasm_nodes.get(""))
                    .is_some_and(|(local, remote)| {
                        remote.metadata.as_ref() == Some(&*local.metadata)
                            && remote.data == local.data.clone().map(Into::into)
                    }))
        {
            return Err(Error::NotPorted("a run with CHASM nodes"));
        }
        let mut info = snapshot.execution_info.ok_or_else(incomplete)?;
        let state = snapshot.execution_state.ok_or_else(incomplete)?;
        let size_before = self.execution_info.encoded_len() as i64;

        self.sync_signal_requests(snapshot.signal_requested_ids, &info);
        let machines = std::mem::take(&mut info.sub_state_machines_by_type);
        let updates = std::mem::take(&mut info.update_infos);
        self.sync_execution_info(info, true)?;
        self.sync_updates(updates, true);
        self.sync_machines(machines)?;
        self.replace_execution_state(state);
        let items = SyncedItems {
            activities: snapshot.activity_infos,
            timers: snapshot.timer_infos,
            children: snapshot.child_execution_infos,
            request_cancels: snapshot.request_cancel_infos,
            signals: snapshot.signal_infos,
        };
        self.sync_pending(items, true);
        self.base_size += self.execution_info.encoded_len() as i64 - size_before;
        Ok(())
    }

    fn sync_signal_requests(&mut self, ids: Vec<String>, incoming: &WorkflowExecutionInfo) {
        let ours = &self
            .execution_info
            .signal_request_ids_last_update_versioned_transition;
        let theirs = &incoming.signal_request_ids_last_update_versioned_transition;
        if is_same(ours, theirs) {
            return;
        }
        let ids = BTreeSet::from_iter(ids);
        let current = self.pending.signal_requests().ids.clone();
        for id in current.difference(&ids) {
            self.pending.delete_signal_request(id);
        }
        for id in ids.difference(&current) {
            self.pending.add_signal_request(id);
        }
    }

    fn apply_tombstones(&mut self, batches: Vec<StateMachineTombstoneBatch>) -> Result<()> {
        let current = self.current_versioned_transition().copied();
        for batch in batches {
            if compare(batch.versioned_transition.as_ref(), current.as_ref()) != Ordering::Greater {
                continue;
            }
            for tombstone in &batch.state_machine_tombstones {
                self.apply_tombstone(tombstone.state_machine_key.as_ref())?;
            }
            let info = &mut *self.execution_info;
            info.sub_state_machine_tombstone_batches.push(batch);
        }
        self.limit_tombstones();
        Ok(())
    }

    /// Items that this cluster never saw are ignored.
    fn apply_tombstone(&mut self, key: Option<&StateMachineKey>) -> Result<()> {
        use StateMachineKey as Key;
        let pending = &mut self.pending;
        match key {
            Some(Key::ActivityScheduledEventId(id)) => {
                if pending.activity(*id).is_some() {
                    pending.delete_activity(*id);
                }
            }
            Some(Key::TimerId(id)) => {
                if pending.timer(id).is_some() {
                    pending.delete_timer(id);
                }
            }
            Some(Key::ChildExecutionInitiatedEventId(id)) => {
                if pending.child(*id).is_some() {
                    pending.delete_child(*id);
                }
            }
            Some(Key::RequestCancelInitiatedEventId(id)) => {
                if pending.request_cancels().items().contains_key(id) {
                    pending.delete_request_cancel(*id);
                }
            }
            Some(Key::SignalExternalInitiatedEventId(id)) => {
                if pending.signals().items().contains_key(id) {
                    pending.delete_signal(*id);
                }
            }
            Some(Key::StateMachinePath(path)) => self.delete_machine(path)?,
            // Runs with CHASM nodes are refused, so the item is unknown here.
            Some(Key::ChasmNodePath(_)) => {}
            // Go never writes a tombstone for an update and rejects one like an unknown type.
            Some(Key::UpdateId(_)) | None => {
                return Err(Error::internal("unknown tombstone type"));
            }
        }
        Ok(())
    }

    fn sync_execution_info(
        &mut self,
        incoming: WorkflowExecutionInfo,
        is_snapshot: bool,
    ) -> Result<()> {
        if incoming.time_skipping_info.is_some() {
            return Err(Error::NotPorted("a run with time skipping"));
        }
        let ours = &self
            .execution_info
            .workflow_task_last_update_versioned_transition;
        let theirs = &incoming.workflow_task_last_update_versioned_transition;
        let is_task_changed = !is_same(ours, theirs);
        if is_task_changed {
            self.set_workflow_task(&WorkflowTask::from_info(&incoming, None));
        }
        // A speculative task lives in the memory of the other cluster.
        if incoming.workflow_task_type() == WorkflowTaskType::Speculative {
            self.delete_workflow_task();
            self.remove_speculative_timeout_task();
            if !is_task_changed {
                self.workflow_task_updated = false;
            }
        }
        merge_execution_info(&mut self.execution_info, incoming, is_snapshot);
        self.clear_sticky_task_queue(StickyClearReason::StateRebuild);
        Ok(())
    }

    /// Like Go, counts the updates here although they are part of the execution info, whose growth
    /// is counted as a whole.
    fn sync_updates(&mut self, updates: BTreeMap<String, UpdateInfo>, is_snapshot: bool) {
        let size =
            |id: &str, update: &UpdateInfo| (prost::Message::encoded_len(update) + id.len()) as i64;
        let mut growth = 0;
        let current = &mut self.execution_info.update_infos;
        if is_snapshot {
            current.retain(|id, update| {
                let is_kept = updates.contains_key(id);
                if !is_kept {
                    growth -= size(id, update);
                }
                is_kept
            });
        }
        for (id, update) in updates {
            if let Some(existing) = current.get(&id) {
                let theirs = &update.last_update_versioned_transition;
                if is_same(&existing.last_update_versioned_transition, theirs) {
                    continue;
                }
                growth -= size(&id, existing);
            }
            growth += size(&id, &update);
            current.insert(id, update);
        }
        self.base_size += growth;
    }

    fn replace_execution_state(&mut self, state: WorkflowExecutionState) {
        let before = self.execution_state.encoded_len() as i64;
        *self.execution_state = state;
        self.base_size += self.execution_state.encoded_len() as i64 - before;
    }

    fn sync_pending(&mut self, items: SyncedItems, is_snapshot: bool) {
        let shard = &self.shard;
        let timer_status = |current: Option<&ActivityInfo>, incoming: &ActivityInfo| {
            let Some(current) = current else {
                return timer_task_status::NONE;
            };
            if !shard.is_version_from_same_cluster(current.version, incoming.version) {
                return timer_task_status::NONE;
            }
            let mut changed = changed_timers(current, incoming);
            // Heartbeats of the same attempt move the deadline. The timer task checks that itself.
            if (current.attempt, current.stamp) == (incoming.attempt, incoming.stamp) {
                changed &= !timer_task_status::HEARTBEAT;
            }
            current.timer_task_status & !changed
        };
        self.pending.sync(items, is_snapshot, timer_status);
    }

    // Single activities

    /// Whether the timer tasks of the activity are useless after the change.
    pub fn resets_activity_timers(
        &self,
        current: &ActivityInfo,
        incoming: &ActivitySyncInfo,
    ) -> bool {
        let is_same_cluster = self
            .shard
            .is_version_from_same_cluster(current.version, incoming.version);
        !is_same_cluster || current.attempt != incoming.attempt || current.stamp != incoming.stamp
    }

    /// Applies a change of an activity in another cluster (`UpdateActivityInfo`).
    pub fn sync_activity(&mut self, incoming: ActivitySyncInfo, reset_timers: bool) -> Result<()> {
        let id = incoming.scheduled_event_id;
        let build_id = incoming.last_started_build_id;
        let is_pause_changed = self.pending.change_activity(id, |ai| {
            ai.version = incoming.version;
            ai.scheduled_time = incoming.scheduled_time;
            ai.started_event_id = incoming.started_event_id;
            ai.start_version = incoming.start_version;
            ai.last_heartbeat_update_time = incoming.last_heartbeat_time;
            let is_started = incoming.started_event_id != EMPTY_EVENT_ID;
            ai.started_time = incoming.started_time.filter(|_| is_started);
            ai.last_heartbeat_details = incoming.details;
            ai.attempt = incoming.attempt;
            ai.retry_last_worker_identity = incoming.last_worker_identity;
            ai.retry_last_failure = incoming.last_failure;
            if reset_timers {
                ai.timer_task_status = timer_task_status::NONE;
            }
            ai.first_scheduled_time = incoming.first_scheduled_time;
            ai.last_attempt_complete_time = incoming.last_attempt_complete_time;
            ai.stamp = incoming.stamp;
            // Old servers do not send the retry policy.
            if incoming.retry_initial_interval.is_some() {
                ai.retry_initial_interval = incoming.retry_initial_interval;
                ai.retry_maximum_interval = incoming.retry_maximum_interval;
                ai.retry_maximum_attempts = incoming.retry_maximum_attempts;
                ai.retry_backoff_coefficient = incoming.retry_backoff_coefficient;
            }
            std::mem::replace(&mut ai.paused, incoming.paused) != incoming.paused
        })?;
        self.apply_activity_build_id_redirect(
            id,
            &build_id,
            incoming.last_started_redirect_counter,
        )?;
        if is_pause_changed {
            self.update_pause_info()?;
        }
        Ok(())
    }

    // Transition history

    /// Starts the transition history of a run that was written without one.
    pub fn init_transition_history(&mut self) {
        let first = VersionedTransition {
            namespace_failover_version: self.current_version(),
            transition_count: 1,
        };
        let has_workflow_task = self.has_pending_workflow_task();
        let info = &mut *self.execution_info;
        info.transition_history = vec![first];
        info.visibility_last_update_versioned_transition = Some(first);
        if has_workflow_task {
            info.workflow_task_last_update_versioned_transition = Some(first);
        }
        self.execution_state.last_update_versioned_transition = Some(first);
    }

    // Reset

    /// Records which run continues this one from a reset point.
    pub fn set_reset_run_id(&mut self, run_id: &str) {
        self.execution_info.reset_run_id = run_id.to_owned();
        self.reset_state_updated = true;
    }

    /// Children that the run before the reset started after the reset point, by workflow ID.
    pub fn set_children_initialized_post_reset_point(
        &mut self,
        children: impl IntoIterator<Item = (String, ResetChildInfo)>,
    ) {
        self.execution_info.children_initialized_post_reset_point = children.into_iter().collect();
        self.reset_state_updated = true;
    }

    /// Records the run that this one was reset from.
    pub fn set_base_run(&mut self, base: BaseExecutionInfo) {
        self.execution_info.base_execution_info = Some(base);
    }

    pub fn is_reset_run(&self) -> bool {
        let original = &self.execution_info.original_execution_run_id;
        !original.is_empty() && *original != self.execution_state.run_id
    }

    /// The timeouts of a run that was reset begin again now (`RefreshExpirationTimeoutTask`).
    pub async fn restart_timeouts(&mut self, events: &EventLoader) -> Result<()> {
        let now = self.now();
        let info = &mut *self.execution_info;
        let duration = |timeout: &Option<_>| crate::time::from_proto_duration(timeout.as_ref());
        let execution_timeout = duration(&info.workflow_execution_timeout);
        let run_timeout = duration(&info.workflow_run_timeout);
        let after = |timeout| crate::time::add(now, timeout);
        let mut run_expiration = after(run_timeout);
        if execution_timeout > Duration::ZERO {
            let expiration = after(execution_timeout);
            info.workflow_execution_expiration_time = Some(to_proto_timestamp(expiration));
            run_expiration = run_expiration.min(expiration);
        }
        if run_timeout != Duration::ZERO {
            info.workflow_run_expiration_time = Some(to_proto_timestamp(run_expiration));
        }
        let everything = VersionedTransition::default();
        self.refresh_start_tasks(events, &everything).await
    }
}

fn incomplete() -> Error {
    Error::invalid_argument("replicated state has no execution info or state")
}

fn is_same(a: &Option<VersionedTransition>, b: &Option<VersionedTransition>) -> bool {
    compare(a.as_ref(), b.as_ref()) == Ordering::Equal
}

/// Takes over all fields but those that are local to a cluster or synchronized in another way.
pub(super) fn merge_execution_info(
    current: &mut WorkflowExecutionInfo,
    incoming: WorkflowExecutionInfo,
    is_snapshot: bool,
) {
    let mut ours = std::mem::replace(current, incoming);
    macro_rules! keep {
        ($($field:ident),* $(,)?) => {
            $(current.$field = std::mem::take(&mut ours.$field);)*
        };
    }
    keep!(
        workflow_task_version,
        workflow_task_scheduled_event_id,
        workflow_task_started_event_id,
        workflow_task_request_id,
        workflow_task_timeout,
        workflow_task_attempt,
        workflow_task_started_time,
        workflow_task_started_clock,
        workflow_task_worker_control_queue,
        workflow_task_scheduled_time,
        workflow_task_original_scheduled_time,
        workflow_task_type,
        workflow_task_suggest_continue_as_new,
        workflow_task_suggest_continue_as_new_reasons,
        workflow_task_history_size_bytes,
        workflow_task_build_id,
        workflow_task_build_id_redirect_counter,
        version_histories,
        execution_stats,
        last_first_event_txn_id,
        parent_clock,
        close_transfer_task_id,
        close_visibility_task_id,
        relocatable_attributes_removed,
        workflow_execution_timer_task_status,
        sub_state_machines_by_type,
        state_machine_timers,
        task_generation_shard_clock_timestamp,
        update_infos,
        persistence_metadata,
    );
    if !is_snapshot {
        keep!(sub_state_machine_tombstone_batches);
    }
}
