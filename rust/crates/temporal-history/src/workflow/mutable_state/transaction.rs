//! Start and end of a transaction: from the state in memory to what is written to the database.
//!
//! Persisted workflow roots pass through unchanged. Writes requiring the CHASM runtime are refused.

use temporal_proto::temporal::api::common::v1::Principal;
use temporal_proto::temporal::api::enums::v1::{EventType, WorkflowTaskFailedCause};
use temporal_proto::temporal::api::history::v1::history_event::Attributes;
use temporal_proto::temporal::api::workflow::v1::ResetPointInfo;
use temporal_proto::temporal::server::api::persistence::v1::state_machine_tombstone::StateMachineKey;
use temporal_proto::temporal::server::api::persistence::v1::{
    StateMachineTombstone, StateMachineTombstoneBatch, StorageUsage,
};

use super::*;
use crate::history_builder::is_finish_event;
use crate::time;
use crate::workflow::external_payloads::ExternalPayloads;
use crate::workflow::storage_usage;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TransactionPolicy {
    /// This cluster owns the run and creates its events.
    Active,
    /// The changes were replicated from another cluster.
    Passive,
}

struct ClosedTransaction {
    events: Vec<WorkflowEvents>,
    /// Newly buffered.
    buffered_events: Vec<Stored<HistoryEvent>>,
    clear_buffered_events: bool,
    checksum: Option<Checksum>,
}

impl MutableState {
    /// Whether there are changes that the next transaction would write.
    pub fn is_dirty(&self) -> bool {
        self.history.is_dirty()
            || self.insert_tasks.values().any(|tasks| !tasks.is_empty())
            || self.machine_changes.is_dirty()
    }

    /// Must be called before a loaded or cached state is changed. `namespace` and `settings` are
    /// the current ones. Returns whether the state must be written before it is used, because a
    /// failover ended the workflow task.
    pub fn start_transaction(
        &mut self,
        namespace: Arc<Namespace>,
        settings: Settings,
    ) -> Result<bool> {
        if self.is_dirty() {
            tracing::error!(workflow = %self.workflow_key(), "MutableState encountered dirty transaction");
            return Err(Error::unavailable(
                "MutableState encountered dirty transaction",
            ));
        }
        self.transition_history_enabled = settings.enable_transition_history;
        self.settings = settings;
        // The end of the transaction needs it. Go asks the registry again.
        let key = NamespaceKey::Id(namespace.id().to_owned());
        self.namespaces.insert(key, Some(Arc::clone(&namespace)));
        self.namespace = self.namespace_during_migration(namespace)?;
        self.update_current_version(self.namespace.failover_version(), false)?;
        self.fail_workflow_task_after_failover()
    }

    /// If a local namespace became global while a workflow task was running, the task ends as if
    /// the namespace were still local.
    fn namespace_during_migration(&self, namespace: Arc<Namespace>) -> Result<Arc<Namespace>> {
        let pretend_local = self.last_write_version()? == EMPTY_VERSION
            && namespace.failover_version() > EMPTY_VERSION
            && self.has_started_workflow_task();
        if !pretend_local {
            return Ok(namespace);
        }
        let namespace = Namespace::clone(&namespace);
        let cluster = self.shard.current_cluster_name();
        Ok(Arc::new(namespace.pretend_local(&cluster)))
    }

    fn cluster_of_version(&self, version: i64) -> String {
        self.shard
            .cluster_name_for_failover_version(self.namespace.is_global(), version)
    }

    fn fail_workflow_task_after_failover(&mut self) -> Result<bool> {
        if !self.is_running() {
            return Ok(false);
        }
        let current_version = self.current_version();
        let Some(task) = self
            .started_workflow_task()
            .filter(|task| task.version < current_version)
        else {
            return Ok(false);
        };
        let last_event_version = self.last_event_version()?;
        if last_event_version != task.version {
            return Err(Error::internal(format!(
                "MutableStateImpl encountered mismatch version, workflow task: {}, last event \
                 version {last_event_version}",
                task.version
            )));
        }

        let last_write_version = self.last_write_version()?;
        let current_cluster = self.shard.current_cluster_name();
        let was_active = self.cluster_of_version(last_write_version) == current_cluster;
        let is_active = self.cluster_of_version(current_version) == current_cluster;
        let has_buffered_events = self.has_buffered_events();
        if !was_active && has_buffered_events {
            return Err(Error::internal(
                "MutableStateImpl encountered previous passive workflow with buffered events",
            ));
        }
        let version = match (was_active, is_active) {
            (false, false) => return Ok(false),
            // The new active cluster fails the workflow task.
            (true, false) if !has_buffered_events => return Ok(false),
            // Buffered events must be written with the version of the time when they arrived.
            (true, _) => last_write_version,
            (false, true) => current_version,
        };
        self.update_current_version(version, true)?;
        self.force_fail_workflow_task(task, WorkflowTaskFailedCause::FailoverCloseCommand)?;
        self.schedule_workflow_task()?;
        Ok(true)
    }

    /// Ends the transaction with only the changes. `principal` is the caller that the new events
    /// are attributed to.
    pub fn close_transaction_as_mutation(
        &mut self,
        policy: TransactionPolicy,
        principal: Option<&Principal>,
    ) -> Result<(WorkflowMutation, Vec<WorkflowEvents>)> {
        let closed = self.close_transaction(policy, principal)?;
        let pending = &self.pending;
        let (upsert_activity_infos, delete_activity_infos) = pending.activities().changes();
        let (upsert_timer_infos, delete_timer_infos) = pending.timers().changes();
        let (upsert_child_execution_infos, delete_child_execution_infos) =
            pending.children().changes();
        let (upsert_request_cancel_infos, delete_request_cancel_infos) =
            pending.request_cancels().changes();
        let (upsert_signal_infos, delete_signal_infos) = pending.signals().changes();
        let mutation = WorkflowMutation {
            execution_info: self.execution_info.clone(),
            execution_state: self.execution_state.clone(),
            next_event_id: self.next_event_id(),
            upsert_activity_infos,
            delete_activity_infos,
            upsert_timer_infos,
            delete_timer_infos,
            upsert_child_execution_infos,
            delete_child_execution_infos,
            upsert_request_cancel_infos,
            delete_request_cancel_infos,
            upsert_signal_infos,
            delete_signal_infos,
            upsert_chasm_nodes: if self.new_chasm_root.is_some() {
                self.chasm_nodes.clone()
            } else {
                self.chasm_updates
                    .iter()
                    .map(|path| (path.clone(), self.chasm_nodes[path].clone()))
                    .collect()
            },
            delete_chasm_nodes: self.chasm_deletes.clone(),
            upsert_signal_requested_ids: pending.signal_requests().updated.clone(),
            delete_signal_requested_ids: pending.signal_requests().deleted.clone(),
            new_buffered_events: closed.buffered_events,
            clear_buffered_events: closed.clear_buffered_events,
            tasks: std::mem::take(&mut self.insert_tasks),
            best_effort_delete_tasks: std::mem::take(&mut self.best_effort_delete_tasks),
            condition: self.next_event_id_in_db,
            db_record_version: self.db_record_version,
            checksum: closed.checksum.clone(),
        };
        self.checksum = closed.checksum;
        self.clean_up_transaction();
        Ok((mutation, closed.events))
    }

    /// Ends the transaction with the whole state, for a new run or to replace a record.
    pub fn close_transaction_as_snapshot(
        &mut self,
        policy: TransactionPolicy,
        principal: Option<&Principal>,
    ) -> Result<(WorkflowSnapshot, Vec<WorkflowEvents>)> {
        let closed = self.close_transaction(policy, principal)?;
        if !closed.buffered_events.is_empty() {
            return Err(Error::internal(
                "cannot generate workflow snapshot with buffered events",
            ));
        }
        let pending = &self.pending;
        let snapshot = WorkflowSnapshot {
            execution_info: self.execution_info.clone(),
            execution_state: self.execution_state.clone(),
            next_event_id: self.next_event_id(),
            activity_infos: pending.activities().items().clone(),
            timer_infos: pending.timers().items().clone(),
            child_execution_infos: pending.children().items().clone(),
            request_cancel_infos: pending.request_cancels().items().clone(),
            signal_infos: pending.signals().items().clone(),
            chasm_nodes: self.chasm_nodes.clone(),
            signal_requested_ids: pending.signal_requests().ids.clone(),
            tasks: std::mem::take(&mut self.insert_tasks),
            condition: self.next_event_id_in_db,
            db_record_version: self.db_record_version,
            checksum: closed.checksum.clone(),
        };
        self.checksum = closed.checksum;
        self.clean_up_transaction();
        Ok((snapshot, closed.events))
    }

    fn close_transaction(
        &mut self,
        policy: TransactionPolicy,
        principal: Option<&Principal>,
    ) -> Result<ClosedTransaction> {
        if self.chasm_updates.is_empty()
            && self.chasm_deletes.is_empty()
            && !self.callback_workflow_task
        {
            // A newer start can displace a still-running replica. Only its
            // execution state changes. Preserve the entire activity tree.
            if policy == TransactionPolicy::Passive
                && self.state_in_db == State::Running
                && self.execution_state.state() == State::Zombie
                && self.execution_state.status() == Status::Running
                && self.root_archetype() == standalone::archetype()
                && !self.is_dirty()
            {
                self.standalone_info(false)?;
            } else {
                self.check_chasm_write()?;
            }
        }
        if self.execution_info.time_skipping_info.is_some()
            && ((policy != TransactionPolicy::Active && !self.administrative_rebuild)
                || !self.machines().is_empty()
                || !self.chasm_updates.is_empty()
                || !self.chasm_deletes.is_empty())
        {
            return Err(Error::NotPorted("passive or component time skipping"));
        }
        self.persist_new_chasm_root();
        let is_active = policy == TransactionPolicy::Active;
        if is_active {
            self.check_active()?;
            if self.is_running() {
                self.limit_buffered_events()?;
                self.schedule_machine_workflow_task()?;
                self.convert_speculative_workflow_task_to_normal()?;
                self.advance_time()?;
            }
        }
        // Finishing the events resets a part of this.
        let is_state_dirty = self.is_state_dirty();
        let mut closed = self.finish_events(is_active)?;
        if let Some(principal) = principal.filter(|_| is_active) {
            self.stamp_principal(&mut closed, principal);
        }

        if is_state_dirty {
            if is_active && self.transition_history_enabled {
                self.add_transition();
            }
            self.handle_unknown_transition();
            if is_active {
                self.update_last_running_clock(&closed.events)?;
            }
        }
        if is_active && self.transition_history_enabled {
            self.track_transition_of_changes();
        }
        self.prepare_tasks(policy, &closed.events, closed.clear_buffered_events)?;

        let now = self.now();
        self.accrue_storage_usage(crate::time::add(now, -self.skipped()));
        self.execution_info.state_transition_count += 1;
        self.execution_info.last_update_time = Some(to_proto_timestamp(now));
        closed.checksum = self.generate_checksum();
        // 0 means that the record is from before there were record versions.
        if self.db_record_version != 0 {
            // Match Go signed overflow before the SQL conditional write.
            self.db_record_version = self.db_record_version.wrapping_add(1);
        }
        Ok(closed)
    }

    fn check_active(&self) -> Result<()> {
        let active = self.cluster_of_version(self.current_version());
        let current = self.shard.current_cluster_name();
        if active == current {
            return Ok(());
        }
        let namespace_id = &self.execution_info.namespace_id;
        Err(ServiceError::namespace_not_active(namespace_id, &current, &active).into())
    }

    // Events

    pub(super) fn is_buffer_size_acceptable(&self) -> bool {
        let settings = &self.settings;
        self.history.num_buffered_events() <= settings.maximum_buffered_events_batch
            && self.history.size_in_bytes_of_buffered_events()
                <= settings.maximum_buffered_events_size_in_bytes
    }

    /// Ends the workflow task if too many events wait for it.
    fn limit_buffered_events(&mut self) -> Result<()> {
        if self.is_buffer_size_acceptable() {
            return Ok(());
        }
        let Some(task) = self.started_workflow_task() else {
            return Ok(());
        };
        self.force_fail_workflow_task(task, WorkflowTaskFailedCause::ForceCloseCommand)?;
        self.schedule_workflow_task()
    }

    fn finish_events(&mut self, is_active: bool) -> Result<ClosedTransaction> {
        let branch_token = self.current_version_history()?.branch_token.clone();
        let mutation = self.history.finish(!self.has_started_workflow_task())?;
        if !mutation.buffered_event_ids.update_callbacks.is_empty() {
            self.wire_update_attachments(&mutation.buffered_event_ids)?;
        }
        self.buffered_events_in_db = mutation.mem_buffer_batch;
        update_pending_event_ids(
            &mut self.pending,
            &mut self.execution_state,
            &mutation.buffered_event_ids,
        );

        let mut batches = mutation.db_events_batches;
        // Go's child start event shares its config with the live state until
        // commit. The inherited deadline can be reached before task one.
        if is_active
            && !self.execution_info.parent_workflow_id.is_empty()
            && let Some(ts) = &self.execution_info.time_skipping_info
            && let Some(first) = batches.first_mut().and_then(|batch| batch.first_mut())
            && let Some(Attributes::WorkflowExecutionStartedEventAttributes(start)) =
                &mut first.attributes
        {
            start.time_skipping_config.clone_from(&ts.config);
        }
        let transaction_ids = self.shard.generate_task_ids(batches.len())?;
        if transaction_ids.len() != batches.len() {
            return Err(Error::internal("the shard generated too few task IDs"));
        }
        let mut events = Vec::with_capacity(batches.len());
        for (batch, transaction_id) in batches.into_iter().zip(transaction_ids) {
            if self.settings.external_payloads_enabled {
                self.count_external_payloads(&batch)?;
            }
            if is_active {
                for event in &batch {
                    if event.event_type() == EventType::ActivityTaskScheduled {
                        self.cache_event(event);
                    }
                }
            }
            let info = &mut *self.execution_info;
            let first = batch
                .first()
                .ok_or_else(|| Error::internal("encountered empty history batch"))?;
            info.last_first_event_id = first.event_id;
            let previous = std::mem::replace(&mut info.last_first_event_txn_id, transaction_id);
            events.push(WorkflowEvents {
                namespace_id: info.namespace_id.clone(),
                workflow_id: info.workflow_id.clone(),
                run_id: self.execution_state.run_id.clone(),
                branch_token: branch_token.to_vec(),
                prev_transaction_id: previous,
                transaction_id,
                events: batch,
            });
        }

        let last = events.last().and_then(|batch| batch.events.last());
        if let Some(last) = last.filter(|_| is_active) {
            if self.execution_state.state() == State::Completed
                && !is_finish_event(last.event_type())
            {
                tracing::error!(workflow = %self.workflow_key(), "encountered case where events appears after workflow finish.");
                return Err(Error::internal(
                    "error validating last event being workflow finish event",
                ));
            }
            let item = version_history::item(last.event_id, last.version);
            let histories = self.execution_info.version_histories.as_mut();
            let histories = histories
                .ok_or_else(|| Error::internal("version histories index is out of range."))?;
            version_history::add_or_update_item(version_history::current_mut(histories)?, &item)?;
        }
        Ok(ClosedTransaction {
            events,
            buffered_events: mutation.db_buffer_batch,
            clear_buffered_events: mutation.db_clear_buffer,
            checksum: None,
        })
    }

    fn count_external_payloads(&mut self, events: &[Stored<HistoryEvent>]) -> Result<()> {
        let mut found = ExternalPayloads::default();
        for event in events {
            found.add_event(event)?;
        }
        self.add_external_payloads(&found);
        Ok(())
    }

    pub(crate) fn add_external_payloads(&mut self, found: &ExternalPayloads) {
        let stats = self.execution_info.execution_stats.get_or_insert_default();
        stats.external_payload_count += found.count;
        stats.external_payload_size += found.size;
    }

    fn stamp_principal(&mut self, closed: &mut ClosedTransaction, principal: &Principal) {
        if !self.settings.enable_principal_propagation {
            return;
        }
        for event in closed.events.iter_mut().flat_map(|batch| &mut batch.events) {
            if event.principal.is_none() {
                event.principal = Some(principal.clone());
            }
        }
        // The new events are the last ones of the buffer that is kept in memory.
        let count = closed.buffered_events.len();
        let in_memory = self.buffered_events_in_db.iter_mut().rev().take(count);
        for event in closed.buffered_events.iter_mut().chain(in_memory) {
            event.principal = Some(principal.clone());
        }
    }

    // State transitions

    pub(super) fn last_transition(&self) -> Option<VersionedTransition> {
        transition_history::last(&self.execution_info.transition_history).copied()
    }

    /// Whether this transaction reached a state that has a new number.
    pub(super) fn new_transition(&self) -> Option<VersionedTransition> {
        self.last_transition()
            .filter(|last| Some(last) != self.versioned_transition_in_db.as_ref())
    }

    /// Whether the run had a transition history that this transaction removes.
    pub(super) fn is_transition_history_removed(&self) -> bool {
        self.versioned_transition_in_db.is_some()
            && self.execution_info.transition_history.is_empty()
    }

    fn add_transition(&mut self) {
        let version = self.current_version();
        let info = &mut *self.execution_info;
        if info.transition_history.is_empty() {
            info.transition_history = std::mem::take(&mut info.previous_transition_history);
        }
        transition_history::advance(&mut info.transition_history, version);
    }

    /// If the state changed without a new transition number, other clusters cannot refer to it any
    /// more, so transition history ends.
    fn handle_unknown_transition(&mut self) {
        if self.new_transition().is_some() {
            return;
        }
        let last = self.last_transition();
        let info = &mut *self.execution_info;
        if last.is_some() {
            info.previous_transition_history = std::mem::take(&mut info.transition_history);
            info.last_transition_history_break_point = last;
        }
        info.sub_state_machine_tombstone_batches.clear();
        self.pending.clear_transitions();
        for id in &self.updated_updates {
            if let Some(update) = info.update_infos.get_mut(id) {
                update.last_update_versioned_transition = None;
            }
        }
        if self.pending.are_signal_requests_dirty() {
            info.signal_request_ids_last_update_versioned_transition = None;
        }
        if self.visibility_updated {
            info.visibility_last_update_versioned_transition = None;
        }
        if self.execution_state_updated {
            self.execution_state.last_update_versioned_transition = None;
        }
        if self.workflow_task_updated {
            info.workflow_task_last_update_versioned_transition = None;
        }
        self.clear_machine_transitions();
    }

    fn track_transition_of_changes(&mut self) {
        let Some(last) = self.last_transition() else {
            return;
        };
        let info = &mut *self.execution_info;
        self.pending.stamp_transition(last);
        for id in &self.updated_updates {
            if let Some(update) = info.update_infos.get_mut(id) {
                update.last_update_versioned_transition = Some(last);
            }
        }
        if self.pending.are_signal_requests_dirty() {
            info.signal_request_ids_last_update_versioned_transition = Some(last);
        }
        if self.workflow_task_updated {
            info.workflow_task_last_update_versioned_transition = Some(last);
        }
        if self.visibility_updated {
            info.visibility_last_update_versioned_transition = Some(last);
        }
        if self.execution_state_updated {
            self.execution_state.last_update_versioned_transition = Some(last);
        }
        self.track_tombstones(last);
    }

    /// Remembers what was deleted, so that other clusters can delete it without the events.
    fn track_tombstones(&mut self, transition: VersionedTransition) {
        use StateMachineKey as K;
        let pending = &self.pending;
        let activities = pending.activities().deleted().iter();
        let timers = pending.timers().deleted().iter();
        let children = pending.children().deleted().iter();
        let request_cancels = pending.request_cancels().deleted().iter();
        let signals = pending.signals().deleted().iter();
        let tombstones: Vec<_> = self
            .deleted_machines()
            .chain(self.chasm_deletes.iter().cloned().map(K::ChasmNodePath))
            .chain(activities.map(|id| K::ActivityScheduledEventId(*id)))
            .chain(timers.map(|id| K::TimerId(id.clone())))
            .chain(children.map(|id| K::ChildExecutionInitiatedEventId(*id)))
            .chain(request_cancels.map(|id| K::RequestCancelInitiatedEventId(*id)))
            .chain(signals.map(|id| K::SignalExternalInitiatedEventId(*id)))
            .map(|key| StateMachineTombstone {
                state_machine_key: Some(key),
            })
            .collect();

        let batches = &mut self.execution_info.sub_state_machine_tombstone_batches;
        // The first batch tells since when tombstones are complete.
        if !tombstones.is_empty() || batches.is_empty() {
            batches.push(StateMachineTombstoneBatch {
                versioned_transition: Some(transition),
                state_machine_tombstones: tombstones,
            });
        }
        self.limit_tombstones();
    }

    pub(super) fn limit_tombstones(&mut self) {
        let batches = &mut self.execution_info.sub_state_machine_tombstone_batches;
        let mut total: usize = batches
            .iter()
            .map(|batch| batch.state_machine_tombstones.len())
            .sum();
        let mut dropped = 0;
        while total > self.settings.tombstone_count_limit && dropped < batches.len() {
            total -= batches[dropped].state_machine_tombstones.len();
            dropped += 1;
        }
        batches.drain(..dropped);
    }

    fn update_last_running_clock(&mut self, events: &[WorkflowEvents]) -> Result<()> {
        let last = events.last().and_then(|batch| batch.events.last());
        if let Some(last) = last {
            self.execution_info.last_running_clock = last.task_id;
        } else if self.is_running() || self.is_current_run_guaranteed() {
            let ids = self.shard.generate_task_ids(1)?;
            let id = ids.first().copied();
            self.execution_info.last_running_clock =
                id.ok_or_else(|| Error::internal("the shard generated no task ID"))?;
        }
        Ok(())
    }

    // Statistics

    fn accrue_storage_usage(&mut self, now: Time) {
        if let Some(usage) = self.storage_usage_since_transaction(now) {
            let stats = self.execution_info.execution_stats.get_or_insert_default();
            stats.storage_usage = Some(usage);
        }
        self.size_at_last_transaction = self.approximate_persisted_size();
        self.last_transaction_time = now;
    }

    /// The stored usage plus that since the last transaction, or `None` if nothing was added.
    fn storage_usage_since_transaction(&self, now: Time) -> Option<StorageUsage> {
        if self.state_in_db == State::Completed {
            return None;
        }
        let stats = self.execution_info.execution_stats.unwrap_or_default();
        let delta = storage_usage::delta(
            self.size_at_last_transaction,
            stats.history_size,
            self.last_transaction_time,
            now,
        );
        (delta != StorageUsage::default())
            .then(|| storage_usage::add(stats.storage_usage.as_ref(), &delta))
    }

    /// The storage used until now, if any. A closed run uses no more.
    pub fn current_storage_usage(&self) -> Option<StorageUsage> {
        self.storage_usage_since_transaction(self.shard.now())
            .or_else(|| self.execution_info.execution_stats?.storage_usage)
    }

    fn generate_checksum(&self) -> Option<Checksum> {
        let probability = self.settings.checksum_generate_probability as f64;
        (self.shard.random() * 100.0 < probability).then(|| {
            checksum::generate(checksum::Content {
                info: &self.execution_info,
                state: self.execution_state.state,
                next_event_id: self.next_event_id(),
                pending: &self.pending,
                chasm_node_paths: &self.chasm_nodes.keys().cloned().collect::<Vec<_>>(),
            })
        })
    }

    /// Makes the state equal to one that was loaded after the transaction.
    fn clean_up_transaction(&mut self) {
        self.new_chasm_root = None;
        self.chasm_updates.clear();
        self.chasm_deletes.clear();
        self.callback_workflow_task = false;
        self.callback_regeneration = false;
        self.pending.clear_changes();
        self.updated_updates.clear();
        self.machine_changes.clear();
        self.machine_deleted = false;
        self.machine_workflow_task = false;
        self.visibility_updated = false;
        self.execution_state_updated = false;
        self.workflow_task_updated = false;
        self.reset_state_updated = false;
        self.insert_tasks.clear();
        self.best_effort_delete_tasks.clear();
        self.namespaces.clear();

        self.state_in_db = self.execution_state.state();
        self.next_event_id_in_db = self.next_event_id();
        self.versioned_transition_in_db = self.last_transition();
        self.history = history_builder(
            &self.shard,
            &self.settings,
            self.current_version(),
            self.next_event_id_in_db,
            self.buffered_events_in_db.clone(),
        );
        self.restore_clock();
    }

    /// The first auto-reset point whose worker binary is now marked as bad.
    pub(crate) fn auto_reset_point<'a>(
        &'a self,
        namespace: &'a Namespace,
    ) -> Option<(&'a ResetPointInfo, &'a str)> {
        let now = self.now();
        let points = self.execution_info.auto_reset_points.iter();
        points.flat_map(|points| &points.points).find_map(|point| {
            let expire_time = time_value(point.expire_time.as_ref());
            // The history before an expired point may be deleted.
            let is_expired = !time::is_zero(expire_time) && now > expire_time;
            if !point.resettable || is_expired {
                return None;
            }
            namespace
                .bad_binary(&point.binary_checksum)
                .map(|info| (point, info.reason.as_str()))
        })
    }
}
