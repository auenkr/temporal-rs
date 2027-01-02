//! Hierarchical state machines (HSM) of a run: Nexus operations, and callbacks from before CHASM.
//!
//! The machines are part of the execution info. Their changes in a transaction become tasks when it
//! ends. All timers of a run share one task, which is that of the earliest deadline.

use std::cmp::Ordering;

use bytes::Bytes;
use prost::Message;
use temporal_chasm::hsm::{self, Change, Key as MachineKey, Machines, Path, Tree};
use temporal_chasm::transition_history::compare;
use temporal_proto::temporal::server::api::persistence::v1::state_machine_tombstone::StateMachineKey as TombstoneKey;
use temporal_proto::temporal::server::api::persistence::v1::workflow_mutable_state_mutation::StateMachineNodeMutation;
use temporal_proto::temporal::server::api::persistence::v1::{
    StateMachineKey, StateMachineMap, StateMachinePath, StateMachineRef, StateMachineTaskInfo,
    StateMachineTimerGroup,
};
use temporal_proto::temporal::server::api::token::v1::HistoryEventRef;

use super::*;
use crate::constants::EMPTY_EVENT_ID;
use crate::history_builder::EventAttributes;
use crate::tasks::TaskKind;

impl MutableState {
    pub(crate) fn has_buffered_nexus_terminal(&self, id: i64) -> bool {
        use temporal_proto::temporal::api::history::v1::history_event::Attributes::*;
        self.history
            .buffered_events()
            .any(|event| match &event.attributes {
                Some(NexusOperationCompletedEventAttributes(attrs)) => {
                    attrs.scheduled_event_id == id
                }
                Some(NexusOperationFailedEventAttributes(attrs)) => attrs.scheduled_event_id == id,
                Some(NexusOperationCanceledEventAttributes(attrs)) => {
                    attrs.scheduled_event_id == id
                }
                Some(NexusOperationTimedOutEventAttributes(attrs)) => {
                    attrs.scheduled_event_id == id
                }
                _ => false,
            })
    }

    pub fn machines(&self) -> &Machines {
        &self.execution_info.sub_state_machines_by_type
    }

    /// Changes machines as a part of the current transaction.
    pub fn change_machines<T>(
        &mut self,
        change: impl FnOnce(&mut Tree<'_>) -> Result<T, hsm::Error>,
    ) -> Result<T, hsm::Error> {
        let transition = VersionedTransition {
            namespace_failover_version: self.current_version(),
            transition_count: self.next_transition_count(),
        };
        change(&mut Tree::new(
            &mut self.execution_info.sub_state_machines_by_type,
            &mut self.machine_changes,
            transition,
        ))
    }

    /// Adds an event of a Nexus operation without applying it. `prepare` sets fields other than the
    /// attributes.
    pub fn add_nexus_event(
        &mut self,
        attributes: impl EventAttributes,
        prepare: impl FnOnce(&mut HistoryEvent),
    ) -> (HistoryEvent, i64) {
        let mut event = self.history.create(attributes, self.history.now());
        prepare(&mut event);
        let (event, batch_id) = self.history.add(event);
        if event.event_id != BUFFERED_EVENT_ID {
            self.cache_event(&event);
        }
        self.machine_workflow_task |=
            hsm::nexus::triggers_workflow_task(event.event_type()) == Some(true);
        (event, batch_id)
    }

    /// Applies an event of a Nexus operation. `batch_id` is the ID of the first event of its batch.
    pub fn apply_nexus_event(
        &mut self,
        batch_id: i64,
        event: &HistoryEvent,
    ) -> Result<(), hsm::Error> {
        if event.event_type() != EventType::NexusOperationScheduled {
            return self.change_machines(|tree| hsm::nexus::apply(tree, event));
        }
        let token = event_load_token(batch_id, event)?;
        self.change_machines(|tree| hsm::nexus::schedule(tree, event, token))
            .map(drop)
    }

    /// The workflow task for the events that were added to machines.
    pub(super) fn schedule_machine_workflow_task(&mut self) -> Result<()> {
        if self.machine_workflow_task {
            self.schedule_workflow_task()?;
        }
        Ok(())
    }

    // Tasks

    /// `GenerateDirtySubStateMachineTasks`: the tasks of all changes in this transaction.
    pub(super) fn generate_machine_tasks(&mut self) -> Result<()> {
        let log: Vec<_> = self.machine_changes.log().cloned().collect();
        for change in log {
            match change {
                Change::Delete { path } => self.delete_machine_timers(&path),
                Change::Transition {
                    path,
                    tasks,
                    transition_count,
                } => {
                    for task in &tasks {
                        self.generate_machine_task(&path, transition_count, task)?;
                    }
                }
            }
        }
        self.add_next_machine_timer_task();
        Ok(())
    }

    fn generate_machine_task(
        &mut self,
        path: &[MachineKey],
        transition_count: i64,
        task: &hsm::Task,
    ) -> Result<()> {
        let machines = self.machines();
        let node = hsm::node(machines, path)?;
        let reference = StateMachineRef {
            path: path.iter().map(key_to_proto).collect(),
            mutable_state_versioned_transition: self.last_transition(),
            machine_initial_versioned_transition: node.initial_versioned_transition,
            machine_last_update_versioned_transition: node.last_update_versioned_transition,
            machine_transition_count: transition_count,
        };
        // A later event of the same transaction can make a task obsolete.
        if task.validate(machines, path, self.is_running()).is_err() {
            return Ok(());
        }
        let info = StateMachineTaskInfo {
            r#ref: Some(reference),
            r#type: task.type_name().to_owned(),
            data: task.serialize().into(),
        };
        let destination = task.destination();
        match task.deadline() {
            Some(deadline) if destination.is_empty() => self.track_machine_timer(deadline, info),
            None if !destination.is_empty() => {
                let destination = destination.to_owned();
                let kind = TaskKind::StateMachineOutbound { info, destination };
                self.add_task(self.new_task(crate::time::ZERO, kind));
            }
            _ => {
                return Err(Error::internal(
                    "task must have either a deadline or a destination",
                ));
            }
        }
        Ok(())
    }

    /// Adds a timer to those with the same deadline. A machine has only one timer of each type
    /// there.
    fn track_machine_timer(&mut self, deadline: Time, info: StateMachineTaskInfo) {
        let groups = &mut self.execution_info.state_machine_timers;
        let position = groups.binary_search_by(|group| group_deadline(group).cmp(&deadline));
        let group = match position {
            Ok(index) => &mut groups[index],
            Err(index) => {
                groups.insert(
                    index,
                    StateMachineTimerGroup {
                        deadline: Some(to_proto_timestamp(deadline)),
                        ..Default::default()
                    },
                );
                &mut groups[index]
            }
        };
        let is_same = |known: &&mut StateMachineTaskInfo| {
            known.r#type == info.r#type && timer_path(known) == timer_path(&info)
        };
        match group.infos.iter_mut().find(is_same) {
            Some(known) => *known = info,
            None => group.infos.push(info),
        }
    }

    fn delete_machine_timers(&mut self, path: &[MachineKey]) {
        self.execution_info
            .state_machine_timers
            .retain_mut(|group| {
                group
                    .infos
                    .retain(|info| !timer_path(info).starts_with(path));
                !group.infos.is_empty()
            });
    }

    /// Forgets the timers of the first deadlines, which were processed.
    pub fn remove_machine_timers(&mut self, deadlines: usize) {
        self.execution_info.state_machine_timers.drain(..deadlines);
    }

    /// `AddNextStateMachineTimerTask`.
    pub fn add_next_machine_timer_task(&mut self) {
        let groups = &mut self.execution_info.state_machine_timers;
        groups.retain(|group| !group.infos.is_empty());
        let Some(first) = groups.first_mut().filter(|group| !group.scheduled) else {
            return;
        };
        first.scheduled = true;
        let deadline = group_deadline(first);
        let version = self.current_version();
        self.add_task(self.new_task(deadline, TaskKind::StateMachineTimer { version }));
    }

    // Refresh

    /// `refreshTasksForSubStateMachines`: generates the tasks of machines that changed since a
    /// transition. That is not a transition of the machines.
    pub(super) fn refresh_machine_tasks(&mut self, since: &VersionedTransition) -> Result<()> {
        let mut changed: Vec<(Path, i64)> = Vec::new();
        hsm::walk(self.machines(), &mut |path, node| {
            let updated = node.last_update_versioned_transition.as_ref();
            if compare(updated, Some(since)).is_ge() {
                changed.push((path.to_vec(), node.transition_count));
            }
            Ok::<_, Error>(())
        })?;
        if !changed.is_empty() || self.machine_deleted {
            self.trim_machine_timers(since)?;
        }
        for (path, transition_count) in changed {
            for task in hsm::regenerate_tasks(self.machines(), &path)? {
                self.generate_machine_task(&path, transition_count, &task)?;
            }
        }
        self.add_next_machine_timer_task();
        Ok(())
    }

    /// Removes the timers of machines that were deleted, or changed since a transition.
    fn trim_machine_timers(&mut self, since: &VersionedTransition) -> Result<()> {
        if compare(Some(since), None).is_eq() {
            self.execution_info.state_machine_timers.clear();
            return Ok(());
        }
        let mut groups = std::mem::take(&mut self.execution_info.state_machine_timers);
        for group in &mut groups {
            let mut kept = Vec::with_capacity(group.infos.len());
            for info in std::mem::take(&mut group.infos) {
                let node = match hsm::node(self.machines(), &timer_path(&info)) {
                    Ok(node) => node,
                    Err(hsm::Error::NotFound(_)) => continue,
                    Err(error) => return Err(error.into()),
                };
                let updated = node.last_update_versioned_transition.as_ref();
                if compare(updated, Some(since)).is_lt() {
                    kept.push(info);
                }
            }
            group.infos = kept;
        }
        // An empty group that has a task prevents another task for the same deadline.
        groups.retain(|group| !group.infos.is_empty() || group.scheduled);
        self.execution_info.state_machine_timers = groups;
        Ok(())
    }

    // Transaction

    pub(super) fn deleted_machines(&self) -> impl Iterator<Item = TombstoneKey> {
        self.machine_changes.log().filter_map(|change| {
            let Change::Delete { path } = change else {
                return None;
            };
            let path = path.iter().map(key_to_proto).collect();
            Some(TombstoneKey::StateMachinePath(StateMachinePath { path }))
        })
    }

    /// For a run whose transition history ended.
    pub(super) fn clear_machine_transitions(&mut self) {
        if !self.machines().is_empty() {
            clear_transitions(&mut self.execution_info.sub_state_machines_by_type);
        }
    }

    /// `dirtyHSMToReplicationTask`. The other clusters apply changes that belong to events on their
    /// own, but not if some of these events are still buffered.
    pub(super) fn needs_machine_replication(
        &self,
        events: &[WorkflowEvents],
        clear_buffered_events: bool,
    ) -> bool {
        !self.machines().is_empty()
            && (clear_buffered_events || self.machine_changes.is_dirty() && events.is_empty())
    }

    // State-based replication

    /// Takes over machines that changed in another cluster, parents first.
    pub(super) fn sync_machine_nodes(
        &mut self,
        mutations: Vec<StateMachineNodeMutation>,
    ) -> Result<()> {
        for mutation in mutations {
            let path: Path = mutation
                .path
                .iter()
                .flat_map(|path| path.path.iter().map(MachineKey::from))
                .collect();
            let machines = &mut self.execution_info.sub_state_machines_by_type;
            let (node, is_new) = hsm::node_or_insert(machines, &path)?;
            let current = node.last_update_versioned_transition.as_ref();
            let updated = mutation.last_update_versioned_transition;
            if !is_new && compare(updated.as_ref(), current) == Ordering::Equal {
                continue;
            }
            node.data = mutation.data;
            node.initial_versioned_transition = mutation.initial_versioned_transition;
            node.last_update_versioned_transition = updated;
            node.transition_count += 1;
        }
        Ok(())
    }

    /// Replaces the machines by those of another cluster.
    pub(super) fn sync_machines(
        &mut self,
        incoming: BTreeMap<String, StateMachineMap>,
    ) -> Result<()> {
        // Like Go this looks for machines that are new, not for those that are gone.
        let mut has_new = false;
        hsm::walk(
            &incoming,
            &mut |path, _| match hsm::node(self.machines(), path) {
                Ok(_) => Ok(()),
                Err(hsm::Error::NotFound(_)) => {
                    has_new = true;
                    Ok(())
                }
                Err(error) => Err(error),
            },
        )?;
        self.machine_deleted |= has_new;
        self.execution_info.sub_state_machines_by_type = incoming;
        self.machine_changes.clear();
        Ok(())
    }

    /// `DeleteSubStateMachine`, for a tombstone.
    pub(super) fn delete_machine(&mut self, path: &StateMachinePath) -> Result<()> {
        let path: Path = path.path.iter().map(MachineKey::from).collect();
        match self.change_machines(|tree| tree.delete(&path)) {
            Ok(()) => {
                self.machine_deleted = true;
                Ok(())
            }
            Err(hsm::Error::NotFound(_)) => Ok(()),
            Err(error) => Err(error.into()),
        }
    }
}

/// `GenerateEventLoadToken`.
pub(super) fn event_load_token(batch_id: i64, event: &HistoryEvent) -> Result<Bytes, ServiceError> {
    let event_type = event.event_type();
    if event.event_id == BUFFERED_EVENT_ID {
        return Err(ServiceError::internal(format!(
            "cannot reference buffered event: {event_type:?}"
        )));
    }
    if batch_id == EMPTY_EVENT_ID {
        return Err(ServiceError::internal(format!(
            "cannot reference event: {event_type:?}"
        )));
    }
    if batch_id > event.event_id {
        return Err(ServiceError::internal(format!(
            "event load token batch ID {batch_id} exceeds event ID {}",
            event.event_id
        )));
    }
    let reference = HistoryEventRef {
        event_id: event.event_id,
        event_batch_id: batch_id,
    };
    Ok(reference.encode_to_vec().into())
}

fn key_to_proto(key: &MachineKey) -> StateMachineKey {
    StateMachineKey {
        r#type: key.machine_type.clone(),
        id: key.id.clone(),
    }
}

fn group_deadline(group: &StateMachineTimerGroup) -> Time {
    from_proto_timestamp(group.deadline.as_ref())
}

fn timer_path(info: &StateMachineTaskInfo) -> Path {
    info.r#ref.as_ref().map(hsm::ref_path).unwrap_or_default()
}

fn clear_transitions(machines: &mut Machines) {
    let nodes = machines
        .values_mut()
        .flat_map(|machines| machines.machines_by_id.values_mut());
    for node in nodes {
        let transitions = [
            &mut node.initial_versioned_transition,
            &mut node.last_update_versioned_transition,
        ];
        for transition in transitions.into_iter().flatten() {
            transition.transition_count = 0;
        }
        clear_transitions(&mut node.children);
    }
}
