//! Logical tasks, which are part of components, and physical tasks for the queues.

use std::cmp::Ordering;

use temporal_proto::temporal::server::api::persistence::v1::ChasmTaskInfo;
use temporal_proto::temporal::server::api::persistence::v1::chasm_component_attributes::Task;

use super::*;
use crate::backend::{PhysicalTask, SideEffectCategory};
use crate::task::{
    Singleton, TaskInvocation, TaskType, scheduled_time_from_proto, scheduled_time_to_proto,
};
use crate::tree::pure_order;
use crate::visibility;

/// Values of `physical_task_status`.
const NONE: i32 = 0;
const CREATED: i32 = 1;

fn attributes(task: &Task) -> TaskAttributes {
    TaskAttributes {
        scheduled_time: scheduled_time_from_proto(task.scheduled_time.as_ref()),
        destination: task.destination.clone(),
    }
}

fn data(task: &Task) -> Result<Option<DataBlob>, ServiceError> {
    Ok(task.data.clone().map(DataBlob::try_from).transpose()?)
}

pub fn category(task: &Task) -> SideEffectCategory {
    if task.type_id == visibility::task_id() {
        SideEffectCategory::Visibility
    } else if !task.destination.is_empty() {
        SideEffectCategory::Outbound
    } else if task.scheduled_time.is_none() || attributes(task).is_immediate() {
        SideEffectCategory::Transfer
    } else {
        SideEffectCategory::Timer
    }
}

/// Timers have a precision of a millisecond.
fn is_due(task: &Task, time: DateTime<Utc>) -> bool {
    task.scheduled_time.is_some()
        && attributes(task)
            .scheduled_time
            .is_none_or(|scheduled| scheduled.timestamp_millis() <= time.timestamp_millis())
}

/// Whether a physical side effect task still has to run.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SideEffectTaskState {
    /// The logical task or its component is gone. This is final.
    NotInTree,
    /// The component does not need it. After a deployment this can be wrong for some time.
    Invalid,
    Valid,
}

impl Tree {
    fn task_type(registry: &Registry, id: u32) -> Result<&TaskType, ServiceError> {
        registry
            .task_type(id)
            .ok_or_else(|| internal(format!("unknown task type id: {id}")))
    }

    fn validate_task(
        &self,
        env: &Env,
        id: NodeId,
        task_type: &TaskType,
        invocation: &TaskInvocation,
        task: &TaskValue,
    ) -> Result<bool, ServiceError> {
        Ok(self.is_accessible(env, id, true)?
            && task_type
                .handler
                .validate(&Context::new(self, env), id, invocation, task)?)
    }

    fn validate_persisted_task(
        &self,
        env: &Env,
        id: NodeId,
        task: &Task,
    ) -> Result<bool, ServiceError> {
        let task_type = Self::task_type(&self.registry, task.type_id)?;
        let invocation = TaskInvocation {
            attributes: attributes(task),
            attempt: 0,
        };
        let value = task_type.handler.decode(data(task)?.as_ref())?;
        self.validate_task(env, id, task_type, &invocation, &value)
    }

    /// Runs immediate pure tasks, including those that they add.
    pub(super) fn run_immediate_tasks(
        &mut self,
        backend: &mut dyn NodeBackend,
    ) -> Result<(), ServiceError> {
        let mut changed = true;
        while !self.transaction.immediate_tasks.is_empty() {
            for (id, tasks) in std::mem::take(&mut self.transaction.immediate_tasks) {
                for task in tasks {
                    if changed {
                        self.sync()?;
                    }
                    // The component can have been deleted since then, even by its own task.
                    if !self.nodes.contains_key(&id) {
                        break;
                    }
                    changed = self.run_pure_task(
                        backend,
                        id,
                        task.type_id,
                        &task.attributes,
                        &task.task,
                    )?;
                }
            }
        }
        Ok(())
    }

    /// Runs a pure task if it is still valid, and returns whether it was.
    fn run_pure_task(
        &mut self,
        backend: &mut dyn NodeBackend,
        id: NodeId,
        type_id: u32,
        attributes: &TaskAttributes,
        task: &TaskValue,
    ) -> Result<bool, ServiceError> {
        let registry = self.registry.clone();
        let task_type = Self::task_type(&registry, type_id)?;
        if !task_type.pure {
            return Err(internal(format!(
                "ExecutePureTask called on a SideEffect task '{}'",
                task_type.fqn
            )));
        }
        let env = Env::new(backend, Intent::Progress);
        let invocation = TaskInvocation {
            attributes: attributes.clone(),
            attempt: 0,
        };
        self.hydrate(id)?;
        if !self.validate_task(&env, id, task_type, &invocation, task)? {
            // The invalid task is removed when the transaction is closed.
            self.mark_lineage(id);
            return Ok(false);
        }

        self.touch_component(id)?;
        let result = task_type.handler.execute(
            &mut MutableContext::new(self, &env, backend),
            id,
            attributes,
            task,
        );
        let archetype = registry.component_type(self.archetype_id());
        let archetype = archetype.map_or("", |archetype| &archetype.fqn);
        let tags = [
            tags::archetype(archetype),
            tags::chasm_task_type(&task_type.fqn),
        ];
        defs::CHASM_PURE_TASK_REQUESTS
            .with(backend.metrics())
            .record_with(1, &tags);
        if let Err(error) = result {
            defs::CHASM_PURE_TASK_ERRORS
                .with(backend.metrics())
                .record_with(1, &tags);
            return Err(error);
        }
        self.mark_lineage(id);
        if attributes.is_immediate() || !self.nodes.contains_key(&id) {
            return Ok(true);
        }

        // Nothing would run the task again if it is still valid: its physical task is done.
        let to_dlq = backend.dlq_pure_task_on_validation();
        match self.validate_task(&env, id, task_type, &invocation, task) {
            Ok(false) => {}
            Ok(true) => {
                defs::CHASM_PURE_TASK_NOT_INVALIDATED
                    .with(backend.metrics())
                    .record_with(1, &tags);
                let path = &self.node(id)?.path;
                let error = "CHASM pure task remained valid after successful execution";
                tracing::warn!(
                    namespace_id = env.key.namespace_id,
                    workflow_id = env.key.business_id,
                    run_id = env.key.run_id,
                    task_type = task_type.fqn,
                    archetype,
                    path,
                    scheduled_time = ?attributes.scheduled_time,
                    "{error}"
                );
                if to_dlq {
                    return Err(internal(error));
                }
            }
            Err(error) if to_dlq => return Err(error),
            Err(error) => {
                tracing::warn!(%error, "chasm: failed to validate pure task after successful execution");
            }
        }
        Ok(true)
    }

    /// Runs every pure task that is due, and returns how many were valid. For the physical task that
    /// [`PhysicalTask::Pure`] describes. Close the transaction afterwards.
    pub fn run_due_pure_tasks(
        &mut self,
        backend: &mut dyn NodeBackend,
        time: DateTime<Utc>,
    ) -> Result<usize, ServiceError> {
        // Tasks can change the tree.
        let mut due = Vec::new();
        for id in self.all() {
            let Some(component) = self.node(id)?.component() else {
                continue;
            };
            let tasks = component.pure_tasks.iter();
            let tasks: Vec<_> = tasks
                .take_while(|task| is_due(task, time))
                .cloned()
                .collect();
            if !tasks.is_empty() {
                due.push((id, tasks));
            }
        }
        let mut run = 0;
        for (id, tasks) in due {
            for task in tasks {
                if !self.nodes.contains_key(&id) {
                    break;
                }
                let value = Self::task_type(&self.registry, task.type_id)?
                    .handler
                    .decode(data(&task)?.as_ref())?;
                if self.run_pure_task(backend, id, task.type_id, &attributes(&task), &value)? {
                    run += 1;
                    self.sync()?;
                }
            }
        }
        Ok(run)
    }

    /// Checks a physical task from [`PhysicalTask::SideEffect`]. `invocation` describes that task.
    pub fn check_side_effect_task(
        &self,
        backend: &dyn NodeBackend,
        info: &ChasmTaskInfo,
        invocation: &TaskInvocation,
    ) -> Result<SideEffectTaskState, ServiceError> {
        let task_type = Self::task_type(&self.registry, info.type_id)?;
        if task_type.pure {
            return Err(internal(format!(
                "ValidateSideEffectTask called on a Pure task, task type: {}",
                task_type.fqn
            )));
        }
        let Some(id) = self.find(&info.path) else {
            return Ok(SideEffectTaskState::NotInTree);
        };
        let node = self.node(id)?;
        if compare(
            info.component_initial_versioned_transition.as_ref(),
            node.initial(),
        )
        .is_ne()
        {
            return Ok(SideEffectTaskState::NotInTree);
        }
        // Tasks of older versions do not say which logical task they belong to.
        let mut task_data = info.data.clone();
        if info.task_versioned_transition.is_some() {
            let logical = node.component().and_then(|component| {
                component.side_effect_tasks.iter().find(|task| {
                    task.versioned_transition_offset == info.task_versioned_transition_offset
                        && compare(
                            task.versioned_transition.as_ref(),
                            info.task_versioned_transition.as_ref(),
                        )
                        .is_eq()
                })
            });
            let Some(logical) = logical else {
                return Ok(SideEffectTaskState::NotInTree);
            };
            task_data.clone_from(&logical.data);
        }
        self.hydrate(id)?;
        let task_data = task_data.map(DataBlob::try_from).transpose()?;
        let task = task_type.handler.decode(task_data.as_ref())?;
        let env = Env::new(backend, Intent::Progress);
        Ok(
            if self.validate_task(&env, id, task_type, invocation, &task)? {
                SideEffectTaskState::Valid
            } else {
                SideEffectTaskState::Invalid
            },
        )
    }

    /// Removes logical tasks that became invalid and adds new ones.
    pub(super) fn update_tasks(&mut self, env: &Env) -> Result<(), ServiceError> {
        // Together with the transition this identifies a task in the whole tree.
        let mut offset = 1;
        for id in self.all() {
            let node = self.node(id)?;
            if node.component().is_none() {
                continue;
            }
            if node.lineage_dirty {
                self.hydrate(id)?;
                if self.remove_invalid_tasks(env, id)? && !self.transaction.updated.contains(&id) {
                    self.mark_updated(env, id)?;
                }
            }
            if compare(self.node(id)?.last_update(), Some(&env.next)).is_eq() {
                self.add_new_tasks(env, id, &mut offset)?;
            }
        }
        Ok(())
    }

    fn remove_invalid_tasks(&mut self, env: &Env, id: NodeId) -> Result<bool, ServiceError> {
        let Some(component) = self.node(id)?.component() else {
            return Ok(false);
        };
        let check = |tasks: &[Task]| {
            tasks
                .iter()
                .map(|task| self.validate_persisted_task(env, id, task))
                .collect::<Result<Vec<_>, _>>()
        };
        let side_effect = check(&component.side_effect_tasks)?;
        let pure = check(&component.pure_tasks)?;
        if side_effect.iter().chain(&pure).all(|valid| *valid) {
            return Ok(false);
        }
        if let Some(component) = self.node_mut(id)?.component_mut() {
            for (tasks, valid) in [
                (&mut component.side_effect_tasks, side_effect),
                (&mut component.pure_tasks, pure),
            ] {
                let mut valid = valid.into_iter();
                tasks.retain(|_| valid.next().unwrap_or(true));
            }
        }
        Ok(true)
    }

    fn add_new_tasks(
        &mut self,
        env: &Env,
        id: NodeId,
        offset: &mut i64,
    ) -> Result<(), ServiceError> {
        // The entry stays, so that the node still counts as one with new tasks.
        let Some(new_tasks) = self.transaction.new_tasks.get_mut(&id) else {
            return Ok(());
        };
        let new_tasks = std::mem::take(new_tasks);
        let registry = self.registry.clone();
        for new in new_tasks {
            let task_type = Self::task_type(&registry, new.type_id)?;
            if !new.attributes.is_valid() {
                return Err(internal(format!(
                    "task attributes cannot have both destination and scheduled specified: {:?}",
                    new.attributes
                )));
            }
            let invocation = TaskInvocation {
                attributes: new.attributes,
                attempt: 0,
            };
            if !self.validate_task(env, id, task_type, &invocation, &new.task)? {
                continue;
            }
            let task = Task {
                type_id: new.type_id,
                destination: invocation.attributes.destination,
                scheduled_time: Some(scheduled_time_to_proto(
                    invocation.attributes.scheduled_time,
                )),
                data: Some(task_type.handler.encode(&new.task)?.into()),
                versioned_transition: Some(env.next),
                versioned_transition_offset: *offset,
                physical_task_status: NONE,
            };
            let Some(component) = self.node_mut(id)?.component_mut() else {
                continue;
            };
            let tasks = if task_type.pure {
                &mut component.pure_tasks
            } else {
                &mut component.side_effect_tasks
            };
            let existing = tasks.iter().position(|task| task.type_id == new.type_id);
            match (task_type.singleton, existing) {
                (Some(Singleton::Ignore), Some(_)) => continue,
                (Some(Singleton::Replace), Some(existing)) => {
                    tasks.remove(existing);
                }
                _ => {}
            }
            tasks.push(task);
            if task_type.pure {
                tasks.sort_by(pure_order);
            }
            *offset += 1;
        }
        Ok(())
    }

    /// Creates physical tasks for new side effect tasks, and one for the first pure task of the tree.
    pub(super) fn create_physical_tasks(
        &mut self,
        backend: &mut dyn NodeBackend,
    ) -> Result<(), ServiceError> {
        let archetype_id = self.archetype_id();
        let mut first_pure: Option<(NodeId, Task)> = None;
        let mut counts = BTreeMap::new();
        for id in self.all() {
            let path = self.names(id)?;
            let registry = self.registry.clone();
            let node = self.node_mut(id)?;
            let initial = node.initial().copied();
            let last_update = node.last_update().copied();
            let Some(component) = node.component_mut() else {
                continue;
            };
            for task in component
                .side_effect_tasks
                .iter()
                .chain(&component.pure_tasks)
            {
                let task_type = registry.task_type(task.type_id);
                if task_type.is_some_and(|task_type| task_type.count_threshold.is_some()) {
                    *counts.entry(task.type_id).or_insert(0i64) += 1;
                }
            }
            // Tasks are in the order in which they were added.
            for task in component.side_effect_tasks.iter_mut().rev() {
                if task.physical_task_status == CREATED {
                    break;
                }
                backend.add_task(PhysicalTask::SideEffect {
                    category: category(task),
                    scheduled_time: attributes(task).scheduled_time,
                    destination: task.destination.clone(),
                    info: Box::new(ChasmTaskInfo {
                        component_initial_versioned_transition: initial,
                        component_last_update_versioned_transition: last_update,
                        path: path.clone(),
                        type_id: task.type_id,
                        data: task.data.clone(),
                        archetype_id,
                        task_versioned_transition: task.versioned_transition,
                        task_versioned_transition_offset: task.versioned_transition_offset,
                    }),
                });
                task.physical_task_status = CREATED;
            }
            if let Some(task) = component.pure_tasks.first()
                && first_pure
                    .as_ref()
                    .is_none_or(|(_, first)| pure_order(task, first) == Ordering::Less)
            {
                first_pure = Some((id, task.clone()));
            }
        }
        self.record_task_counts(backend, &counts);

        let Some((id, first)) = first_pure else {
            backend.delete_physical_pure_tasks(None);
            return Ok(());
        };
        // Go passes its zero time on for an immediate task.
        let time = temporal_common::timestamp::from_proto_timestamp(first.scheduled_time.as_ref());
        backend.delete_physical_pure_tasks(Some(time));
        if first.physical_task_status == CREATED {
            return Ok(());
        }
        backend.add_task(PhysicalTask::Pure {
            scheduled_time: attributes(&first).scheduled_time,
            archetype_id,
        });
        let component = self.node_mut(id)?.component_mut();
        if let Some(first) = component.and_then(|component| component.pure_tasks.first_mut()) {
            first.physical_task_status = CREATED;
        }
        // This is not replicated, so the node keeps its last transition.
        self.transaction.system_updated.insert(id);
        Ok(())
    }

    fn record_task_counts(&self, backend: &dyn NodeBackend, counts: &BTreeMap<u32, i64>) {
        for (&id, &count) in counts {
            let Some(task_type) = self.registry.task_type(id) else {
                continue;
            };
            let threshold = match backend.task_count_alert_threshold(&task_type.fqn) {
                0 => task_type.count_threshold.unwrap_or_default(),
                threshold => threshold,
            };
            if threshold <= 0 || count <= threshold {
                continue;
            }
            let archetype = self.registry.component_type(self.archetype_id());
            let tags = [
                tags::archetype(archetype.map_or("", |archetype| archetype.name)),
                tags::chasm_task_type(&task_type.fqn),
            ];
            let metrics = backend.metrics();
            defs::CHASM_LOGICAL_TASK_COUNT
                .with(metrics)
                .record_with(count, &tags);
            defs::CHASM_LOGICAL_TASK_COUNT_EXCEEDED
                .with(metrics)
                .record_with(1, &tags);
        }
    }

    /// Creates all physical tasks again when the transaction is closed.
    pub fn refresh_tasks(&mut self) {
        for id in self.all() {
            let Some(node) = self.nodes.get_mut(&id) else {
                continue;
            };
            let Some(component) = node.component_mut() else {
                continue;
            };
            let mut reset = false;
            for task in component
                .pure_tasks
                .iter_mut()
                .chain(&mut component.side_effect_tasks)
            {
                reset |= task.physical_task_status == CREATED;
                task.physical_task_status = NONE;
            }
            if reset {
                self.transaction.system_updated.insert(id);
            }
        }
    }
}
