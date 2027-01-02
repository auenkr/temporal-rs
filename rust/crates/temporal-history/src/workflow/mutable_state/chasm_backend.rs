//! Bridge CHASM transactions to History tasks and persistence.
use super::*;
use crate::tasks::{Chasm, TaskKind};
use temporal_chasm::backend::{NodeBackend, PhysicalTask, SideEffectCategory, WorkflowBackend};
use temporal_chasm::component_ref::ExecutionKey;
use temporal_chasm::live::Tree;
use temporal_chasm::scheduler::Tweakables;
use temporal_common::metrics::Handler;
use temporal_proto::temporal::api::history::v1::history_event::Attributes;

pub(super) struct Backend<'a> {
    pub(super) state: &'a mut MutableState,
    pub(super) metrics: &'a Handler,
    pub(super) tasks: Vec<PhysicalTask>,
}

impl NodeBackend for Backend<'_> {
    fn execution_key(&self) -> ExecutionKey {
        let key = self.state.workflow_key();
        ExecutionKey {
            namespace_id: key.namespace_id,
            business_id: key.workflow_id,
            run_id: key.run_id,
        }
    }
    fn execution_info(&self) -> &WorkflowExecutionInfo {
        self.state.execution_info()
    }
    fn execution_state(&self) -> &WorkflowExecutionState {
        self.state.execution_state()
    }
    fn namespace(&self) -> &Namespace {
        self.state.namespace()
    }
    fn now(&self) -> Time {
        self.state.now()
    }
    fn metrics(&self) -> &Handler {
        self.metrics
    }
    fn current_version(&self) -> i64 {
        self.state.current_version()
    }
    fn next_transition_count(&self) -> i64 {
        self.state.next_transition_count()
    }
    fn current_versioned_transition(&self) -> Option<VersionedTransition> {
        self.state.current_versioned_transition().copied()
    }
    fn skip_persistence_enabled(&self) -> bool {
        false
    }
    fn task_count_alert_threshold(&self, _: &str) -> i64 {
        0
    }
    fn dlq_pure_task_on_validation(&self) -> bool {
        false
    }
    fn scheduler_tweakables(&self) -> Tweakables {
        Tweakables {
            default_catchup_window: self.state.settings.schedule_default_catchup_window,
            min_catchup_window: self.state.settings.schedule_min_catchup_window,
            max_buffer_size: self.state.settings.schedule_max_buffer_size,
            max_actions_per_execution: self.state.settings.schedule_max_actions_per_execution,
            generator_jitter_fix: self.state.settings.schedule_generator_jitter_fix,
        }
    }
    fn update_state_status(&mut self, state: State, status: Status) -> Result<bool, ServiceError> {
        self.state
            .update_state_status(state, status)
            .map_err(|error| ServiceError::internal(error.to_string()))
    }
    fn add_task(&mut self, task: PhysicalTask) {
        self.tasks.push(task);
    }
    fn delete_physical_pure_tasks(&mut self, _: Option<Time>) {
        // No pending physical tasks when the completion lease starts. Persisted
        // timers validate against the remaining logical tasks on dispatch.
    }
    fn workflow(&mut self) -> Option<&mut dyn WorkflowBackend> {
        if self.state.root_archetype() == temporal_chasm::type_id::workflow_archetype_id() {
            Some(self)
        } else {
            None
        }
    }
}

impl WorkflowBackend for Backend<'_> {
    fn add_history_event(&mut self, event: HistoryEvent) -> Result<HistoryEvent, ServiceError> {
        use Attributes as A;
        let prepare = |e: &mut HistoryEvent| {
            e.links = event.links;
            if event.event_time.is_some() {
                e.event_time = event.event_time;
            }
        };
        let (event, _) = match event.attributes {
            Some(A::NexusOperationStartedEventAttributes(a)) => {
                self.state.add_nexus_event(a, prepare)
            }
            Some(A::NexusOperationCompletedEventAttributes(a)) => {
                self.state.add_nexus_event(a, prepare)
            }
            Some(A::NexusOperationFailedEventAttributes(a)) => {
                self.state.add_nexus_event(a, prepare)
            }
            Some(A::NexusOperationCanceledEventAttributes(a)) => {
                self.state.add_nexus_event(a, prepare)
            }
            _ => return Err(ServiceError::internal("unexpected Nexus completion event")),
        };
        Ok(event)
    }

    fn has_any_buffered_event(&self, filter: &dyn Fn(&HistoryEvent) -> bool) -> bool {
        self.state.history.buffered_events().any(filter)
    }

    fn generate_event_load_token(&self, event: &HistoryEvent) -> Result<Vec<u8>, ServiceError> {
        machines::event_load_token(self.state.history.latest_event_batch_id(), event)
            .map(|b| b.to_vec())
    }
}

impl MutableState {
    pub(super) fn commit_tree(mut tree: Tree, backend: &mut Backend<'_>) -> Result<()> {
        let registry = tree.registry().clone();
        let mutation = tree.close(backend, None)?;
        let tasks = std::mem::take(&mut backend.tasks);
        let state = &mut backend.state;
        for task in tasks {
            let (time, kind) = match task {
                PhysicalTask::Pure {
                    scheduled_time,
                    archetype_id,
                } => (scheduled_time, TaskKind::ChasmPure { archetype_id }),
                PhysicalTask::SideEffect {
                    category,
                    scheduled_time,
                    destination,
                    info,
                } => {
                    let category = match category {
                        SideEffectCategory::Visibility => Category::VISIBILITY,
                        SideEffectCategory::Timer => Category::TIMER,
                        SideEffectCategory::Transfer => Category::TRANSFER,
                        SideEffectCategory::Outbound => Category::OUTBOUND,
                    };
                    let task_type = registry
                        .task_type(info.type_id)
                        .ok_or(Error::NotPorted("unknown CHASM task"))?;
                    let task = Chasm {
                        category,
                        destination,
                        info: *info,
                        outbound_task_group: task_type.task_group().to_owned(),
                    };
                    (scheduled_time, TaskKind::Chasm(Box::new(task)))
                }
            };
            state.add_task(state.new_task(time.unwrap_or(crate::time::ZERO), kind));
        }
        for path in mutation.deleted {
            state.chasm_nodes.remove(&path);
            state.chasm_deletes.insert(path);
        }
        for (path, node) in mutation.updated {
            state.chasm_updates.insert(path.clone());
            state.chasm_nodes.insert(path, node);
        }
        Ok(())
    }
}
