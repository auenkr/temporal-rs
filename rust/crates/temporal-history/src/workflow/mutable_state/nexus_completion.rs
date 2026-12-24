//! Bind the CHASM workflow operation to the transaction holding its History lease.
use temporal_chasm::backend::{NodeBackend, PhysicalTask, WorkflowBackend};
use temporal_chasm::component_ref::{ComponentRef, ExecutionKey};
use temporal_chasm::context::Intent;
use temporal_chasm::live::Tree;
use temporal_chasm::registry::Registry;
use temporal_chasm::{callback, nexus_operation, visibility, workflow};
use temporal_common::metrics::Handler;
use temporal_proto::temporal::api::history::v1::history_event::Attributes;
use temporal_proto::temporal::server::api::persistence::v1::ChasmNexusCompletion;

use super::*;
use crate::tasks::TaskKind;

struct Backend<'a> {
    state: &'a mut MutableState,
    metrics: &'a Handler,
    tasks: Vec<PhysicalTask>,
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
    fn update_state_status(&mut self, _: State, _: Status) -> Result<bool, ServiceError> {
        Err(ServiceError::internal(
            "workflow status is owned by History",
        ))
    }
    fn add_task(&mut self, task: PhysicalTask) {
        self.tasks.push(task);
    }
    fn delete_physical_pure_tasks(&mut self, _: Option<Time>) {
        // No pending physical tasks when the completion lease starts. Persisted
        // timers validate against the remaining logical tasks on dispatch.
    }
    fn workflow(&mut self) -> Option<&mut dyn WorkflowBackend> {
        Some(self)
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
    pub(crate) fn complete_chasm_operation(
        &mut self,
        reference: &ComponentRef,
        completion: ChasmNexusCompletion,
        metrics: &Handler,
        invoked: &mut bool,
    ) -> Result<()> {
        if self.chasm_nodes.is_empty() {
            return Err(Error::not_found("component not found"));
        }
        let mut registry = Registry::default();
        for library in [
            workflow::library(),
            nexus_operation::library(|_| false),
            callback::library(),
            visibility::library(),
        ] {
            registry.register(library).map_err(Error::internal)?;
        }
        let nodes = self.chasm_nodes.clone();
        let mut backend = Backend {
            state: self,
            metrics,
            tasks: Vec::new(),
        };
        let mut tree = Tree::load(Arc::new(registry), &backend, nodes)?;
        tree.update(
            &mut backend,
            reference,
            Intent::Progress,
            |ctx, operation| {
                *invoked = true;
                nexus_operation::handle_completion(ctx, operation, completion)
            },
        )?;
        let mutation = tree.close(&mut backend, None)?;
        let tasks = backend.tasks;
        for task in tasks {
            let PhysicalTask::Pure {
                scheduled_time,
                archetype_id,
            } = task
            else {
                return Err(Error::NotPorted(
                    "CHASM sibling side effect during Nexus completion",
                ));
            };
            self.add_task(self.new_task(
                scheduled_time.unwrap_or(crate::time::ZERO),
                TaskKind::ChasmPure { archetype_id },
            ));
        }
        for path in mutation.deleted {
            self.chasm_nodes.remove(&path);
            self.chasm_deletes.insert(path);
        }
        for (path, node) in mutation.updated {
            self.chasm_updates.insert(path.clone());
            self.chasm_nodes.insert(path, node);
        }
        Ok(())
    }
}
