//! Only sentinel trees are writable. Read the root alone to classify a real schedule.
use super::chasm_backend::Backend;
use super::*;
use temporal_chasm::{
    component_ref::ComponentRef, context::Intent, live::Tree, registry::Registry, scheduler,
};
use temporal_common::metrics::Handler;
use temporal_proto::temporal::server::api::persistence::v1::chasm_node_metadata::Attributes;
use temporal_proto::temporal::server::chasm::lib::scheduler::proto::v1::{
    CreateSentinelRequest, SchedulerState,
};

fn registry() -> Result<Arc<Registry>> {
    let mut registry = Registry::default();
    registry
        .register(scheduler::library())
        .map_err(Error::internal)?;
    Ok(Arc::new(registry))
}

impl MutableState {
    pub(crate) fn scheduler_sentinel(&self) -> Result<bool> {
        if self.root_archetype() != scheduler::archetype() {
            return Err(Error::internal("unexpected scheduler archetype"));
        }
        let data = self
            .chasm_nodes
            .get("")
            .and_then(|n| n.data.as_ref())
            .ok_or_else(|| Error::internal("missing scheduler root"))?;
        Ok(Stored::<SchedulerState>::from_blob(data)?.sentinel)
    }

    pub(crate) fn reserve_schedule(
        &mut self,
        req: &CreateSentinelRequest,
        request_id: &str,
        metrics: &Handler,
    ) -> Result<()> {
        self.attach_request_id(request_id, EventType::WorkflowExecutionStarted, 0);
        let mut backend = Backend {
            state: self,
            metrics,
            tasks: Vec::new(),
        };
        let mut tree = Tree::create::<scheduler::Scheduler>(
            registry()?,
            &backend,
            SchedulerState {
                namespace: req.namespace.clone(),
                namespace_id: req.namespace_id.clone(),
                schedule_id: req.schedule_id.clone(),
                sentinel: true,
                conflict_token: 1,
                ..Default::default()
            },
        )?;
        tree.update(
            &mut backend,
            &ComponentRef::default(),
            Intent::Progress,
            scheduler::reserve,
        )?;
        Self::commit_tree(tree, &mut backend)
    }

    pub(crate) fn expire_schedule_reservation(
        &mut self,
        visibility: Time,
        metrics: &Handler,
    ) -> Result<bool> {
        if !self.is_running() {
            return Ok(false);
        }
        if !self.scheduler_sentinel()? {
            return Err(Error::NotPorted("active scheduler tasks"));
        }
        let Some(Attributes::ComponentAttributes(root)) = &self.chasm_nodes[""].metadata.attributes
        else {
            return Err(Error::internal("invalid scheduler root"));
        };
        let Some(task) = root.pure_tasks.first() else {
            return Ok(false);
        };
        if task.type_id != temporal_chasm::type_id::generate_type_id("scheduler.idle") {
            return Err(Error::NotPorted("scheduler timer"));
        }
        let due = time_value(task.scheduled_time.as_ref());
        if due > visibility {
            return Ok(false);
        }
        let now = self.now();
        if due > now {
            return Err(Error::unavailable("scheduler idle timer not due"));
        }
        let nodes = self.chasm_nodes.clone();
        let mut backend = Backend {
            state: self,
            metrics,
            tasks: Vec::new(),
        };
        let mut tree = Tree::load(registry()?, &backend, nodes)?;
        if tree.run_due_pure_tasks(&mut backend, now)? == 0 {
            return Ok(false);
        }
        Self::commit_tree(tree, &mut backend)?;
        if self.execution_state.state() != State::Completed {
            return Err(Error::internal(
                "scheduler idle timer did not close sentinel",
            ));
        }
        self.execution_info.close_time = Some(to_proto_timestamp(now));
        self.add_task(self.delete_history_event_task(now, self.retention()?)?);
        Ok(true)
    }
}
