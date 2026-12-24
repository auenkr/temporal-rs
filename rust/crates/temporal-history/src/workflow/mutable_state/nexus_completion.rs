//! Bind the CHASM workflow operation to the transaction holding its History lease.
use temporal_chasm::backend::{NodeBackend, PhysicalTask, SideEffectCategory, WorkflowBackend};
use temporal_chasm::component_ref::{ComponentRef, ExecutionKey};
use temporal_chasm::context::Intent;
use temporal_chasm::live::Tree;
use temporal_chasm::registry::Registry;
use temporal_chasm::{callback, nexus_operation, visibility, workflow};
use temporal_common::metrics::Handler;
use temporal_proto::temporal::api::history::v1::history_event::Attributes;
use temporal_proto::temporal::server::api::persistence::v1::ChasmNexusCompletion;

use super::*;
use crate::tasks::{Chasm, TaskKind};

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
        let (mut tree, mut backend) = self.operation_tree(metrics)?;
        tree.update(
            &mut backend,
            reference,
            Intent::Progress,
            |ctx, operation| {
                *invoked = true;
                nexus_operation::handle_completion(ctx, operation, completion)
            },
        )?;
        Self::commit_tree(tree, &mut backend)?;
        if reference.archetype_id != temporal_chasm::type_id::workflow_archetype_id()
            && self.execution_state.state() == State::Completed
            && self.execution_state_updated
        {
            let now = self.now();
            self.execution_info.close_time = Some(to_proto_timestamp(now));
            self.add_task(self.delete_history_event_task(now, self.retention()?)?);
        }
        Ok(())
    }

    fn operation_tree<'a>(&'a mut self, metrics: &'a Handler) -> Result<(Tree, Backend<'a>)> {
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
        let backend = Backend {
            state: self,
            metrics,
            tasks: Vec::new(),
        };
        let registry = Arc::new(registry);
        let tree = Tree::load(registry, &backend, nodes)?;
        Ok((tree, backend))
    }

    fn commit_tree(mut tree: Tree, backend: &mut Backend<'_>) -> Result<()> {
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

    pub(crate) fn operation_visibility(
        &mut self,
        task: &Chasm,
        metrics: &Handler,
    ) -> Result<Option<temporal_proto::temporal::api::common::v1::SearchAttributes>> {
        use temporal_chasm::component::Component;
        use temporal_chasm::live::SideEffectTaskState;
        use temporal_searchattribute::{encode_keyword, encode_value};
        let info = &task.info;
        if info.type_id != visibility::task_id() || self.root_archetype() != info.archetype_id {
            return Err(Error::NotPorted("unsupported CHASM visibility task"));
        }
        let (tree, backend) = self.operation_tree(metrics)?;
        if tree.check_side_effect_task(&backend, info, &Default::default())?
            != SideEffectTaskState::Valid
        {
            return Ok(None);
        }
        let reference = ComponentRef {
            path: info.path.clone(),
            ..Default::default()
        };
        let custom = tree.read(&backend, &reference, visibility::search_attributes)?;
        let ns = backend.state.namespace();
        let mapper = ns.custom_search_attributes_mapper();
        let mut fields = visibility::Fields::new();
        for (alias, value) in custom {
            if let Ok(name) = mapper.field(&alias, ns.name()) {
                fields.insert(name.to_owned(), value);
            }
        }
        let attrs = tree.read(
            &backend,
            &ComponentRef::default(),
            nexus_operation::Operation::search_attributes,
        )?;
        for attr in attrs.unwrap_or_default() {
            fields.insert(
                attr.key.field.into(),
                encode_value(Some(&attr.value), attr.key.value_type)
                    .map_err(|e| Error::internal(e.to_string()))?,
            );
        }
        fields.insert(
            "TemporalNamespaceDivision".into(),
            encode_keyword(&info.archetype_id.to_string()),
        );
        Ok(Some(
            temporal_proto::temporal::api::common::v1::SearchAttributes {
                indexed_fields: fields,
            },
        ))
    }

    pub(crate) fn operation_callback(
        &mut self,
        task: &Chasm,
        metrics: &Handler,
    ) -> Result<Option<crate::engine::callback::CallbackInvocation>> {
        use temporal_proto::temporal::api::common::v1::{Link,link};
        use temporal_proto::temporal::server::chasm::lib::callbacks::proto::v1::callback::Variant;
        use temporal_proto::temporal::server::chasm::lib::nexusoperation::proto::v1::OperationStatus;
        use temporal_proto::temporal::api::workflowservice::v1::poll_nexus_operation_execution_response::Outcome;
        let (tree, backend) = self.operation_tree(metrics)?;
        let Some(reference) = Self::valid_invocation(&tree, &backend, task)? else {
            return Ok(None);
        };
        let cb = tree.read::<callback::Callback, _>(&backend, &reference, |ctx, h| {
            Ok(ctx.data(h)?.clone())
        })?;
        let Some(Variant::Nexus(nexus)) = cb.callback.and_then(|c| c.variant) else {
            return Err(Error::NotPorted("standalone callback variant"));
        };
        let (scheduled, status, outcome) = tree.read::<nexus_operation::Operation, _>(
            &backend,
            &ComponentRef::default(),
            |ctx, h| {
                let op = ctx.data(h)?;
                Ok((
                    op.scheduled_time,
                    op.status(),
                    nexus_operation::outcome(ctx, h)?,
                ))
            },
        )?;
        let (result, failure) = match outcome {
            Some(Outcome::Result(payload)) => (Some(payload), None),
            Some(Outcome::Failure(failure)) => {
                (None, Some((status == OperationStatus::Canceled, failure)))
            }
            None if status == OperationStatus::Succeeded => (None, None),
            None => return Err(Error::internal("missing standalone outcome")),
        };
        let key = backend.state.workflow_key();
        let start = crate::time::time_value(scheduled.as_ref());
        let close = crate::time::time_value(backend.state.execution_info().close_time.as_ref());
        Ok(Some(crate::engine::callback::CallbackInvocation {
            link: Link {
                variant: Some(link::Variant::NexusOperation(link::NexusOperation {
                    namespace: backend.state.namespace().name().into(),
                    operation_id: key.workflow_id.clone(),
                    run_id: key.run_id.clone(),
                })),
            },
            start_time: start.format("%a, %d %b %Y %H:%M:%S GMT").to_string(),
            close_time: close.to_rfc3339_opts(chrono::SecondsFormat::AutoSi, true),
            url: nexus.url,
            headers: nexus.header,
            result,
            failure,
            request_id: cb.request_id,
            attempt: cb.attempt,
            workflow_key: key,
        }))
    }

    fn valid_invocation(
        tree: &Tree,
        backend: &Backend<'_>,
        task: &Chasm,
    ) -> Result<Option<ComponentRef>> {
        if task.info.type_id != temporal_chasm::type_id::generate_type_id("callback.invoke")
            || task.info.archetype_id != backend.state.root_archetype()
        {
            return Err(Error::NotPorted("unsupported standalone outbound task"));
        }
        if tree.check_side_effect_task(backend, &task.info, &Default::default())?
            != temporal_chasm::live::SideEffectTaskState::Valid
        {
            return Ok(None);
        }
        Ok(Some(ComponentRef {
            path: task.info.path.clone(),
            ..Default::default()
        }))
    }

    pub(crate) fn save_operation_callback(
        &mut self,
        task: &Chasm,
        metrics: &Handler,
        outcome: callback::Outcome,
        policy: &dyn temporal_common::backoff::RetryPolicy<String>,
    ) -> Result<bool> {
        let (mut tree, mut backend) = self.operation_tree(metrics)?;
        let Some(reference) = Self::valid_invocation(&tree, &backend, task)? else {
            return Ok(false);
        };
        tree.update(&mut backend, &reference, Intent::Progress, |ctx, h| {
            callback::save_result(ctx, h, outcome, policy)
        })?;
        Self::commit_tree(tree, &mut backend)?;
        Ok(true)
    }

    pub(crate) fn resume_operation_callbacks(
        &mut self,
        visibility: Time,
        metrics: &Handler,
    ) -> Result<bool> {
        use temporal_proto::temporal::server::api::persistence::v1::chasm_node_metadata::Attributes;
        if self.execution_state.state() != State::Completed {
            return Err(Error::NotPorted("running standalone operation timer"));
        }
        let mut first = None;
        for node in self.chasm_nodes.values() {
            let Some(Attributes::ComponentAttributes(attrs)) = &node.metadata.attributes else {
                continue;
            };
            for task in &attrs.pure_tasks {
                if task.type_id != temporal_chasm::type_id::generate_type_id("callback.backoff") {
                    return Err(Error::NotPorted("standalone non-callback timer"));
                }
                let at = crate::time::time_value(task.scheduled_time.as_ref());
                first = Some(first.map_or(at, |t: Time| t.min(at)));
            }
        }
        let Some(at) = first.filter(|t| *t <= visibility) else {
            return Ok(false);
        };
        let now = self.now();
        if at > now {
            return Err(Error::unavailable("callback timer not due"));
        }
        let (mut tree, mut backend) = self.operation_tree(metrics)?;
        if tree.run_due_pure_tasks(&mut backend, now)? == 0 {
            return Ok(false);
        }
        Self::commit_tree(tree, &mut backend)?;
        Ok(true)
    }
}
