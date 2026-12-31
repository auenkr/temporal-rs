//! Scheduler reservations, paused generators and completion callbacks.
use super::chasm_backend::Backend;
use super::*;
use crate::engine::scheduler::SchedulerDispatch;
use temporal_chasm::{
    component_ref::ComponentRef,
    context::Intent,
    live::Tree,
    registry::Registry,
    scheduler,
    scheduler::retry::{Attempt, Outcome},
};
use temporal_common::metrics::Handler;
use temporal_proto::temporal::server::api::persistence::v1::chasm_node_metadata::Attributes;
use temporal_proto::temporal::server::chasm::lib::scheduler::proto::v1::{
    CreateSentinelRequest, InvokerState, SchedulerState,
};

#[cfg(feature = "eval-scheduler-chain")]
use temporal_proto::temporal::api::workflowservice::v1::StartWorkflowExecutionRequest;

#[cfg(feature = "eval-scheduler-chain")]
fn ready_at(invoker: &InvokerState, request_id: &str) -> bool {
    let mut candidates = invoker
        .buffered_starts
        .iter()
        .filter(|b| b.request_id == request_id);
    let Some(start) = candidates.next() else {
        return false;
    };
    candidates.next().is_none()
        && start.attempt > 0
        && start.run_id.is_empty()
        && start.backoff_time.is_none_or(|at| {
            invoker
                .last_processed_time
                .is_some_and(|mark| (at.seconds, at.nanos) <= (mark.seconds, mark.nanos))
        })
}

#[cfg(feature = "eval-scheduler-chain")]
pub(crate) struct ResolvedTransfer {
    owner: WorkflowKey,
    transfer: crate::tasks::Chasm,
    request: StartWorkflowExecutionRequest,
}

#[cfg(feature = "eval-scheduler-chain")]
impl ResolvedTransfer {
    pub(crate) fn bind(
        self,
        owner: &WorkflowKey,
        queued: &crate::tasks::Chasm,
        request: &StartWorkflowExecutionRequest,
    ) -> Option<StartWorkflowExecutionRequest> {
        (self.matches(owner, queued, request) && self.transfer.info.data == queued.info.data)
            .then_some(self.request)
    }

    pub(crate) fn request_id(&self) -> &str {
        &self.request.request_id
    }

    pub(crate) fn check_controls(
        &self,
        owner: &WorkflowKey,
        c: &crate::tasks::Chasm,
        tracked: &StartWorkflowExecutionRequest,
        mut invoker: InvokerState,
    ) -> bool {
        let Some(start) = invoker
            .buffered_starts
            .iter_mut()
            .find(|b| b.request_id == tracked.request_id)
        else {
            return false;
        };
        let mut future = invoker.last_processed_time.unwrap_or_default();
        future.seconds = future.seconds.saturating_add(1);
        start.backoff_time = Some(future);
        if ready_at(&invoker, &tracked.request_id) {
            return false;
        }
        // Negative controls change one field at a time, retaining
        // the real callback token. No probe is sent to Frontend.
        let mut recreated = owner.clone();
        recreated.run_id = uuid::Uuid::new_v4().to_string();
        let mut stale = c.clone();
        if let Some(version) = &mut stale.info.task_versioned_transition {
            version.transition_count = version.transition_count.saturating_sub(1);
        }
        let mut altered = tracked.clone();
        altered.workflow_id.push_str("-other");
        if !self.matches(owner, c, tracked)
            || self.matches(&recreated, c, tracked)
            || self.matches(owner, &stale, tracked)
            || self.matches(owner, c, &altered)
        {
            return false;
        }
        altered.workflow_id.clone_from(&tracked.workflow_id);
        altered.input = if tracked.input.is_some() {
            None
        } else {
            Some(Default::default())
        };
        !self.matches(owner, c, &altered)
    }

    fn matches(
        &self,
        owner: &WorkflowKey,
        queued: &crate::tasks::Chasm,
        request: &StartWorkflowExecutionRequest,
    ) -> bool {
        let expected = &self.transfer.info;
        let actual = &queued.info;
        // The component may have changed since enqueue. The initial
        // transition and logical task identity must still match.
        self.owner == *owner
            && queued.category == Category::TRANSFER
            && queued.destination.is_empty()
            && expected.archetype_id == actual.archetype_id
            && expected.path == actual.path
            && expected.type_id == actual.type_id
            && expected.component_initial_versioned_transition
                == actual.component_initial_versioned_transition
            && expected.task_versioned_transition == actual.task_versioned_transition
            && expected.task_versioned_transition_offset == actual.task_versioned_transition_offset
            && self.request == *request
    }
}

fn registry() -> Result<Arc<Registry>> {
    let mut registry = Registry::default();
    registry
        .register(temporal_chasm::visibility::library())
        .map_err(Error::internal)?;
    registry
        .register(scheduler::library())
        .map_err(Error::internal)?;
    Ok(Arc::new(registry))
}

impl MutableState {
    pub(crate) fn scheduler_invoker_state(&self) -> Result<Stored<InvokerState>> {
        let data = self
            .chasm_nodes
            .get("Invoker")
            .and_then(|n| n.data.as_ref())
            .ok_or_else(|| Error::internal("missing scheduler invoker"))?;
        Ok(Stored::<InvokerState>::from_blob(data)?)
    }

    pub(crate) fn scheduler_sentinel(&self) -> Result<bool> {
        Ok(self.scheduler_flags()?.0)
    }

    pub(crate) fn scheduler_flags(&self) -> Result<(bool, bool)> {
        let root = self.scheduler_root()?;
        Ok((root.sentinel, root.closed))
    }

    pub(crate) fn scheduler_root(&self) -> Result<SchedulerState> {
        if self.root_archetype() != scheduler::archetype() {
            return Err(Error::internal("unexpected scheduler archetype"));
        }
        let data = self
            .chasm_nodes
            .get("")
            .and_then(|n| n.data.as_ref())
            .ok_or_else(|| Error::internal("missing scheduler root"))?;
        Ok(Stored::<SchedulerState>::from_blob(data)?.into_message())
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

    pub(crate) fn close_schedule(&mut self, metrics: &Handler) -> Result<()> {
        self.close_scheduler_tree(metrics, false)
    }

    pub(crate) fn begin_reverse_migration(&mut self, metrics: &Handler) -> Result<bool> {
        if self.execution_info.time_skipping_info.is_some() {
            return Err(temporal_common::error::ServiceError::failed_precondition(
                "schedule with time skipping cannot migrate to workflow-backed scheduler",
            )
            .into());
        }
        if self
            .chasm_nodes
            .keys()
            .any(|p| p.starts_with("Backfillers#"))
        {
            return Err(Error::NotPorted("scheduler backfills"));
        }
        let nodes = self.chasm_nodes.clone();
        let mut backend = Backend {
            state: self,
            metrics,
            tasks: Vec::new(),
        };
        let mut tree = Tree::load(registry()?, &backend, nodes)?;
        let changed = tree.update(
            &mut backend,
            &ComponentRef::default(),
            Intent::Progress,
            scheduler::reverse::begin,
        )?;
        if changed {
            Self::commit_tree(tree, &mut backend)?;
        }
        Ok(changed)
    }

    pub(crate) fn finish_reverse_migration(&mut self, metrics: &Handler) -> Result<()> {
        self.close_scheduler_tree(metrics, true)
    }

    fn close_scheduler_tree(&mut self, metrics: &Handler, migrated: bool) -> Result<()> {
        let nodes = self.chasm_nodes.clone();
        let mut backend = Backend {
            state: self,
            metrics,
            tasks: Vec::new(),
        };
        let mut tree = Tree::load(registry()?, &backend, nodes)?;
        tree.update(
            &mut backend,
            &ComponentRef::default(),
            Intent::Progress,
            |ctx, root| {
                if migrated {
                    scheduler::reverse::finish(ctx, root)
                } else {
                    scheduler::active::close(ctx, root)
                }
            },
        )?;
        Self::commit_tree(tree, &mut backend)?;
        if self.execution_state.state() != State::Completed {
            return Err(Error::internal("schedule did not close"));
        }
        let now = self.now();
        self.execution_info.close_time = Some(to_proto_timestamp(now));
        self.add_task(self.delete_history_event_task(now, self.retention()?)?);
        Ok(())
    }

    pub(crate) fn process_scheduler_timer(
        &mut self,
        visibility: Time,
        metrics: &Handler,
    ) -> Result<bool> {
        if !self.is_running() {
            return Ok(false);
        }
        let sentinel = self.scheduler_sentinel()?;
        let id = temporal_chasm::type_id::generate_type_id;
        let expected: &[_] = if sentinel {
            &[("", id("scheduler.idle"))]
        } else {
            &[
                ("Generator", id("scheduler.generate")),
                ("Invoker", id("scheduler.processBuffer")),
            ]
        };
        let mut due = None;
        for (name, node) in &self.chasm_nodes {
            if name.starts_with("Backfillers#") {
                return Err(Error::NotPorted("scheduler backfills"));
            }
            let Some(Attributes::ComponentAttributes(component)) = &node.metadata.attributes else {
                continue;
            };
            for task in &component.pure_tasks {
                let at = time_value(task.scheduled_time.as_ref());
                if !expected.contains(&(name.as_str(), task.type_id)) {
                    // Go adds this one with the last action, before its start succeeds.
                    if name.is_empty() && task.type_id == id("scheduler.idle") && at > self.now() {
                        continue;
                    }
                    return Err(Error::NotPorted("scheduler timer"));
                }
                due = Some(due.map_or(at, |existing: Time| existing.min(at)));
            }
        }
        let Some(due) = due else { return Ok(false) };
        if due > visibility {
            return Ok(false);
        }
        let now = self.now();
        if due > now {
            return Err(Error::unavailable("scheduler timer not due"));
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
        if !sentinel {
            return Ok(true);
        }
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

impl MutableState {
    pub(crate) fn complete_scheduler_action(
        &mut self,
        reference: &ComponentRef,
        completion: temporal_proto::temporal::server::api::persistence::v1::ChasmNexusCompletion,
        metrics: &Handler,
    ) -> Result<bool> {
        if !reference.path.is_empty() || self.scheduler_sentinel()? {
            return Err(Error::not_found("scheduler not found"));
        }
        if !self.is_running() {
            // A V1 handoff leaves the original callback attached. Never wake a
            // closed invoker or redirect the completion to a replacement run.
            if !(self.scheduler_flags()?.1
                && !reference.key.run_id.is_empty()
                && reference.key.run_id == self.execution_state().run_id
                && !completion.request_id.is_empty()
                && self
                    .scheduler_invoker_state()?
                    .buffered_starts
                    .iter()
                    .any(|b| {
                        b.has_callback
                            && !b.run_id.is_empty()
                            && b.request_id == completion.request_id
                    }))
            {
                return Err(Error::not_found("scheduler not found"));
            }
        }
        if self
            .chasm_nodes
            .keys()
            .any(|path| path.starts_with("Backfillers#"))
        {
            return Err(Error::NotPorted("scheduler backfills"));
        }
        let nodes = self.chasm_nodes.clone();
        let mut backend = Backend {
            state: self,
            metrics,
            tasks: Vec::new(),
        };
        let mut tree = Tree::load(registry()?, &backend, nodes)?;
        let changed = tree.update(&mut backend, reference, Intent::Progress, |ctx, root| {
            scheduler::handle_completion(ctx, root, completion)
        })?;
        if changed {
            Self::commit_tree(tree, &mut backend)?;
        }
        Ok(changed)
    }
}

impl MutableState {
    pub(crate) fn describe_schedule(
        &mut self,
        _response: &mut temporal_proto::temporal::server::chasm::lib::scheduler::proto::v1::DescribeScheduleResponse,
        _metrics: &Handler,
    ) -> Result<()> {
        let state = self
            .chasm_nodes
            .get("")
            .and_then(|n| n.data.as_ref())
            .ok_or_else(|| Error::internal("missing scheduler root"))?;
        let root = Stored::<SchedulerState>::from_blob(state)?;
        if root
            .schedule
            .as_ref()
            .and_then(scheduler::active::period)
            .is_none()
            && root.info.as_ref().and_then(|i| i.update_time).is_none()
            && !(cfg!(feature = "eval-scheduler-chain")
                && self.workflow_key().workflow_id.starts_with("eval-paused-"))
        {
            return Err(Error::NotPorted("describe real CHASM schedule"));
        }
        let nodes = self.chasm_nodes.clone();
        let size = self.approximate_persisted_size();
        let backend = Backend {
            state: self,
            metrics: _metrics,
            tasks: Vec::new(),
        };
        let tree = Tree::load(registry()?, &backend, nodes)?;
        _response.frontend_response = Some(tree.read::<scheduler::Scheduler, _>(
            &backend,
            &ComponentRef::default(),
            |ctx, root| scheduler::describe_hourly(ctx, root, size),
        )?);
        Ok(())
    }

    pub(crate) fn initialize_schedule(
        &mut self,
        input:&temporal_proto::temporal::server::chasm::lib::scheduler::proto::v1::SchedulerMigrationState,
        create_id: Option<&str>,
        metrics: &Handler,
    ) -> Result<()> {
        let supported = scheduler::can_migrate(input)
            || (create_id.is_some()
                && input
                    .scheduler_state
                    .as_ref()
                    .and_then(|s| s.schedule.as_ref())
                    .is_some_and(scheduler::active::fresh));
        #[cfg(feature = "eval-scheduler-chain")]
        let supported = supported || scheduler::outbound::can_start(input);
        if !supported {
            return Err(Error::NotPorted(
                "scheduler migration requires a paused schedule without pending work",
            ));
        }
        let mut state = input
            .scheduler_state
            .clone()
            .ok_or_else(|| Error::invalid_argument("missing scheduler state"))?;
        let key = self.workflow_key();
        if state.namespace_id != key.namespace_id || state.schedule_id != key.workflow_id {
            return Err(Error::invalid_argument(
                "migration state does not match execution",
            ));
        }
        if let Some(id) = create_id {
            self.attach_request_id(id, EventType::WorkflowExecutionStarted, 0);
        }
        state.namespace = self.namespace().name().to_owned();
        let mut backend = Backend {
            state: self,
            metrics,
            tasks: Vec::new(),
        };
        let mut tree = Tree::create::<scheduler::Scheduler>(registry()?, &backend, state)?;
        tree.update(
            &mut backend,
            &ComponentRef::default(),
            Intent::Progress,
            |ctx, root| scheduler::initialize_migration(ctx, root, input, create_id.is_none()),
        )?;
        Self::commit_tree(tree, &mut backend)
    }
}

impl MutableState {
    /// The requests to send for the task, or none if there is nothing left to do.
    pub(crate) fn scheduler_requests(
        &mut self,
        task: &crate::tasks::Chasm,
        metrics: &Handler,
    ) -> Result<
        Vec<temporal_proto::temporal::api::workflowservice::v1::StartWorkflowExecutionRequest>,
    > {
        match self.scheduler_dispatch(task, metrics)? {
            SchedulerDispatch::Starts(starts) => Ok(starts),
            #[cfg(feature = "eval-scheduler-chain")]
            SchedulerDispatch::Overlap(_) => Ok(Vec::new()),
        }
    }

    pub(crate) fn scheduler_dispatch(
        &mut self,
        task: &crate::tasks::Chasm,
        metrics: &Handler,
    ) -> Result<SchedulerDispatch> {
        use temporal_chasm::{
            live::SideEffectTaskState,
            task::{TaskAttributes, TaskInvocation},
        };
        if !self.is_running() {
            return Ok(SchedulerDispatch::Starts(Vec::new()));
        }
        let transfer = task.category == Category::TRANSFER && task.destination.is_empty();
        let reverse = transfer
            && task.info.path.is_empty()
            && task.info.type_id
                == temporal_chasm::type_id::generate_type_id("scheduler.migrateToWorkflow");
        #[cfg(not(feature = "eval-scheduler-chain"))]
        let outbound = false;
        #[cfg(feature = "eval-scheduler-chain")]
        let outbound = task.category == Category::OUTBOUND
            && task.destination == scheduler::outbound::DESTINATION;
        if !(transfer || outbound)
            || (!reverse
                && (task.info.type_id
                    != temporal_chasm::type_id::generate_type_id("scheduler.execute")
                    || task.info.path != ["Invoker"]))
            || task.info.task_versioned_transition.is_none()
        {
            return Err(Error::NotPorted("unsupported scheduler task"));
        }
        let nodes = self.chasm_nodes.clone();
        let backend = Backend {
            state: self,
            metrics,
            tasks: Vec::new(),
        };
        let tree = Tree::load(registry()?, &backend, nodes)?;
        let invocation = TaskInvocation {
            attributes: TaskAttributes::to(&task.destination),
            ..Default::default()
        };
        if tree.check_side_effect_task(&backend, &task.info, &invocation)?
            != SideEffectTaskState::Valid
        {
            return Ok(SchedulerDispatch::Starts(Vec::new()));
        }
        Ok(tree.read(
            &backend,
            &ComponentRef::default(),
            |ctx, root: temporal_chasm::component::Handle<scheduler::Scheduler>| {
                if reverse {
                    return Ok(SchedulerDispatch::Starts(vec![
                        scheduler::reverse::request(ctx, root)?,
                    ]));
                }
                #[cfg(feature = "eval-scheduler-chain")]
                if ctx
                    .data(root)?
                    .schedule
                    .as_ref()
                    .and_then(scheduler::active::period)
                    .is_none()
                {
                    if transfer
                        && let Some(request) = scheduler::outbound::overlap_request(ctx, root)?
                    {
                        return Ok(SchedulerDispatch::Overlap(request));
                    }
                    return Ok(SchedulerDispatch::Starts(vec![
                        scheduler::outbound::request(ctx, root, transfer)?,
                    ]));
                }
                if !transfer {
                    return Err(temporal_common::error::ServiceError::failed_precondition(
                        "expected transfer task",
                    ));
                }
                scheduler::active::requests(ctx, root).map(SchedulerDispatch::Starts)
            },
        )?)
    }

    /// Reconstruct the sole tracked transfer from the loaded run, without
    /// consulting a physical queue task or a caller-supplied callback.
    #[cfg(feature = "eval-scheduler-chain")]
    pub(crate) fn resolve_scheduler_transfer(
        &mut self,
        metrics: &Handler,
    ) -> Result<Option<ResolvedTransfer>> {
        use temporal_chasm::backend::SideEffectCategory;
        use temporal_proto::temporal::server::api::persistence::v1::ChasmTaskInfo;

        if !self.is_running() || self.root_archetype() != scheduler::archetype() {
            return Ok(None);
        }
        let Some(node) = self.chasm_nodes.get("Invoker") else {
            return Ok(None);
        };
        let Some(Attributes::ComponentAttributes(attrs)) = &node.metadata.attributes else {
            return Ok(None);
        };
        let execute = temporal_chasm::type_id::generate_type_id("scheduler.execute");
        let mut tasks = attrs.side_effect_tasks.iter().filter(|task| {
            task.type_id == execute
                && temporal_chasm::live::side_effect_category(task) == SideEffectCategory::Transfer
        });
        let Some(task) = tasks.next() else {
            return Ok(None);
        };
        if tasks.next().is_some() || task.versioned_transition.is_none() {
            return Ok(None);
        }
        let transfer = crate::tasks::Chasm {
            category: Category::TRANSFER,
            destination: String::new(),
            outbound_task_group: String::new(),
            info: ChasmTaskInfo {
                archetype_id: scheduler::archetype(),
                path: vec!["Invoker".into()],
                type_id: execute,
                data: task.data.clone(),
                component_initial_versioned_transition: node.metadata.initial_versioned_transition,
                component_last_update_versioned_transition: node
                    .metadata
                    .last_update_versioned_transition,
                task_versioned_transition: task.versioned_transition,
                task_versioned_transition_offset: task.versioned_transition_offset,
            },
        };
        let mut starts = self.scheduler_requests(&transfer, metrics)?;
        if starts.len() != 1 || starts[0].completion_callbacks.len() != 1 {
            return Ok(None);
        }
        let invoker = self.scheduler_invoker_state()?;
        if !ready_at(&invoker, &starts[0].request_id) {
            return Ok(None);
        }
        Ok(Some(ResolvedTransfer {
            owner: self.workflow_key(),
            transfer,
            request: starts.remove(0),
        }))
    }

    /// The next attempt of a buffered start.
    pub(crate) fn scheduler_attempt(&self, request_id: &str) -> Result<Attempt> {
        let invoker = self.scheduler_invoker_state()?;
        let mut starts = invoker.buffered_starts.iter();
        let start = starts
            .find(|start| start.request_id == request_id)
            .ok_or_else(|| Error::internal("missing scheduler start"))?;
        Ok(Attempt {
            number: start.attempt,
            time: self.now(),
            initial_interval: self.settings.schedule_retry_initial_interval,
            maximum_interval: self.settings.schedule_retry_maximum_interval,
        })
    }

    /// Returns whether there was anything new to record.
    pub(crate) fn record_scheduler_outcomes(
        &mut self,
        outcomes: Vec<Outcome>,
        metrics: &Handler,
    ) -> Result<bool> {
        let nodes = self.chasm_nodes.clone();
        let mut backend = Backend {
            state: self,
            metrics,
            tasks: Vec::new(),
        };
        let mut tree = Tree::load(registry()?, &backend, nodes)?;
        let changed = tree.update(
            &mut backend,
            &ComponentRef::default(),
            Intent::Progress,
            |ctx, root| scheduler::retry::record(ctx, root, outcomes),
        )?;
        if changed {
            Self::commit_tree(tree, &mut backend)?;
        }
        Ok(changed)
    }

    #[cfg(feature = "eval-scheduler-chain")]
    pub(crate) fn acknowledge_scheduler_overlap(
        &mut self,
        request: &scheduler::outbound::OverlapRequest,
        metrics: &Handler,
    ) -> Result<bool> {
        if !self.is_running() {
            return Ok(false);
        }
        let nodes = self.chasm_nodes.clone();
        let mut backend = Backend {
            state: self,
            metrics,
            tasks: Vec::new(),
        };
        let mut tree = Tree::load(registry()?, &backend, nodes)?;
        let changed = tree.update(
            &mut backend,
            &ComponentRef::default(),
            Intent::Progress,
            |ctx, root| scheduler::outbound::acknowledge_overlap(ctx, root, request),
        )?;
        if changed {
            Self::commit_tree(tree, &mut backend)?;
        }
        Ok(changed)
    }

    #[cfg(feature = "eval-scheduler-chain")]
    pub(crate) fn acknowledge_scheduler_start(
        &mut self,
        result: temporal_proto::temporal::server::api::schedule::v1::BufferedStart,
        metrics: &Handler,
    ) -> Result<()> {
        let nodes = self.chasm_nodes.clone();
        let mut backend = Backend {
            state: self,
            metrics,
            tasks: Vec::new(),
        };
        let mut tree = Tree::load(registry()?, &backend, nodes)?;
        let recorded = tree.update(
            &mut backend,
            &ComponentRef::default(),
            Intent::Progress,
            |ctx, root| scheduler::invoker::record_successes(ctx, root, &[result]),
        )?;
        if recorded.started != 1 {
            return Err(Error::unavailable("scheduler result no longer matches"));
        }
        Self::commit_tree(tree, &mut backend)
    }
}

#[cfg(feature = "eval-scheduler-chain")]
impl MutableState {
    pub(crate) fn trigger_schedule(
        &mut self,
        request_id: &str,
        policy: i32,
        metrics: &Handler,
    ) -> Result<bool> {
        // Match the pinned Go defaults for the CHASM update request IDs node.
        const MAX_AGE_NS: i64 = 7 * 24 * 60 * 60 * 1_000_000_000;
        if self
            .chasm_nodes
            .keys()
            .any(|p| p.starts_with("Backfillers#"))
        {
            return Err(Error::NotPorted("scheduler backfills"));
        }
        let nodes = self.chasm_nodes.clone();
        let now = self.now();
        let mut backend = Backend {
            state: self,
            metrics,
            tasks: Vec::new(),
        };
        let mut tree = Tree::load(registry()?, &backend, nodes)?;
        if tree.has_request_id(request_id, now, MAX_AGE_NS)? {
            return Ok(false);
        }
        tree.update(
            &mut backend,
            &ComponentRef::default(),
            Intent::Progress,
            |ctx, root| scheduler::outbound::trigger(ctx, root, policy),
        )?;
        tree.attach_request_id(&backend, request_id.into(), 50, MAX_AGE_NS)?;
        Self::commit_tree(tree, &mut backend)?;
        Ok(true)
    }
}

impl MutableState {
    pub(crate) fn update_schedule(
        &mut self,
        request: &temporal_proto::temporal::api::workflowservice::v1::UpdateScheduleRequest,
        metrics: &Handler,
    ) -> Result<bool> {
        const MAX_AGE_NS: i64 = 7 * 24 * 60 * 60 * 1_000_000_000;
        let nodes = self.chasm_nodes.clone();
        let closed = self.scheduler_flags()?.1;
        let now = self.now();
        let mut backend = Backend {
            state: self,
            metrics,
            tasks: Vec::new(),
        };
        let mut tree = Tree::load(registry()?, &backend, nodes)?;
        let id = &request.request_id;
        if !id.is_empty() && tree.has_request_id(id, now, MAX_AGE_NS)? {
            return Ok(false);
        }
        if closed {
            return Err(temporal_common::error::ServiceError::failed_precondition(
                "schedule closed",
            )
            .into());
        }
        if backend
            .state
            .chasm_nodes
            .keys()
            .any(|p| p.starts_with("Backfillers#"))
        {
            return Err(Error::NotPorted("scheduler backfills"));
        }
        tree.update(
            &mut backend,
            &ComponentRef::default(),
            Intent::Progress,
            |ctx, root| scheduler::update(ctx, root, request),
        )?;
        if !id.is_empty() {
            tree.attach_request_id(&backend, id.clone(), 50, MAX_AGE_NS)?;
        }
        Self::commit_tree(tree, &mut backend)?;
        Ok(true)
    }
}
