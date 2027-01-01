use temporal_chasm::type_id::workflow_archetype_id;
use temporal_persistence::serialization::encode;
use temporal_proto::temporal::api::failure::v1::{
    ApplicationFailureInfo, Failure, failure::FailureInfo,
};
use temporal_proto::temporal::server::api::persistence::v1::{
    ChasmComponentAttributes, chasm_component_attributes::Task as Logical,
};
use temporal_proto::temporal::server::chasm::lib::callbacks::proto::v1::callback::Variant;
use temporal_proto::temporal::server::chasm::lib::workflow::proto::v1::WorkflowState;

use super::*;
use crate::tasks::{Chasm, TaskKind};
use crate::time;

pub enum CallbackEvent<'a> {
    Schedule,
    /// The queue supplies the retry policy's computed deadline. None means permanent failure.
    Failed {
        task: &'a ChasmTaskInfo,
        at: Time,
        message: String,
        retry_at: Option<Time>,
    },
    Succeeded {
        task: &'a ChasmTaskInfo,
        at: Time,
    },
    Resume {
        attempt: i32,
        now: Time,
    },
    /// Rebuild only a physical task missing its cluster-local creation mark.
    Regenerate,
}

fn unsupported() -> Error {
    Error::NotPorted("unsupported callback tree or task")
}

pub(in crate::workflow::mutable_state) fn destination(state: &CallbackState) -> Result<String> {
    match state.callback.as_ref().and_then(|cb| cb.variant.as_ref()) {
        Some(Variant::Nexus(nexus)) => {
            if nexus.url == temporal_chasm::nexus::NEXUS_COMPLETION_HANDLER_URL {
                return Ok(nexus.url.clone());
            }
            let (scheme, rest) = nexus.url.split_once("://").ok_or_else(unsupported)?;
            let host = rest.split(['/', '?', '#']).next().unwrap_or_default();
            if !matches!(scheme, "http" | "https")
                || host.is_empty()
                || host.contains(['@', '\\'])
                || host.contains(char::is_whitespace)
            {
                return Err(unsupported());
            }
            Ok(format!("{scheme}://{host}"))
        }
        Some(Variant::NexusHandler(handler)) if !handler.task_queue_name.is_empty() => {
            Ok(format!("nexus-handler://{}", handler.task_queue_name))
        }
        _ => Err(unsupported()),
    }
}

fn logical(state: &CallbackState, vt: VersionedTransition) -> Result<Logical> {
    let attempt = state.attempt;
    let mut task = Logical {
        versioned_transition: Some(vt),
        versioned_transition_offset: 1,
        physical_task_status: 1,
        ..Default::default()
    };
    match state.status() {
        CallbackStatus::Scheduled => {
            task.type_id = generate_type_id("callback.invoke");
            task.destination = destination(state)?;
            task.scheduled_time = Some(to_proto_timestamp(time::ZERO));
            task.data = Some(encode(&InvocationTask { attempt }).into());
        }
        CallbackStatus::BackingOff => {
            task.type_id = generate_type_id("callback.backoff");
            task.scheduled_time = state.next_attempt_schedule_time;
            task.data = Some(encode(&BackoffTask { attempt }).into());
        }
        _ => return Err(unsupported()),
    }
    Ok(task)
}

pub(super) fn validate_tasks(
    attrs: &ChasmComponentAttributes,
    state: &CallbackState,
) -> Result<()> {
    if (state.status() == CallbackStatus::BackingOff) != state.next_attempt_schedule_time.is_some()
    {
        return Err(unsupported());
    }
    let (side, pure) = (
        attrs.side_effect_tasks.as_slice(),
        attrs.pure_tasks.as_slice(),
    );
    let task = match (state.status(), side, pure) {
        (CallbackStatus::Scheduled, [task], []) | (CallbackStatus::BackingOff, [], [task]) => task,
        (CallbackStatus::Standby | CallbackStatus::Succeeded | CallbackStatus::Failed, [], []) => {
            return Ok(());
        }
        _ => return Err(unsupported()),
    };
    let mut expected = logical(state, task.versioned_transition.ok_or_else(unsupported)?)?;
    expected.versioned_transition_offset = task.versioned_transition_offset;
    expected.physical_task_status = task.physical_task_status;
    if task != &expected || !matches!(task.physical_task_status, 0 | 1) {
        return Err(unsupported());
    }
    Ok(())
}

impl MutableState {
    /// The invocation and its completion are fenced by
    /// the local component incarnation and the logical task's transition and offset.
    /// None means stale, duplicate, or already materialized. No transaction was closed.
    pub fn close_callback_transaction(
        &mut self,
        key: &str,
        event: CallbackEvent<'_>,
    ) -> Result<Option<(WorkflowMutation, Vec<WorkflowEvents>)>> {
        if !self.stage_callback(key, event, false)? {
            return Ok(None);
        }
        self.close_transaction_as_mutation(TransactionPolicy::Active, None)
            .map(Some)
    }

    pub(crate) fn stage_callback(
        &mut self,
        key: &str,
        event: CallbackEvent<'_>,
        workflow_task: bool,
    ) -> Result<bool> {
        if (!workflow_task && (self.is_dirty() || self.is_state_dirty()))
            || self.new_chasm_root.is_some()
            || !self.chasm_updates.is_empty()
        {
            return Err(invalid("callback transaction must start clean"));
        }
        let path = match &event {
            CallbackEvent::Succeeded { task, .. } | CallbackEvent::Failed { task, .. } => {
                temporal_chasm::path::encode(&task.path, true)?
            }
            _ => temporal_chasm::path::encode(&["Callbacks", key], true)?,
        };
        let state = self.checked_callback_path(&path)?;
        let node = self.chasm_nodes[&path].clone();
        let changed = self.apply_callback_event(key, path, event, workflow_task, state, node)?;
        if changed {
            self.arm_callback_timer()?;
        }
        Ok(changed)
    }

    pub(crate) fn checked_callback_path(&self, path: &str) -> Result<Stored<CallbackState>> {
        self.checked_callbacks()?
            .remove(path)
            .ok_or_else(unsupported)
    }

    pub(in crate::workflow::mutable_state) fn scheduler_grant_chain(&self) -> bool {
        cfg!(feature = "eval-scheduler-chain")
            && std::env::var("EVALS_CLAIM_COMMITTED").as_deref() == Ok("1")
            && std::env::var("EVALS_CLAIM_POSTGRES").as_deref() == Ok("1")
            && self
                .execution_info()
                .workflow_id
                .starts_with("chain-reverse-retry-grant-")
    }

    // A retry gets a new registration key, but the scheduler still identifies
    // the original buffered start by workflow ID in its completion token.
    pub(crate) fn inherited_scheduler_id(
        &self,
        request_id: &str,
        _headers: &std::collections::BTreeMap<String, String>,
    ) -> Option<String> {
        let info = self.execution_info();
        let state = self.execution_state();
        #[cfg(feature = "eval-scheduler-chain")]
        if self.scheduler_grant_chain()
            && !info.first_execution_run_id.is_empty()
            && info.first_execution_run_id != state.run_id
            && state.create_request_id == request_id
            && !request_id.is_empty()
        {
            let (_, action) = temporal_chasm::nexus::unpack_callback_token(
                _headers.get("temporal-callback-token")?,
            )
            .ok()?;
            return action.starts_with("sched-auto-").then_some(action);
        }
        (info.attempt > 1
            && !info.first_execution_run_id.is_empty()
            && info.first_execution_run_id != state.run_id
            && state.create_request_id == request_id
            && !request_id.is_empty())
        .then(|| info.workflow_id.clone())
    }

    pub(in crate::workflow::mutable_state) fn inherited_scheduler_callbacks(
        &self,
    ) -> Result<Vec<common::Callback>> {
        if !self.chasm_nodes.contains_key("Callbacks") {
            return Ok(Vec::new());
        }
        let callbacks = self.checked_callbacks()?;
        let mut result = Vec::new();
        for state in callbacks.values() {
            if state.status() != CallbackStatus::Standby
                || destination(state)? != temporal_chasm::nexus::NEXUS_COMPLETION_HANDLER_URL
            {
                return Err(unsupported());
            }
            let callback = state.callback.as_ref().ok_or_else(unsupported)?;
            let Some(Variant::Nexus(nexus)) = &callback.variant else {
                return Err(unsupported());
            };
            let inherited = self.inherited_scheduler_id(&state.request_id, &nexus.header);
            let key = if self.scheduler_grant_chain() {
                inherited.as_deref().unwrap_or(&state.request_id)
            } else {
                &self.execution_info().workflow_id
            };
            super::scheduler_token(self.namespace().id(), key, &nexus.header)?;
            result.push(common::Callback {
                links: callback.links.clone(),
                variant: Some(common::callback::Variant::Nexus(common::callback::Nexus {
                    url: nexus.url.clone(),
                    header: nexus.header.clone(),
                })),
            });
        }
        Ok(result)
    }

    pub(in crate::workflow::mutable_state) fn checked_callbacks(
        &self,
    ) -> Result<BTreeMap<String, Stored<CallbackState>>> {
        if self.chasm_nodes.contains_key("Updates") {
            return self.checked_update_callbacks();
        }
        let mut callbacks = BTreeMap::new();
        let root = self.chasm_nodes.get("").ok_or_else(unsupported)?;
        let map = self.chasm_nodes.get("Callbacks").ok_or_else(unsupported)?;

        let root_data: Stored<WorkflowState> =
            Stored::from_blob(root.data.as_ref().ok_or_else(unsupported)?).map_err(invalid)?;
        let plain = ChasmComponentAttributes {
            type_id: workflow_archetype_id(),
            ..Default::default()
        };
        if self.chasm_nodes.len() < 3
            || self
                .chasm_nodes
                .values()
                .any(|n| n.metadata.has_unknown_fields())
            || root_data.has_unknown_fields()
            || !matches!(&root.metadata.attributes, Some(Attributes::ComponentAttributes(a)) if a == &plain)
            || !matches!(
                map.metadata.attributes,
                Some(Attributes::CollectionAttributes(_))
            )
            || map.data.is_some()
        {
            return Err(unsupported());
        }
        for (path, node) in &self.chasm_nodes {
            if path.is_empty() || path == "Callbacks" {
                continue;
            }
            let names = temporal_chasm::path::decode(path)?;
            let [collection, key] = names.as_slice() else {
                return Err(unsupported());
            };
            if collection != "Callbacks"
                || key.is_empty()
                || temporal_chasm::path::encode(&names, true)? != *path
            {
                return Err(unsupported());
            }
            let state = self.workflow_callback(key)?.ok_or_else(unsupported)?;
            if state.has_unknown_fields() || state.attempt < 0 {
                return Err(unsupported());
            }
            if destination(&state)? == temporal_chasm::nexus::NEXUS_COMPLETION_HANDLER_URL {
                let Some(Variant::Nexus(nexus)) =
                    state.callback.as_ref().and_then(|c| c.variant.as_ref())
                else {
                    return Err(unsupported());
                };
                if self.chasm_nodes.len() != 3 || key != &format!("{}-0", state.request_id) {
                    return Err(unsupported());
                }
                // A migrated workflow can carry a callback attached by Go via
                // USE_EXISTING. Only accept persisted options-update registrations.
                let attached = self
                    .execution_state()
                    .request_ids
                    .get(&state.request_id)
                    .is_some_and(|r| {
                        r.event_type == EventType::WorkflowExecutionOptionsUpdated as i32
                    });
                #[cfg(feature = "eval-scheduler-chain")]
                let manual =
                    temporal_chasm::scheduler::outbound::manual_request_id(&state.request_id);
                #[cfg(not(feature = "eval-scheduler-chain"))]
                let manual = false;
                let enabled = cfg!(feature = "eval-scheduler-delivery")
                    && (state.request_id.starts_with("sched-auto-") || manual);
                let inherited = self.inherited_scheduler_id(&state.request_id, &nexus.header);
                // A Go or Rust manual start persists the registration under
                // the workflow start request ID. Never admit a token on shape alone.
                let started = self
                    .execution_state()
                    .request_ids
                    .get(&state.request_id)
                    .is_some_and(|r| r.event_type == EventType::WorkflowExecutionStarted as i32)
                    && (temporal_chasm::scheduler::manual_request_id(&state.request_id)
                        || state
                            .request_id
                            .strip_prefix("sched-auto-")
                            .is_some_and(|v| uuid::Uuid::parse_str(v).is_ok()));
                if !started && !attached && !enabled && inherited.is_none() {
                    return Err(unsupported());
                }
                super::scheduler_token(
                    self.namespace().id(),
                    inherited.as_deref().unwrap_or(&state.request_id),
                    &nexus.header,
                )?;
            }
            let Some(Attributes::ComponentAttributes(attrs)) = &node.metadata.attributes else {
                return Err(unsupported());
            };
            validate_tasks(attrs, &state)?;
            callbacks.insert(path.clone(), state);
        }
        Ok(callbacks)
    }

    pub(super) fn apply_callback_event(
        &mut self,
        key: &str,
        path: String,
        event: CallbackEvent<'_>,
        workflow_task: bool,
        mut state: Stored<CallbackState>,
        mut node: temporal_persistence::manager::execution::ChasmNode,
    ) -> Result<bool> {
        let initial = node.metadata.initial_versioned_transition;
        let mut last = node.metadata.last_update_versioned_transition;
        let Some(Attributes::ComponentAttributes(attrs)) = &mut node.metadata.attributes else {
            return Err(unsupported());
        };
        if workflow_task {
            if state.status() != CallbackStatus::Standby {
                return Err(unsupported());
            }
            if self.is_running()
                || (self.scheduler_grant_chain()
                    && (self.execution_state().status() == Status::ContinuedAsNew
                        || (self.execution_state().status() == Status::Failed
                            && self.execution_info().has_retry_policy))
                    && self.execution_info().cron_schedule.is_empty()
                    && !self.execution_info().new_execution_run_id.is_empty()
                    && destination(&state)? == temporal_chasm::nexus::NEXUS_COMPLETION_HANDLER_URL)
            {
                self.callback_workflow_task = true;
                return Ok(true);
            }
            let status = self.execution_state().status();
            let scheduler_termination = cfg!(feature = "eval-scheduler-chain")
                && status == Status::Terminated
                && self
                    .execution_info()
                    .workflow_id
                    .starts_with("chain-timers-terminate-")
                && state.request_id.starts_with("sched-auto-");
            if status != Status::Completed
                && !((scheduler_termination
                    || matches!(status, Status::Failed | Status::Canceled | Status::TimedOut))
                    && destination(&state)? == temporal_chasm::nexus::NEXUS_COMPLETION_HANDLER_URL)
            {
                return Err(unsupported());
            }
        }
        let regenerate = matches!(event, CallbackEvent::Regenerate);
        match event {
            CallbackEvent::Schedule if state.status() == CallbackStatus::Standby => {
                state.status = CallbackStatus::Scheduled as i32;
            }
            CallbackEvent::Resume { attempt, now }
                if state.status() == CallbackStatus::BackingOff
                    && attempt == state.attempt
                    && state
                        .next_attempt_schedule_time
                        .is_some_and(|at| time_value(Some(&at)) <= now) =>
            {
                state.status = CallbackStatus::Scheduled as i32;
                state.next_attempt_schedule_time = None;
            }
            CallbackEvent::Failed { task, at, .. } | CallbackEvent::Succeeded { task, at } => {
                if task.path.last().map(String::as_str) != Some(key)
                    || temporal_chasm::path::encode(&task.path, true)? != path
                    || self.validate_callback_invocation(task)? != Validation::Current
                {
                    return Ok(false);
                }
                state.attempt = state.attempt.checked_add(1).ok_or_else(unsupported)?;
                state.last_attempt_complete_time = Some(to_proto_timestamp(at));
                if let CallbackEvent::Failed {
                    message, retry_at, ..
                } = event
                {
                    state.status = if retry_at.is_some() {
                        CallbackStatus::BackingOff
                    } else {
                        CallbackStatus::Failed
                    } as i32;
                    state.next_attempt_schedule_time = retry_at.map(to_proto_timestamp);
                    state.last_attempt_failure = Some(Failure {
                        message,
                        failure_info: Some(FailureInfo::ApplicationFailureInfo(
                            ApplicationFailureInfo {
                                non_retryable: retry_at.is_none(),
                                ..Default::default()
                            },
                        )),
                        ..Default::default()
                    });
                } else {
                    state.status = CallbackStatus::Succeeded as i32;
                    state.last_attempt_failure = None;
                }
            }
            CallbackEvent::Regenerate => {
                let Some(task) = attrs
                    .side_effect_tasks
                    .iter_mut()
                    .chain(&mut attrs.pure_tasks)
                    .next()
                else {
                    return Ok(false);
                };
                if task.physical_task_status != 0 {
                    return Ok(false);
                }
                if state.status() == CallbackStatus::Scheduled {
                    task.physical_task_status = 1;
                }
            }
            _ => return Ok(false),
        }
        if !regenerate {
            let vt = VersionedTransition {
                namespace_failover_version: self.current_version(),
                transition_count: self.next_transition_count(),
            };
            last = Some(vt);
            attrs.side_effect_tasks.clear();
            attrs.pure_tasks.clear();
            if matches!(
                state.status(),
                CallbackStatus::Scheduled | CallbackStatus::BackingOff
            ) {
                let mut task = logical(&state, vt)?;
                task.versioned_transition_offset = self.chasm_updates.len() as i64 + 1;
                if state.status() == CallbackStatus::Scheduled {
                    attrs.side_effect_tasks.push(task);
                } else {
                    task.physical_task_status = 0;
                    attrs.pure_tasks.push(task);
                }
            }
            node.data = Some(state.to_blob().map_err(invalid)?);
        }
        let archetype_id = workflow_archetype_id();
        if let Some(t) = attrs.side_effect_tasks.first() {
            let info = ChasmTaskInfo {
                component_initial_versioned_transition: initial,
                component_last_update_versioned_transition: last,
                path: temporal_chasm::path::decode(&path)?,
                type_id: t.type_id,
                data: t.data.clone(),
                archetype_id,
                task_versioned_transition: t.versioned_transition,
                task_versioned_transition_offset: t.versioned_transition_offset,
            };
            let task = Chasm {
                category: Category::OUTBOUND,
                destination: t.destination.clone(),
                info,
                outbound_task_group: "callback.invoke".into(),
            };
            self.add_task(self.new_task(time::ZERO, TaskKind::Chasm(Box::new(task))));
        }
        node.metadata.last_update_versioned_transition = last;
        self.chasm_nodes.insert(path.clone(), node);
        self.chasm_updates.insert(path);
        self.callback_regeneration = regenerate;
        Ok(true)
    }
}

impl MutableState {
    // Go materializes only the earliest logical pure task across the tree.
    fn arm_callback_timer(&mut self) -> Result<()> {
        let next = self
            .chasm_nodes
            .iter()
            .filter_map(|(path, node)| {
                let Some(Attributes::ComponentAttributes(attrs)) = &node.metadata.attributes else {
                    return None;
                };
                let task = attrs.pure_tasks.first()?;
                let vt = task.versioned_transition.unwrap_or_default();
                Some((
                    time_value(task.scheduled_time.as_ref()),
                    vt.namespace_failover_version,
                    vt.transition_count,
                    task.versioned_transition_offset,
                    path.clone(),
                ))
            })
            .min();
        let Some((when, _, _, _, path)) = next else {
            return Ok(());
        };
        let node = self.chasm_nodes.get_mut(&path).ok_or_else(unsupported)?;
        let Some(Attributes::ComponentAttributes(attrs)) = &mut node.metadata.attributes else {
            return Err(unsupported());
        };
        let task = &mut attrs.pure_tasks[0];
        if task.physical_task_status == 0 {
            task.physical_task_status = 1;
            self.chasm_updates.insert(path);
            self.add_task(self.new_task(
                when,
                TaskKind::ChasmPure {
                    archetype_id: workflow_archetype_id(),
                },
            ));
        }
        Ok(())
    }

    #[cfg(feature = "eval-scheduler-chain")]
    pub(crate) fn prepare_scheduler_overlap(&mut self) -> Result<()> {
        let callbacks = self.checked_callbacks()?;
        if callbacks.len() != 1 || self.chasm_nodes.len() != 3 {
            return Err(unsupported());
        }
        let callback = callbacks.values().next().ok_or_else(unsupported)?;
        if !callback.request_id.starts_with("sched-auto-")
            || destination(callback)? != temporal_chasm::nexus::NEXUS_COMPLETION_HANDLER_URL
        {
            return Err(unsupported());
        }
        self.prepare_callback_workflow_task()
    }

    pub(crate) fn prepare_callback_workflow_task(&mut self) -> Result<()> {
        if !self.chasm_nodes.keys().any(|p| p.starts_with("Callbacks#")) {
            return Ok(());
        }
        let mut callbacks = self.checked_callbacks()?;
        callbacks.retain(|path, _| path.starts_with("Callbacks#"));
        if self.new_chasm_root.is_some()
            || (!self.chasm_updates.is_empty() && !self.chasm_nodes.contains_key("Updates"))
            || callbacks
                .values()
                .any(|cb| cb.status() != CallbackStatus::Standby)
        {
            return Err(unsupported());
        }
        for (path, cb) in callbacks {
            let key = temporal_chasm::path::decode(&path)?
                .pop()
                .ok_or_else(unsupported)?;
            let node = self.chasm_nodes[&path].clone();
            self.apply_callback_event(&key, path, CallbackEvent::Schedule, true, cb, node)?;
        }
        Ok(())
    }

    pub(crate) fn resume_callback_timers(&mut self, visibility: Time, now: Time) -> Result<bool> {
        if self.is_dirty()
            || self.is_state_dirty()
            || self.new_chasm_root.is_some()
            || !self.chasm_updates.is_empty()
        {
            return Err(invalid("callback transaction must start clean"));
        }
        let callbacks = self.checked_callbacks()?;
        let due = |cb: &CallbackState| {
            cb.next_attempt_schedule_time
                .as_ref()
                .map(|at| time_value(Some(at)))
        };
        let earliest = callbacks.values().filter_map(|cb| due(cb)).min();
        let Some(first) = earliest else {
            return Ok(false);
        };
        // Shard assignment rounds up to the next millisecond and can advance
        // beyond the queue cursor. Only an earlier key belongs to a stale timer.
        if first > visibility {
            return Ok(false);
        }
        if first > now {
            return Err(Error::unavailable("callback timer not due"));
        }
        for (path, cb) in callbacks {
            if due(&cb).is_none_or(|at| at > now) {
                continue;
            }
            let key = temporal_chasm::path::decode(&path)?
                .pop()
                .ok_or_else(unsupported)?;
            let node = self.chasm_nodes[&path].clone();
            let event = CallbackEvent::Resume {
                attempt: cb.attempt,
                now,
            };
            self.apply_callback_event(&key, path, event, false, cb, node)?;
        }
        self.arm_callback_timer()?;
        Ok(!self.chasm_updates.is_empty())
    }
}
