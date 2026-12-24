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

fn destination(state: &CallbackState) -> Result<String> {
    match state.callback.as_ref().and_then(|cb| cb.variant.as_ref()) {
        Some(Variant::Nexus(nexus)) => {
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

fn validate_tasks(attrs: &ChasmComponentAttributes, state: &CallbackState) -> Result<()> {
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
    /// One workflow callback per tree. The invocation and its completion are fenced by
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
            || self.callback_update.is_some()
        {
            return Err(invalid("callback transaction must start clean"));
        }
        let path = temporal_chasm::path::encode(&["Callbacks", key], true)?;
        let state = self.checked_callback(key)?;
        let node = self.chasm_nodes[&path].clone();
        self.apply_callback_event(key, path, event, workflow_task, state, node)
    }

    pub(crate) fn checked_callback(&self, key: &str) -> Result<Stored<CallbackState>> {
        let path = temporal_chasm::path::encode(&["Callbacks", key], true)?;
        let state = self.workflow_callback(key)?.ok_or_else(unsupported)?;
        let root = self.chasm_nodes.get("").ok_or_else(unsupported)?;
        let map = self.chasm_nodes.get("Callbacks").ok_or_else(unsupported)?;
        let node = &self.chasm_nodes[&path];
        let root_data: Stored<WorkflowState> =
            Stored::from_blob(root.data.as_ref().ok_or_else(unsupported)?).map_err(invalid)?;
        let plain = ChasmComponentAttributes {
            type_id: workflow_archetype_id(),
            ..Default::default()
        };
        if self.chasm_nodes.len() != 3
            || self
                .chasm_nodes
                .values()
                .any(|n| n.metadata.has_unknown_fields())
            || root_data.has_unknown_fields()
            || state.has_unknown_fields()
            || !matches!(&root.metadata.attributes, Some(Attributes::ComponentAttributes(a)) if a == &plain)
            || !matches!(
                map.metadata.attributes,
                Some(Attributes::CollectionAttributes(_))
            )
            || map.data.is_some()
            || state.attempt < 0
        {
            return Err(unsupported());
        }
        destination(&state)?;
        let Some(Attributes::ComponentAttributes(attrs)) = &node.metadata.attributes else {
            return Err(unsupported());
        };
        validate_tasks(attrs, &state)?;
        Ok(state)
    }

    fn apply_callback_event(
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
            if self.is_running() {
                self.callback_workflow_task = true;
                return Ok(true);
            }
            if self.execution_state().status() != Status::Completed {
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
                if task.path.get(1).map(String::as_str) != Some(key)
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
                task.physical_task_status = 1;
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
            match state.status() {
                CallbackStatus::Scheduled => attrs.side_effect_tasks.push(logical(&state, vt)?),
                CallbackStatus::BackingOff => attrs.pure_tasks.push(logical(&state, vt)?),
                _ => {}
            }
            node.data = Some(state.to_blob().map_err(invalid)?);
        }
        let archetype_id = workflow_archetype_id();
        if let Some(t) = attrs.side_effect_tasks.first() {
            let info = ChasmTaskInfo {
                component_initial_versioned_transition: initial,
                component_last_update_versioned_transition: last,
                path: vec!["Callbacks".into(), key.into()],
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
        if let Some(t) = attrs.pure_tasks.first() {
            let when = time_value(t.scheduled_time.as_ref());
            self.add_task(self.new_task(when, TaskKind::ChasmPure { archetype_id }));
        }
        node.metadata.last_update_versioned_transition = last;
        self.chasm_nodes.insert(path.clone(), node);
        self.callback_update = Some(path);
        self.callback_regeneration = regenerate;
        Ok(true)
    }
}

impl MutableState {
    pub(crate) fn single_callback_key(&self) -> Result<Option<String>> {
        let Some(path) = self
            .chasm_nodes
            .keys()
            .find(|p| p.starts_with("Callbacks#"))
        else {
            return Ok(None);
        };
        let names = temporal_chasm::path::decode(path)?;
        match names.as_slice() {
            [collection, key] if collection == "Callbacks" => Ok(Some(key.clone())),
            _ => Err(unsupported()),
        }
    }

    pub(crate) fn prepare_callback_workflow_task(&mut self) -> Result<()> {
        if let Some(key) = self.single_callback_key()? {
            self.stage_callback(&key, CallbackEvent::Schedule, true)?;
        }
        Ok(())
    }
}
