//! Persisted callback components and guarded lifecycle transactions.

mod mutation;
mod update;
pub use mutation::CallbackEvent;
pub(super) use mutation::destination;

use temporal_chasm::transition_history::compare;
use temporal_chasm::type_id::generate_type_id;
use temporal_persistence::blob::DataBlob;
use temporal_persistence::serialization::decode;
use temporal_proto::temporal::api::common::v1 as common;
use temporal_proto::temporal::api::workflow::v1::{CallbackInfo, callback_info};
use temporal_proto::temporal::server::api::persistence::v1::{
    ChasmTaskInfo, chasm_node_metadata::Attributes,
};
use temporal_proto::temporal::server::chasm::lib::callbacks::proto::v1::{
    BackoffTask, CallbackState, CallbackStatus, InvocationTask,
};

use super::*;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Validation {
    Missing,
    InvalidAttempt,
    Current,
}

fn invalid(error: impl ToString) -> Error {
    Error::internal(error.to_string())
}

fn task_blob(data: Option<&common::DataBlob>) -> Result<DataBlob> {
    match data {
        Some(d) if !d.data.is_empty() => DataBlob::try_from(d.clone()).map_err(invalid),
        _ => Ok(DataBlob::proto3(Vec::new())),
    }
}

impl MutableState {
    /// Only an existing start can establish this replay decision. An options
    /// update or another scheduler generation cannot authorize a registration.
    #[cfg(feature = "eval-scheduler-chain")]
    pub(crate) fn scheduler_registration_matches(
        &self,
        request_id: &str,
        callbacks: &[common::Callback],
    ) -> Result<bool> {
        let execution = self.execution_state();
        if !self.is_running()
            || execution.create_request_id != request_id
            || !execution.request_ids.get(request_id).is_some_and(|info| {
                info.event_type
                    == temporal_proto::temporal::api::enums::v1::EventType::WorkflowExecutionStarted
                        as i32
            })
            || self.chasm_nodes.len() != 3
        {
            return Ok(false);
        }
        let stored = self.checked_callbacks()?;
        let Some(cb) = stored.values().next() else {
            return Ok(false);
        };
        let Some(callback) = &cb.callback else {
            return Ok(false);
        };
        if stored.len() != 1
            || cb.request_id != request_id
            || cb.status() != CallbackStatus::Standby
            || destination(cb)? != temporal_chasm::nexus::NEXUS_COMPLETION_HANDLER_URL
        {
            return Ok(false);
        }
        let original = temporal_chasm::callback::to_api(callback)?;
        if callbacks == std::slice::from_ref(&original) {
            return Ok(true);
        }
        // Go's Node.structuredRef includes the last execution transition.
        // A Rust sender reconstructs the same root without that watermark.
        // Derive the only alternate encoding from storage, never the caller.
        let Some(common::callback::Variant::Nexus(nexus)) = original.variant else {
            return Ok(false);
        };
        if nexus.header.len() != 1 || !original.links.is_empty() {
            return Ok(false);
        }
        let token = scheduler_token(self.namespace().id(), request_id, &nexus.header)?;
        let mut root =
            temporal_chasm::component_ref::ComponentRef::deserialize(&token.component_ref)?;
        root.execution_last_update = None;
        let canonical =
            temporal_chasm::nexus::generate_callback(root.serialize(), request_id, true);
        Ok(callbacks == [canonical])
    }

    /// Describe only workflow-close registrations. Update callbacks have a different
    /// trigger, and scheduler completion credentials must stay internal.
    pub(crate) fn describe_workflow_callbacks(&self) -> Result<Vec<CallbackInfo>> {
        if !self.chasm_nodes.contains_key("Callbacks") {
            return Ok(Vec::new());
        }
        let mut result = Vec::new();
        for (path, cb) in self.checked_callbacks()? {
            if !path.starts_with("Callbacks#")
                || destination(&cb)? == temporal_chasm::nexus::NEXUS_COMPLETION_HANDLER_URL
            {
                continue;
            }
            let (status, reason) = temporal_chasm::callback::api_state(&cb, |_| false)?;
            result.push(CallbackInfo {
                callback: cb
                    .callback
                    .as_ref()
                    .map(temporal_chasm::callback::to_api)
                    .transpose()?,
                trigger: Some(callback_info::Trigger {
                    variant: Some(callback_info::trigger::Variant::WorkflowClosed(
                        callback_info::WorkflowClosed {},
                    )),
                }),
                registration_time: cb.registration_time,
                state: status.into(),
                blocked_reason: reason.into(),
                request_id: cb.request_id.clone(),
                attempt: cb.attempt,
                last_attempt_complete_time: cb.last_attempt_complete_time,
                last_attempt_failure: cb.last_attempt_failure.clone(),
                next_attempt_schedule_time: cb.next_attempt_schedule_time,
            });
        }
        Ok(result)
    }

    /// An explicit lookup can distinguish an absent callback from a future component type.
    /// The original blob, including all unknown fields, stays in the mutable state.
    pub fn workflow_callback(&self, key: &str) -> Result<Option<Stored<CallbackState>>> {
        let path = temporal_chasm::path::encode(&["Callbacks", key], true)?;
        self.callback_at(&path)
    }

    fn callback_at(&self, path: &str) -> Result<Option<Stored<CallbackState>>> {
        let Some(node) = self.chasm_nodes.get(path) else {
            return Ok(None);
        };
        let Some(Attributes::ComponentAttributes(attrs)) = &node.metadata.attributes else {
            return Err(Error::NotPorted("unknown callback node kind"));
        };
        if attrs.type_id != generate_type_id("callback.callback") {
            return Err(Error::NotPorted("unknown callback component"));
        }
        let data = node
            .data
            .as_ref()
            .ok_or_else(|| invalid("missing callback data"))?;
        Stored::from_blob(data).map(Some).map_err(invalid)
    }

    /// Mirror Go's structural check separately from the component's attempt check.
    pub fn validate_callback_invocation(&self, info: &ChasmTaskInfo) -> Result<Validation> {
        if info.type_id != generate_type_id("callback.invoke") {
            return Err(Error::NotPorted("unknown callback task"));
        }
        match info.path.as_slice() {
            [collection, _] if collection == "Callbacks" => {}
            [updates, _, collection, _] if updates == "Updates" && collection == "Callbacks" => {}
            _ => return Err(Error::NotPorted("unknown callback collection")),
        }
        let path = temporal_chasm::path::encode(&info.path, true)?;
        let Some(node) = self.chasm_nodes.get(&path) else {
            return Ok(Validation::Missing);
        };
        if !compare(
            info.component_initial_versioned_transition.as_ref(),
            node.metadata.initial_versioned_transition.as_ref(),
        )
        .is_eq()
        {
            return Ok(Validation::Missing);
        }
        let Some(Attributes::ComponentAttributes(attrs)) = &node.metadata.attributes else {
            return Err(Error::NotPorted("unknown callback node kind"));
        };
        let data = if let Some(id) = &info.task_versioned_transition {
            let Some(task) = attrs.side_effect_tasks.iter().find(|task| {
                compare(task.versioned_transition.as_ref(), Some(id)).is_eq()
                    && task.versioned_transition_offset == info.task_versioned_transition_offset
            }) else {
                return Ok(Validation::Missing);
            };
            if task.type_id != info.type_id {
                return Err(Error::NotPorted("mismatched callback task type"));
            }
            task.data.as_ref()
        } else {
            // Old physical tasks predate logical identity fields.
            info.data.as_ref()
        };
        let task: InvocationTask = decode(&task_blob(data)?).map_err(invalid)?;
        let state = self
            .callback_at(&path)?
            .ok_or_else(|| invalid("missing callback"))?;
        Ok(
            if state.status == CallbackStatus::Scheduled as i32 && state.attempt == task.attempt {
                Validation::Current
            } else {
                Validation::InvalidAttempt
            },
        )
    }

    pub fn validate_callback_backoff(&self, key: &str, task: &BackoffTask) -> Result<bool> {
        Ok(self.workflow_callback(key)?.is_some_and(|state| {
            state.status == CallbackStatus::BackingOff as i32 && state.attempt == task.attempt
        }))
    }
}

/// Do not relax a scheduler reference to the current run. The same checks
/// apply at registration and when a new owner loads a persisted callback.
pub(crate) fn scheduler_token(
    namespace_id: &str,
    request_id: &str,
    headers: &std::collections::BTreeMap<String, String>,
) -> Result<temporal_proto::temporal::server::api::token::v1::NexusOperationCompletion> {
    let invalid = || Error::invalid_argument("invalid scheduler callback");
    let token = headers.get("temporal-callback-token").ok_or_else(invalid)?;
    let (bytes, id) = temporal_chasm::nexus::unpack_callback_token(token).map_err(|_| invalid())?;
    let reference =
        temporal_chasm::component_ref::ComponentRef::deserialize(&bytes).map_err(|_| invalid())?;
    if id.is_empty()
        || id != request_id
        || reference.key.namespace_id != namespace_id
        || reference.key.run_id.is_empty()
        || !reference.path.is_empty()
        || reference.archetype_id != temporal_chasm::scheduler::archetype()
    {
        return Err(invalid());
    }
    Ok(
        temporal_proto::temporal::server::api::token::v1::NexusOperationCompletion {
            component_ref: bytes,
            request_id: id,
            ..Default::default()
        },
    )
}
