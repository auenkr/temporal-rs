use temporal_chasm::path::{decode as names, encode as path};
use temporal_chasm::type_id::workflow_archetype_id;
use temporal_persistence::manager::execution::ChasmNode;
use temporal_persistence::serialization::encode;
use temporal_proto::temporal::server::api::persistence::v1::{
    ChasmComponentAttributes, ChasmNodeMetadata,
};
use temporal_proto::temporal::server::chasm::lib::workflow::proto::v1::{
    CallbackAttachmentEventReference, UpdateState, WorkflowState,
};

use super::super::chasm::StartCallbacks;
use super::*;

fn unsupported() -> Error {
    Error::NotPorted("unsupported update callback tree")
}

fn component(type_id: u32) -> Attributes {
    Attributes::ComponentAttributes(ChasmComponentAttributes {
        type_id,
        ..Default::default()
    })
}

impl MutableState {
    pub(crate) fn validate_update_registration(
        &self,
        request: &temporal_proto::temporal::api::update::v1::Request,
    ) -> Result<()> {
        self.check_update_registration()?;
        let callbacks = &request.completion_callbacks;
        let count = self.settings.callback_max_count;
        if callbacks.len() as i64 > count {
            return Err(ServiceError::failed_precondition(format!(
                "cannot attach more than {count} callbacks to an execution (0 callbacks already attached)"
            )).into());
        }
        let size = callbacks
            .iter()
            .map(prost::Message::encoded_len)
            .sum::<usize>();
        let limit = self.settings.callback_max_size;
        if size as i64 > limit {
            return Err(ServiceError::failed_precondition(format!(
                "cannot attach more than {limit} bytes of callbacks to an execution (0 bytes already attached, {size} more requested)"
            )).into());
        }
        let registration =
            StartCallbacks::new(self.namespace().id(), &request.request_id, None, callbacks)?;
        for (_, state) in registration.children {
            if destination(&state)? == temporal_chasm::nexus::NEXUS_COMPLETION_HANDLER_URL {
                return Err(unsupported());
            }
        }
        Ok(())
    }

    pub(in crate::workflow::mutable_state) fn checked_update_callbacks(
        &self,
    ) -> Result<BTreeMap<String, Stored<CallbackState>>> {
        let mut callbacks = BTreeMap::new();
        for (key, node) in &self.chasm_nodes {
            if node.metadata.has_unknown_fields() {
                return Err(unsupported());
            }
            let parts = names(key)?;
            let attrs = node.metadata.attributes.as_ref().ok_or_else(unsupported)?;
            match parts.as_slice() {
                [] if attrs == &component(workflow_archetype_id()) => {
                    let root: Stored<WorkflowState> =
                        Stored::from_blob(node.data.as_ref().ok_or_else(unsupported)?)
                            .map_err(invalid)?;
                    if root.has_unknown_fields() {
                        return Err(unsupported());
                    }
                }
                [updates] | [updates, _, _] if updates == "Updates" => {
                    if !matches!(attrs, Attributes::CollectionAttributes(_))
                        || node.data.is_some()
                        || (parts.len() == 3 && parts[2] != "Callbacks")
                        || path(&parts, false)? != *key
                    {
                        return Err(unsupported());
                    }
                }
                [updates, id] if updates == "Updates" => {
                    let update: Stored<UpdateState> =
                        Stored::from_blob(node.data.as_ref().ok_or_else(unsupported)?)
                            .map_err(invalid)?;
                    if attrs != &component(generate_type_id("workflow.update"))
                        || update.has_unknown_fields()
                        || update.update_id != *id
                        || update.rejection_failure.is_some()
                        || path(&parts, true)? != *key
                    {
                        return Err(unsupported());
                    }
                }
                [updates, id, collection, _]
                    if updates == "Updates" && collection == "Callbacks" =>
                {
                    let Attributes::ComponentAttributes(attrs) = attrs else {
                        return Err(unsupported());
                    };
                    let state = self.callback_at(key)?.ok_or_else(unsupported)?;
                    if state.has_unknown_fields()
                        || state.attempt < 0
                        || path(&parts, true)? != *key
                        || !self
                            .chasm_nodes
                            .contains_key(&path(&["Updates", id], true)?)
                        || !self.chasm_nodes.contains_key(&path(&parts[..3], false)?)
                        || destination(&state)?
                            == temporal_chasm::nexus::NEXUS_COMPLETION_HANDLER_URL
                    {
                        return Err(unsupported());
                    }
                    mutation::validate_tasks(attrs, &state)?;
                    callbacks.insert(key.clone(), state);
                }
                _ => return Err(unsupported()),
            }
        }
        if !self.chasm_nodes.contains_key("") || callbacks.is_empty() {
            return Err(unsupported());
        }
        Ok(callbacks)
    }

    pub(crate) fn has_update_attachment(&self, id: &str, request: &str) -> Result<bool> {
        let Some(node) = self.chasm_nodes.get(&path(&["Updates", id], true)?) else {
            return Ok(false);
        };
        let update: Stored<UpdateState> =
            Stored::from_blob(node.data.as_ref().ok_or_else(unsupported)?).map_err(invalid)?;
        Ok(update
            .callback_attachment_event_references
            .contains_key(request))
    }

    pub(crate) fn check_update_registration(&self) -> Result<()> {
        self.check_chasm_write()?;
        if self.chasm_nodes.len() != 1 {
            return Err(unsupported());
        }
        Ok(())
    }

    pub(in crate::workflow::mutable_state) fn register_update_callbacks(
        &mut self,
        event: &HistoryEvent,
        id: &str,
        request: &str,
        callbacks: &[common::Callback],
    ) -> Result<()> {
        if self.has_update_attachment(id, request)? {
            return Ok(());
        }
        self.check_update_registration()?;
        let registration =
            StartCallbacks::new(self.namespace().id(), request, event.event_time, callbacks)?;
        let transition = Some(VersionedTransition {
            namespace_failover_version: self.current_version(),
            transition_count: self.next_transition_count(),
        });
        let root = self.chasm_nodes.get_mut("").ok_or_else(unsupported)?;
        root.data = Some(encode(&registration.state));
        root.metadata.last_update_versioned_transition = transition;
        self.chasm_updates.insert(String::new());
        let mut add = |key: String, attrs, data| {
            let node = ChasmNode {
                metadata: Stored::new(ChasmNodeMetadata {
                    attributes: Some(attrs),
                    initial_versioned_transition: transition,
                    last_update_versioned_transition: transition,
                }),
                data,
            };
            self.chasm_updates.insert(key.clone());
            self.chasm_nodes.insert(key, node);
        };
        let collection = Attributes::CollectionAttributes(Default::default());
        add("Updates".to_owned(), collection.clone(), None);
        let reference = CallbackAttachmentEventReference {
            event_id: event.event_id,
            event_type: event.event_type,
        };
        let update = UpdateState {
            update_id: id.to_owned(),
            callback_attachment_event_references: [(request.to_owned(), reference)].into(),
            ..Default::default()
        };
        add(
            path(&["Updates", id], true)?,
            component(generate_type_id("workflow.update")),
            Some(encode(&update)),
        );
        add(
            path(&["Updates", id, "Callbacks"], false)?,
            collection,
            None,
        );
        for (key, state) in registration.children {
            let child = names(&key)?.pop().ok_or_else(unsupported)?;
            add(
                path(&["Updates", id, "Callbacks", &child], true)?,
                component(generate_type_id("callback.callback")),
                Some(encode(&state)),
            );
        }
        Ok(())
    }

    pub(in crate::workflow::mutable_state) fn schedule_update_callbacks(
        &mut self,
        id: &str,
    ) -> Result<()> {
        if !self.chasm_nodes.contains_key("Updates") {
            return Ok(());
        }
        for (path, state) in self.checked_update_callbacks()? {
            let parts = names(&path)?;
            if parts[1] != id || state.status() != CallbackStatus::Standby {
                continue;
            }
            let node = self.chasm_nodes[&path].clone();
            self.apply_callback_event(
                &parts[3],
                path,
                CallbackEvent::Schedule,
                false,
                state,
                node,
            )?;
        }
        Ok(())
    }
}
