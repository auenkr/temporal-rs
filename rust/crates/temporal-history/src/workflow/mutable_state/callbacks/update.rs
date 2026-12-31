use temporal_chasm::path::{decode as names, encode as path};
use temporal_chasm::type_id::workflow_archetype_id;
use temporal_persistence::manager::execution::ChasmNode;
use temporal_persistence::serialization::encode;
use temporal_proto::temporal::api::failure::v1::Failure;
use temporal_proto::temporal::server::api::persistence::v1::{
    ChasmComponentAttributes, ChasmNodeMetadata,
};
use temporal_proto::temporal::server::chasm::lib::workflow::proto::v1::{
    CallbackAttachmentEventReference, UpdateState, WorkflowState,
};

use super::super::chasm::StartCallbacks;
use super::*;
use crate::workflow::update::CallbackAddition;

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
        pending: &[CallbackAddition],
    ) -> Result<()> {
        self.check_update_registration()?;
        let mut usage = if self.new_chasm_root.is_some() && self.chasm_nodes.is_empty() {
            self.start_callbacks
                .as_ref()
                .and_then(|start| start.state.callback_metadata)
        } else {
            self.callback_root()?.callback_metadata
        }
        .unwrap_or_default();
        let mut seen = BTreeSet::new();
        for held in pending {
            if !seen.insert((&held.update_id, &held.request_id))
                || self.has_update_attachment(&held.update_id, &held.request_id)?
            {
                continue;
            }
            usage.total_callbacks_count += held.callbacks.len() as i64;
            for callback in &held.callbacks {
                usage.total_callbacks_size += prost::Message::encoded_len(callback) as i64;
            }
        }
        let existing = usage.total_callbacks_count;
        let bytes = usage.total_callbacks_size;
        let callbacks = &request.completion_callbacks;
        let count = self.settings.callback_max_count;
        if existing + callbacks.len() as i64 > count {
            return Err(ServiceError::failed_precondition(format!(
                "cannot attach more than {count} callbacks to an execution ({existing} callbacks already attached)"
            )).into());
        }
        let size = callbacks
            .iter()
            .map(prost::Message::encoded_len)
            .sum::<usize>();
        let limit = self.settings.callback_max_size;
        if bytes + size as i64 > limit {
            return Err(ServiceError::failed_precondition(format!(
                "cannot attach more than {limit} bytes of callbacks to an execution ({bytes} bytes already attached, {size} more requested)"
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
                [collection] if collection == "Callbacks" => {
                    if !matches!(attrs, Attributes::CollectionAttributes(_)) || node.data.is_some()
                    {
                        return Err(unsupported());
                    }
                }
                [collection, _] if collection == "Callbacks" => {
                    let Attributes::ComponentAttributes(attrs) = attrs else {
                        return Err(unsupported());
                    };
                    let state = self.callback_at(key)?.ok_or_else(unsupported)?;
                    if state.has_unknown_fields()
                        || state.attempt < 0
                        || path(&parts, true)? != *key
                        || !self.chasm_nodes.contains_key("Callbacks")
                        || destination(&state)?
                            == temporal_chasm::nexus::NEXUS_COMPLETION_HANDLER_URL
                    {
                        return Err(unsupported());
                    }
                    mutation::validate_tasks(attrs, &state)?;
                    callbacks.insert(key.clone(), state);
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

    pub(crate) fn callback_update(&self, id: &str) -> Result<Stored<UpdateState>> {
        let node = self
            .chasm_nodes
            .get(&path(&["Updates", id], true)?)
            .ok_or_else(unsupported)?;
        Stored::from_blob(node.data.as_ref().ok_or_else(unsupported)?).map_err(invalid)
    }

    pub(crate) fn reject_update_callbacks(
        &mut self,
        id: &str,
        failure: Option<&Failure>,
    ) -> Result<()> {
        if !self.settings.chasm_callbacks || !self.chasm_nodes.contains_key("Updates") {
            return Ok(());
        }
        let key = path(&["Updates", id], true)?;
        if !self.chasm_nodes.contains_key(&key) {
            return Ok(());
        }
        let mut update = self.callback_update(id)?;
        update.rejection_failure = failure.cloned();
        let transition = VersionedTransition {
            namespace_failover_version: self.current_version(),
            transition_count: self.next_transition_count(),
        };
        let node = self.chasm_nodes.get_mut(&key).ok_or_else(unsupported)?;
        node.data = Some(update.to_blob().map_err(invalid)?);
        node.metadata.last_update_versioned_transition = Some(transition);
        self.chasm_updates.insert(key);
        self.schedule_update_callbacks(Some(id))
    }

    /// Resolve a recorded callback link even if new registrations are disabled.
    pub(crate) fn update_attachment_event(
        &self,
        id: &str,
        request: &str,
    ) -> Result<Option<EventType>> {
        if self
            .chasm_nodes
            .contains_key(&path(&["Updates", id], true)?)
            && let Some(event) = self
                .callback_update(id)?
                .callback_attachment_event_references
                .get(request)
        {
            return Ok(Some(event.event_type()));
        }
        Ok(self
            .execution_state()
            .request_ids
            .get(request)
            .filter(|info| info.attach_time.is_none())
            .map(|info| info.event_type()))
    }

    pub(crate) fn has_update_attachment(&self, id: &str, request: &str) -> Result<bool> {
        if self
            .chasm_nodes
            .contains_key(&path(&["Updates", id], true)?)
            && self
                .callback_update(id)?
                .callback_attachment_event_references
                .contains_key(request)
        {
            return Ok(true);
        }
        // Older Go registrations may only have the callback child.
        let key = format!("{request}-0");
        Ok(self
            .chasm_nodes
            .contains_key(&path(&["Updates", id, "Callbacks", &key], true)?))
    }

    fn callback_root(&self) -> Result<Stored<WorkflowState>> {
        let root = self.chasm_nodes.get("").ok_or_else(unsupported)?;
        match &root.data {
            Some(data) => Stored::from_blob(data).map_err(invalid),
            None => Ok(Stored::new(WorkflowState::default())),
        }
    }

    fn check_update_registration(&self) -> Result<()> {
        if self.chasm_nodes.contains_key("Callbacks") || self.chasm_nodes.contains_key("Updates") {
            self.checked_update_callbacks()?;
        } else {
            self.check_chasm_write()?;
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
        let mut workflow = self.callback_root()?;
        let usage = workflow.callback_metadata.get_or_insert_default();
        let added = registration.state.callback_metadata.unwrap_or_default();
        usage.total_callbacks_count += added.total_callbacks_count;
        usage.total_callbacks_size += added.total_callbacks_size;
        let root = self.chasm_nodes.get_mut("").ok_or_else(unsupported)?;
        root.data = Some(workflow.to_blob().map_err(invalid)?);
        root.metadata.last_update_versioned_transition = transition;
        self.chasm_updates.insert(String::new());
        let update_path = path(&["Updates", id], true)?;
        let mut update = match self.chasm_nodes.get(&update_path) {
            Some(node) => {
                Stored::<UpdateState>::from_blob(node.data.as_ref().ok_or_else(unsupported)?)
                    .map_err(invalid)?
            }
            None => Stored::new(UpdateState {
                update_id: id.to_owned(),
                ..Default::default()
            }),
        };
        let mut add = |key: String, attrs, data: Option<DataBlob>| {
            if let Some(node) = self.chasm_nodes.get_mut(&key) {
                if data.is_some() {
                    node.data = data;
                    node.metadata.last_update_versioned_transition = transition;
                    self.chasm_updates.insert(key);
                }
                return;
            }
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
        update
            .callback_attachment_event_references
            .insert(request.to_owned(), reference);
        add(
            update_path,
            component(generate_type_id("workflow.update")),
            Some(update.to_blob().map_err(invalid)?),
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

    pub(in crate::workflow::mutable_state) fn wire_update_attachments(
        &mut self,
        ids: &BufferedEventIds,
    ) -> Result<()> {
        let transition = VersionedTransition {
            namespace_failover_version: self.current_version(),
            transition_count: self.next_transition_count(),
        };
        for (key, event_id) in &ids.update_callbacks {
            let update_path = path(&["Updates", &key.update_id], true)?;
            let Some(node) = self.chasm_nodes.get_mut(&update_path) else {
                continue;
            };
            let mut update: Stored<UpdateState> =
                Stored::from_blob(node.data.as_ref().ok_or_else(unsupported)?).map_err(invalid)?;
            if let Some(reference) = update
                .callback_attachment_event_references
                .get_mut(&key.request_id)
                && reference.event_id == BUFFERED_EVENT_ID
                && reference.event_type == key.event_type
            {
                reference.event_id = *event_id;
                node.data = Some(update.to_blob().map_err(invalid)?);
                node.metadata.last_update_versioned_transition = Some(transition);
                self.chasm_updates.insert(update_path);
            }
        }
        Ok(())
    }

    pub(in crate::workflow::mutable_state) fn schedule_update_callbacks(
        &mut self,
        id: Option<&str>,
    ) -> Result<()> {
        if !self.chasm_nodes.contains_key("Updates") {
            return Ok(());
        }
        for (path, state) in self.checked_update_callbacks()? {
            let parts = names(&path)?;
            if parts.len() != 4
                || id.is_some_and(|id| parts[1] != id)
                || state.status() != CallbackStatus::Standby
            {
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
