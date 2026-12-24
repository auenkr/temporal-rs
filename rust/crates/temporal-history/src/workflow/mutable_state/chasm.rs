//! Persist new workflow trees and guard writes to existing opaque children.

use temporal_chasm::type_id::generate_type_id;
use temporal_chasm::type_id::workflow_archetype_id;
use temporal_persistence::blob::DataBlob;
use temporal_persistence::manager::execution::ChasmNode;
use temporal_persistence::serialization::encode;
use temporal_proto::temporal::api::common::v1 as common;
use temporal_proto::temporal::server::api::persistence::v1::{
    ChasmComponentAttributes, ChasmNodeMetadata, chasm_node_metadata::Attributes,
};

use temporal_proto::temporal::server::chasm::lib::callbacks::proto::v1::{
    Callback, CallbackMetadata, CallbackState, CallbackStatus, callback,
};
use temporal_proto::temporal::server::chasm::lib::workflow::proto::v1::WorkflowState;

use super::*;

impl MutableState {
    /// Go synthesizes a workflow root for an empty tree. Its persisted default state
    /// is either absent (legacy Empty) or an empty protobuf (WorkflowState).
    pub(super) fn check_chasm_write(&self) -> Result<()> {
        if self.chasm_nodes.is_empty() {
            return Ok(());
        }
        let unsupported = || Error::NotPorted("a write requiring the CHASM runtime");
        let root = self.chasm_nodes.get("").ok_or_else(unsupported)?;
        if self.chasm_nodes.len() != 1
            || root.metadata.has_unknown_fields()
            || root.data.as_ref().is_some_and(|blob| !blob.data.is_empty())
        {
            return Err(unsupported());
        }
        let Some(Attributes::ComponentAttributes(attrs)) = &root.metadata.attributes else {
            return Err(unsupported());
        };
        let plain = ChasmComponentAttributes {
            type_id: workflow_archetype_id(),
            ..Default::default()
        };
        if attrs != &plain {
            return Err(unsupported());
        }
        Ok(())
    }
}

impl MutableState {
    /// The root is instantiated with the run but only serialized when the start transaction closes.
    pub(super) fn persist_new_chasm_root(&mut self) {
        let Some(initial) = self.new_chasm_root else {
            return;
        };
        let attrs = ChasmComponentAttributes {
            type_id: workflow_archetype_id(),
            ..Default::default()
        };
        let metadata = ChasmNodeMetadata {
            initial_versioned_transition: Some(initial),
            last_update_versioned_transition: Some(VersionedTransition {
                namespace_failover_version: self.current_version(),
                transition_count: self.next_transition_count(),
            }),
            attributes: Some(Attributes::ComponentAttributes(attrs)),
        };
        let mut data = DataBlob::proto3(Vec::new());
        if let Some(callbacks) = self.start_callbacks.take() {
            data = callbacks.persist(&metadata, &mut self.chasm_nodes);
        }
        let root = ChasmNode {
            metadata: Stored::new(metadata),
            data: Some(data),
        };
        self.chasm_nodes.insert(String::new(), root);
    }
}

/// Stage all conversions before publishing the collection with its new root.
pub(super) struct StartCallbacks {
    state: WorkflowState,
    children: Vec<(String, CallbackState)>,
}

impl StartCallbacks {
    pub(super) fn new(
        request_id: &str,
        registration_time: Option<prost_types::Timestamp>,
        callbacks: &[common::Callback],
    ) -> Result<Self> {
        let mut children = Vec::with_capacity(callbacks.len());
        let mut total_callbacks_size = 0;
        for (index, cb) in callbacks.iter().enumerate() {
            let Some(common::callback::Variant::Nexus(nexus)) = &cb.variant else {
                return Err(Error::NotPorted("non-HTTP workflow start callback"));
            };
            let key = format!("{request_id}-{index}");
            let path = temporal_chasm::path::encode(&["Callbacks", &key], true)?;
            let state = CallbackState {
                request_id: request_id.to_owned(),
                registration_time,
                status: CallbackStatus::Standby as i32,
                callback: Some(Callback {
                    links: cb.links.clone(),
                    variant: Some(callback::Variant::Nexus(callback::Nexus {
                        url: nexus.url.clone(),
                        header: nexus.header.clone(),
                    })),
                }),
                ..Default::default()
            };
            super::callbacks::destination(&state)?;
            total_callbacks_size += prost::Message::encoded_len(cb) as i64;
            children.push((path, state));
        }
        let state = WorkflowState {
            callback_metadata: Some(CallbackMetadata {
                total_callbacks_count: children.len() as i64,
                total_callbacks_size,
            }),
        };
        Ok(Self { state, children })
    }

    fn persist(
        self,
        root: &ChasmNodeMetadata,
        nodes: &mut BTreeMap<String, ChasmNode>,
    ) -> DataBlob {
        let node = |attributes, data| ChasmNode {
            metadata: Stored::new(ChasmNodeMetadata {
                attributes: Some(attributes),
                initial_versioned_transition: root.initial_versioned_transition,
                last_update_versioned_transition: root.last_update_versioned_transition,
            }),
            data,
        };
        nodes.insert(
            "Callbacks".to_owned(),
            node(Attributes::CollectionAttributes(Default::default()), None),
        );
        for (path, state) in self.children {
            let attrs = ChasmComponentAttributes {
                type_id: generate_type_id("callback.callback"),
                ..Default::default()
            };
            nodes.insert(
                path,
                node(Attributes::ComponentAttributes(attrs), Some(encode(&state))),
            );
        }
        encode(&self.state)
    }
}
