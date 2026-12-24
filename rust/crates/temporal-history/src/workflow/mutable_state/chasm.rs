//! Preserve the Go workflow root without running component logic. Never rebuild opaque children.

use temporal_chasm::type_id::workflow_archetype_id;
use temporal_persistence::blob::DataBlob;
use temporal_persistence::manager::execution::ChasmNode;
use temporal_proto::temporal::server::api::persistence::v1::{
    ChasmComponentAttributes, ChasmNodeMetadata, chasm_node_metadata::Attributes,
};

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
        let root = ChasmNode {
            metadata: Stored::new(metadata),
            data: Some(DataBlob::proto3(Vec::new())),
        };
        self.chasm_nodes.insert(String::new(), root);
    }
}

use temporal_chasm::concurrency;
use temporal_proto::temporal::server::chasm::lib::flowcontrol::proto::v1::ConcurrencyState;

impl MutableState {
    pub(super) fn root_archetype(&self) -> u32 {
        self.chasm_nodes
            .get("")
            .and_then(|root| match &root.metadata.attributes {
                Some(Attributes::ComponentAttributes(attrs)) => Some(attrs.type_id),
                _ => None,
            })
            .unwrap_or_else(workflow_archetype_id)
    }

    pub(crate) fn limiter(&self) -> Result<Stored<ConcurrencyState>> {
        let root = self
            .chasm_nodes
            .get("")
            .ok_or_else(|| Error::internal("missing limiter root"))?;
        let Some(Attributes::ComponentAttributes(attrs)) = &root.metadata.attributes else {
            return Err(Error::internal("limiter root must be a component"));
        };
        if attrs.type_id != concurrency::archetype() {
            return Err(Error::internal("unexpected limiter archetype"));
        }
        let blob = root
            .data
            .as_ref()
            .ok_or_else(|| Error::internal("missing limiter data"))?;
        Ok(Stored::from_blob(blob)?)
    }

    pub(crate) fn store_limiter(
        &mut self,
        state: &Stored<ConcurrencyState>,
        next: Option<Time>,
    ) -> Result<()> {
        let version = VersionedTransition {
            namespace_failover_version: self.current_version(),
            transition_count: self.next_transition_count(),
        };
        let root = self
            .chasm_nodes
            .entry(String::new())
            .or_insert_with(|| ChasmNode {
                metadata: Stored::new(ChasmNodeMetadata {
                    initial_versioned_transition: Some(version),
                    attributes: Some(Attributes::ComponentAttributes(ChasmComponentAttributes {
                        type_id: concurrency::archetype(),
                        ..Default::default()
                    })),
                    ..Default::default()
                }),
                data: None,
            });
        root.metadata.last_update_versioned_transition = Some(version);
        root.data = Some(state.to_blob()?);
        let Some(Attributes::ComponentAttributes(attrs)) = &mut root.metadata.attributes else {
            return Err(Error::internal("limiter root must be a component"));
        };
        if attrs
            .pure_tasks
            .iter()
            .any(|task| task.type_id != concurrency::wake_task_id())
        {
            return Err(Error::NotPorted("unknown limiter timer"));
        }
        if state.wake_all || concurrency::available(state) == 0 || next.is_some() {
            attrs.pure_tasks.clear();
        }
        if let Some(due) = next {
            attrs.pure_tasks.push(temporal_proto::temporal::server::api::persistence::v1::chasm_component_attributes::Task {
                type_id: concurrency::wake_task_id(),
                versioned_transition: Some(version),
                versioned_transition_offset: 1,
                scheduled_time: Some(to_proto_timestamp(due)),
                physical_task_status: 1,
                data: Some(DataBlob::proto3(Vec::new()).into()),
                ..Default::default()
            });
            self.add_task(self.new_task(
                due,
                crate::tasks::TaskKind::ChasmPure {
                    archetype_id: concurrency::archetype(),
                },
            ));
        }
        self.chasm_updates.insert(String::new());
        self.update_state_status(State::Running, Status::Running)?;
        Ok(())
    }
}

impl MutableState {
    pub(crate) fn limiter_timer(&self) -> Option<Time> {
        let root = self.chasm_nodes.get("")?;
        let Attributes::ComponentAttributes(attrs) = root.metadata.attributes.as_ref()? else {
            return None;
        };
        attrs
            .pure_tasks
            .iter()
            .find(|t| t.type_id == concurrency::wake_task_id())
            .and_then(|t| t.scheduled_time.as_ref())
            .map(|at| from_proto_timestamp(Some(at)))
    }
}
