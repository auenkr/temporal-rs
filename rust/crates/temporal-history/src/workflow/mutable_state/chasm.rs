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
use temporal_proto::temporal::server::chasm::lib::namespacereplication::proto::v1::{
    ApplyLocalTask, ApplyPeerBackoffTask, ApplyPeerTask, ComponentStatus, NamespaceMutationState,
};

impl MutableState {
    pub(crate) fn namespace_mutation(&self) -> Result<Stored<NamespaceMutationState>> {
        let blob = self
            .chasm_nodes
            .get("")
            .and_then(|root| root.data.as_ref())
            .ok_or_else(|| Error::internal("missing namespace mutation root"))?;
        Ok(Stored::from_blob(blob)?)
    }

    pub(crate) fn store_namespace_peer(
        &mut self,
        cell: &str,
        attempt: i32,
        due: Time,
        offset: i64,
    ) -> Result<()> {
        let target_cell = cell.to_owned();
        if due == crate::time::ZERO {
            self.schedule_namespace_task(
                generate_type_id("namespacereplication.apply_peer"),
                encode(&ApplyPeerTask {
                    target_cell,
                    attempt,
                })
                .into(),
                cell,
                due,
                offset,
            )
        } else {
            self.schedule_namespace_task(
                generate_type_id("namespacereplication.apply_peer_backoff"),
                encode(&ApplyPeerBackoffTask {
                    target_cell,
                    attempt,
                })
                .into(),
                "",
                due,
                offset,
            )
        }
    }

    pub(crate) fn take_namespace_backoffs(
        &mut self,
        cutoff: Time,
    ) -> Result<Vec<ApplyPeerBackoffTask>> {
        use prost::Message;
        let root = self.chasm_nodes.get_mut("").expect("namespace root");
        let Some(Attributes::ComponentAttributes(attrs)) = &mut root.metadata.attributes else {
            return Err(Error::internal("invalid namespace mutation root"));
        };
        let mut due = Vec::new();
        for task in &attrs.pure_tasks {
            if time_value(task.scheduled_time.as_ref()) > cutoff {
                break;
            }
            if task.type_id != generate_type_id("namespacereplication.apply_peer_backoff") {
                return Err(Error::NotPorted("unknown namespace pure task"));
            }
            let data = task
                .data
                .as_ref()
                .ok_or_else(|| Error::internal("missing namespace backoff"))?;
            due.push(
                ApplyPeerBackoffTask::decode(&data.data[..])
                    .map_err(|err| Error::internal(err.to_string()))?,
            );
        }
        if !due.is_empty() {
            attrs.pure_tasks.drain(..due.len());
            self.schedule_namespace_wakeup()?;
        }
        Ok(due)
    }

    fn schedule_namespace_wakeup(&mut self) -> Result<()> {
        let root = self.chasm_nodes.get_mut("").expect("namespace root");
        let Some(Attributes::ComponentAttributes(attrs)) = &mut root.metadata.attributes else {
            return Err(Error::internal("invalid namespace mutation root"));
        };
        if let Some(first) = attrs.pure_tasks.first_mut()
            && first.physical_task_status == 0
        {
            first.physical_task_status = 1;
            let due = time_value(first.scheduled_time.as_ref());
            let archetype_id = attrs.type_id;
            self.add_task(self.new_task(due, crate::tasks::TaskKind::ChasmPure { archetype_id }));
        }
        Ok(())
    }

    pub(crate) fn clear_namespace_peer(&mut self, cell: &str) -> Result<()> {
        use prost::Message;
        let root = self.chasm_nodes.get_mut("").expect("namespace root");
        let Some(Attributes::ComponentAttributes(attrs)) = &mut root.metadata.attributes else {
            return Err(Error::internal("invalid namespace mutation root"));
        };
        attrs.side_effect_tasks.retain(|task| {
            if task.type_id == generate_type_id("namespacereplication.apply_peer") {
                return task.destination != cell;
            }
            task.type_id != generate_type_id("namespacereplication.apply_peer_backoff")
                || !task.data.as_ref().is_some_and(|data| {
                    ApplyPeerBackoffTask::decode(&data.data[..])
                        .is_ok_and(|t| t.target_cell == cell)
                })
        });
        Ok(())
    }

    fn schedule_namespace_task(
        &mut self,
        type_id: u32,
        data: common::DataBlob,
        destination: &str,
        due: Time,
        offset: i64,
    ) -> Result<()> {
        use crate::tasks::{Chasm, TaskKind};
        use temporal_proto::temporal::server::api::persistence::v1::{
            ChasmTaskInfo, chasm_component_attributes::Task as Logical,
        };
        let root = self.chasm_nodes.get_mut("").expect("namespace root");
        let version = root.metadata.last_update_versioned_transition;
        let initial = root.metadata.initial_versioned_transition;
        let Some(Attributes::ComponentAttributes(attrs)) = &mut root.metadata.attributes else {
            return Err(Error::internal("invalid namespace mutation root"));
        };
        if type_id == generate_type_id("namespacereplication.apply_peer_backoff") {
            attrs.pure_tasks.push(Logical {
                type_id,
                data: Some(data),
                scheduled_time: Some(to_proto_timestamp(due)),
                versioned_transition: version,
                versioned_transition_offset: offset,
                ..Default::default()
            });
            attrs
                .pure_tasks
                .sort_by_key(|task| time_value(task.scheduled_time.as_ref()));
            return self.schedule_namespace_wakeup();
        }
        attrs.side_effect_tasks.push(Logical {
            type_id,
            destination: destination.into(),
            data: Some(data.clone()),
            scheduled_time: Some(to_proto_timestamp(due)),
            versioned_transition: version,
            versioned_transition_offset: offset,
            physical_task_status: 1,
        });
        let task = Chasm {
            category: if due != crate::time::ZERO {
                Category::TIMER
            } else if destination.is_empty() {
                Category::TRANSFER
            } else {
                Category::OUTBOUND
            },
            destination: destination.into(),
            outbound_task_group: if destination.is_empty() {
                String::new()
            } else {
                "namespacereplication.apply_peer".into()
            },
            info: ChasmTaskInfo {
                archetype_id: attrs.type_id,
                type_id,
                data: Some(data),
                component_initial_versioned_transition: initial,
                component_last_update_versioned_transition: version,
                task_versioned_transition: version,
                task_versioned_transition_offset: offset,
                path: Vec::new(),
            },
        };
        self.add_task(self.new_task(due, TaskKind::Chasm(Box::new(task))));
        Ok(())
    }

    pub(crate) fn store_namespace_mutation(
        &mut self,
        archetype: u32,
        component: &Stored<NamespaceMutationState>,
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
                        type_id: archetype,
                        ..Default::default()
                    })),
                    ..Default::default()
                }),
                data: None,
            });
        root.metadata.last_update_versioned_transition = Some(version);
        root.data = Some(component.to_blob()?);
        let Some(Attributes::ComponentAttributes(attrs)) = &mut root.metadata.attributes else {
            return Err(Error::internal("invalid namespace mutation root"));
        };
        let type_id = generate_type_id("namespacereplication.apply_local");
        attrs
            .side_effect_tasks
            .retain(|task| task.type_id != type_id);
        if let Some(due) = next {
            let attempt = component
                .local_apply
                .as_ref()
                .expect("pending apply")
                .attempt_count;
            self.schedule_namespace_task(
                type_id,
                encode(&ApplyLocalTask { attempt }).into(),
                "",
                due,
                1,
            )?;
        }
        self.chasm_updates.insert(String::new());
        if component.status() == ComponentStatus::Running {
            self.update_state_status(State::Running, Status::Running)?;
        } else {
            let status = if component.status() == ComponentStatus::Failed {
                Status::Failed
            } else {
                Status::Completed
            };
            self.update_state_status(State::Completed, status)?;
            self.execution_info.close_time = Some(to_proto_timestamp(self.now()));
        }
        Ok(())
    }
}

impl MutableState {
    /// Go synthesizes a workflow root for an empty tree. Its persisted default state
    /// is either absent (legacy Empty) or an empty protobuf (WorkflowState).
    pub(super) fn check_chasm_write(&self) -> Result<()> {
        if self.chasm_nodes.is_empty() {
            return Ok(());
        }
        if self.chasm_nodes.contains_key("Updates") {
            return self.checked_update_callbacks().map(|_| ());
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
    // During reset the root is staged until snapshot close. On an existing run
    // retain the root and collection identities and publish only new children.
    pub(super) fn attach_reapplied_callbacks(
        &mut self,
        request: &str,
        time: Option<prost_types::Timestamp>,
        callbacks: &[common::Callback],
    ) -> Result<()> {
        if !self.settings.chasm_callbacks || request.is_empty() {
            return Err(Error::NotPorted(
                "legacy or unidentified workflow callbacks",
            ));
        }
        let added = StartCallbacks::new(self.namespace().id(), request, time, callbacks)?;
        if self.new_chasm_root.is_some() {
            if let Some(existing) = &mut self.start_callbacks {
                let usage = existing.state.callback_metadata.get_or_insert_default();
                let delta = added.state.callback_metadata.unwrap_or_default();
                usage.total_callbacks_count += delta.total_callbacks_count;
                usage.total_callbacks_size += delta.total_callbacks_size;
                existing.children.extend(added.children);
            } else {
                self.start_callbacks = Some(added);
            }
            return Ok(());
        }
        if self.chasm_nodes.contains_key("Callbacks") {
            self.checked_callbacks()?;
        } else {
            self.check_chasm_write()?;
        }
        let unsupported = || Error::NotPorted("unsupported workflow callback tree");
        let root = self.chasm_nodes.get("").ok_or_else(unsupported)?;
        let mut state = match &root.data {
            Some(data) => Stored::<WorkflowState>::from_blob(data)
                .map_err(|err| Error::internal(err.to_string()))?,
            None => Stored::new(WorkflowState::default()),
        };
        if state.has_unknown_fields()
            || added
                .children
                .iter()
                .any(|(path, _)| self.chasm_nodes.contains_key(path))
        {
            return Err(unsupported());
        }
        let delta = added.state.callback_metadata.unwrap_or_default();
        let usage = state.callback_metadata.get_or_insert_default();
        usage.total_callbacks_count += delta.total_callbacks_count;
        usage.total_callbacks_size += delta.total_callbacks_size;
        let transition = Some(VersionedTransition {
            namespace_failover_version: self.current_version(),
            transition_count: self.next_transition_count(),
        });
        let root = self.chasm_nodes.get_mut("").ok_or_else(unsupported)?;
        let data = state
            .to_blob()
            .map_err(|err| Error::internal(err.to_string()))?;
        root.data = Some(data);
        root.metadata.last_update_versioned_transition = transition;
        self.chasm_updates.insert(String::new());
        let metadata = ChasmNodeMetadata {
            initial_versioned_transition: transition,
            last_update_versioned_transition: transition,
            ..Default::default()
        };
        let mut nodes = BTreeMap::new();
        StartCallbacks::persist_children(added.children, &metadata, &mut nodes);
        for (path, node) in nodes {
            if !self.chasm_nodes.contains_key(&path) {
                self.chasm_updates.insert(path.clone());
                self.chasm_nodes.insert(path, node);
            }
        }
        Ok(())
    }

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
    pub(super) state: WorkflowState,
    pub(super) children: Vec<(String, CallbackState)>,
}

impl StartCallbacks {
    pub(super) fn new(
        namespace_id: &str,
        request_id: &str,
        registration_time: Option<prost_types::Timestamp>,
        callbacks: &[common::Callback],
    ) -> Result<Self> {
        Self::for_run(namespace_id, request_id, registration_time, callbacks, None)
    }

    pub(super) fn for_run(
        namespace_id: &str,
        request_id: &str,
        registration_time: Option<prost_types::Timestamp>,
        callbacks: &[common::Callback],
        inherited_scheduler_id: Option<&str>,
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
            // A scheduler token identifies a CHASM root, never an HTTP
            // destination. New registrations require the issuing scheduler transfer.
            if nexus.url == temporal_chasm::nexus::NEXUS_COMPLETION_HANDLER_URL {
                if inherited_scheduler_id.is_none()
                    && !cfg!(feature = "eval-scheduler-start")
                    && !crate::engine::scheduler::admitted(request_id)
                {
                    return Err(Error::NotPorted("internal scheduler registration"));
                }
                if callbacks.len() != 1 {
                    return Err(Error::invalid_argument("invalid scheduler callback"));
                }
                super::callbacks::scheduler_token(
                    namespace_id,
                    inherited_scheduler_id.unwrap_or(request_id),
                    &nexus.header,
                )?;
            } else {
                super::callbacks::destination(&state)?;
            }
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
        Self::persist_children(self.children, root, nodes);
        encode(&self.state)
    }

    fn persist_children(
        children: Vec<(String, CallbackState)>,
        root: &ChasmNodeMetadata,
        nodes: &mut BTreeMap<String, ChasmNode>,
    ) {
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
        for (path, state) in children {
            let attrs = ChasmComponentAttributes {
                type_id: generate_type_id("callback.callback"),
                ..Default::default()
            };
            nodes.insert(
                path,
                node(Attributes::ComponentAttributes(attrs), Some(encode(&state))),
            );
        }
    }
}

use temporal_chasm::concurrency;
use temporal_proto::temporal::server::chasm::lib::flowcontrol::proto::v1::ConcurrencyState;

impl MutableState {
    pub(crate) fn root_archetype(&self) -> u32 {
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
