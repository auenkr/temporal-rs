//! Closing a transaction.

use std::collections::BTreeMap;

use temporal_proto::temporal::api::common::v1::Principal;
use temporal_proto::temporal::api::enums::v1::WorkflowExecutionStatus as Status;
use temporal_proto::temporal::server::api::enums::v1::WorkflowExecutionState;

use super::*;
use crate::component::LifecycleState;
use crate::visibility;

impl Tree {
    /// Go's `CloseTransaction`: returns what to persist and adds physical tasks to the backend.
    ///
    /// `principal` is the caller whose request is committed. Archetypes can record who started and
    /// closed an execution. Pass `None` if the transaction is not active, as this is replicated.
    ///
    /// The tree must be discarded after an error.
    pub fn close(
        &mut self,
        backend: &mut dyn NodeBackend,
        principal: Option<&Principal>,
    ) -> Result<Mutation, ServiceError> {
        self.prepare_close(backend)?;
        self.finish_close(backend, principal)
    }

    /// The first part of [`Self::close`]: everything but physical tasks. After that components must not
    /// get new tasks or children.
    pub fn prepare_close(&mut self, backend: &mut dyn NodeBackend) -> Result<(), ServiceError> {
        let result = self.prepare(backend);
        match result {
            Ok(prepared) => self.transaction.prepared = Some(prepared),
            Err(_) => self.end_transaction(),
        }
        result.map(|_| ())
    }

    /// The second part of [`Self::close`]. Data that changed since the first part is persisted.
    pub fn finish_close(
        &mut self,
        backend: &mut dyn NodeBackend,
        principal: Option<&Principal>,
    ) -> Result<Mutation, ServiceError> {
        let result = self.finish(backend, principal);
        self.end_transaction();
        result
    }

    fn end_transaction(&mut self) {
        self.transaction = Transaction::default();
        for node in self.nodes.values_mut() {
            node.lineage_dirty = false;
            node.encoded = None;
            node.verified = false;
        }
    }

    fn prepare(&mut self, backend: &mut dyn NodeBackend) -> Result<Prepared, ServiceError> {
        if self.transaction.prepared.is_some() {
            return Err(internal("CHASM close transaction is already prepared"));
        }
        self.run_immediate_tasks(backend)?;
        self.sync()?;
        self.resolve_pointers()?;
        let lifecycle_changed = self.update_execution_state(backend)?;
        let env = Env::new(backend, Intent::Observe);
        if self.node(NodeId::ROOT)?.lineage_dirty {
            self.update_visibility(backend, &env, lifecycle_changed)?;
        }
        // Before the nodes are serialized.
        let root_created = self.node(NodeId::ROOT)?.last_update().is_none();
        self.serialize(&env, backend.skip_persistence_enabled())?;
        self.update_tasks(&Env::new(backend, Intent::Progress))?;
        Ok(Prepared {
            root_created,
            root_closed: lifecycle_changed && env.completed,
        })
    }

    fn finish(
        &mut self,
        backend: &mut dyn NodeBackend,
        principal: Option<&Principal>,
    ) -> Result<Mutation, ServiceError> {
        let prepared = self
            .transaction
            .prepared
            .ok_or_else(|| internal("CHASM close transaction is not prepared"))?;
        let env = Env::new(backend, Intent::Observe);
        self.sync()?;
        self.serialize(&env, backend.skip_persistence_enabled())?;
        if let Some(principal) = principal {
            self.record_principal(&env, prepared, principal)?;
        }
        self.create_physical_tasks(backend)?;

        let transaction = &mut self.transaction;
        Ok(Mutation {
            deleted: std::mem::take(&mut transaction.deleted),
            updated: transaction
                .updated
                .union(&transaction.system_updated)
                .filter_map(|id| self.nodes.get(id))
                .map(|node| (node.path.clone(), node.stored.clone()))
                .collect(),
        })
    }

    /// Go's `syncSubComponents`. Can be repeated.
    pub(super) fn sync(&mut self) -> Result<(), ServiceError> {
        for id in self.all() {
            // Deleted with its parent.
            let Some(node) = self.nodes.get(&id) else {
                continue;
            };
            if node.state != State::Structure {
                continue;
            }
            let fields = self.component_type(id)?.fields;
            let children: Vec<_> = node
                .children
                .iter()
                .map(|(name, &child)| {
                    let kept = fields.contains(&name.as_str())
                        || (id == NodeId::ROOT && name == request_ids::NODE_NAME);
                    (child, kept)
                })
                .collect();
            for (child, kept) in children {
                let node = self.node(child)?;
                if !kept || (node.is_collection() && node.children.is_empty()) {
                    self.delete(child);
                } else if node.is_collection() && node.last_update().is_none() {
                    self.set_state(child, State::Dirty)?;
                }
            }
            self.set_state(id, State::Dirty)?;
        }
        Ok(())
    }

    /// Replaces the targets of new pointers with paths.
    fn resolve_pointers(&mut self) -> Result<(), ServiceError> {
        if !std::mem::take(&mut self.transaction.new_pointers) {
            return Ok(());
        }
        let failed = |reason: String| {
            internal(format!(
                "failed to resolve deferred pointer during transaction close: {reason}"
            ))
        };
        for id in self.all() {
            let node = self.node(id)?;
            let Some(target_id) = node.pointer else {
                continue;
            };
            let target = self
                .nodes
                .get(&target_id)
                .ok_or_else(|| failed("component not found".into()))?;
            if target.component().is_some() {
                // The pointer is a child of the component that has it.
                let mut ancestor = self.parent_component(id)?;
                while let Some(id) = ancestor {
                    ancestor = self.parent_component(id)?;
                    if ancestor == Some(target_id) {
                        break;
                    }
                }
                if ancestor.is_none() {
                    return Err(failed(format!(
                        "pointer target is not an ancestor of component of the pointer at path {:?}",
                        self.names(id)?
                    )));
                }
            }
            let path = self.names(target_id)?;
            let node = self.node_mut(id)?;
            node.pointer = None;
            if let Some(Attributes::PointerAttributes(pointer)) =
                node.stored.metadata.attributes.as_mut()
            {
                pointer.node_path = path;
            }
        }
        Ok(())
    }

    /// Derives the state and status of the execution from the root component. Returns whether they
    /// changed.
    fn update_execution_state(
        &mut self,
        backend: &mut dyn NodeBackend,
    ) -> Result<bool, ServiceError> {
        use WorkflowExecutionState::{Completed, Running};
        // The mutable state manages this for workflows.
        if self.is_workflow() || self.node(NodeId::ROOT)?.state != State::Dirty {
            return Ok(false);
        }
        let env = Env::new(backend, Intent::Observe);
        if env.completed {
            return Ok(false);
        }
        let (state, status) = if self.terminated {
            (Completed, Status::Terminated)
        } else {
            let get = self.component_type(NodeId::ROOT)?.functions.lifecycle_state;
            match get(&Context::new(self, &env), NodeId::ROOT)? {
                LifecycleState::Running | LifecycleState::Paused => (Running, Status::Running),
                LifecycleState::Completed => (Completed, Status::Completed),
                LifecycleState::Failed => (Completed, Status::Failed),
            }
        };
        backend.update_state_status(state, status)
    }

    /// What the root component provides for visibility. `None` if it does not provide it.
    #[allow(clippy::type_complexity)]
    fn root_visibility(
        &self,
        env: &Env,
    ) -> Result<
        (
            Option<BTreeMap<&'static str, Value>>,
            Option<prost_types::Any>,
        ),
        ServiceError,
    > {
        self.hydrate(NodeId::ROOT)?;
        let functions = self.component_type(NodeId::ROOT)?.functions;
        let ctx = Context::new(self, env);
        let search_attributes = (functions.search_attributes)(&ctx, NodeId::ROOT)?;
        let search_attributes = search_attributes.map(|attributes| {
            attributes
                .into_iter()
                .map(|attribute| (attribute.key.field, attribute.value))
                .collect()
        });
        Ok((search_attributes, (functions.memo)(&ctx, NodeId::ROOT)?))
    }

    /// Takes over what the root component provides. Returns whether it changed.
    pub(super) fn remember_visibility(&mut self, env: &Env) -> Result<bool, ServiceError> {
        let (search_attributes, memo) = self.root_visibility(env)?;
        let mut changed = false;
        if let Some(search_attributes) = search_attributes {
            changed |= self.search_attributes != search_attributes;
            self.search_attributes = search_attributes;
        }
        changed |= self.memo != memo;
        self.memo = memo;
        Ok(changed)
    }

    /// Adds a visibility task if the state of the execution or what the root component provides
    /// changed.
    fn update_visibility(
        &mut self,
        backend: &mut dyn NodeBackend,
        env: &Env,
        lifecycle_changed: bool,
    ) -> Result<(), ServiceError> {
        if self.delete_after_close || (env.completed && !lifecycle_changed) {
            return Ok(());
        }
        let changed = self.remember_visibility(env)?;
        if !changed && !lifecycle_changed {
            return Ok(());
        }
        let children = &self.node(NodeId::ROOT)?.children;
        let visibility = children.values().copied().find(|id| {
            self.nodes
                .get(id)
                .and_then(Node::component)
                .is_some_and(|component| component.type_id == visibility::component_id())
        });
        let Some(id) = visibility else {
            return Ok(());
        };
        let mut ctx = MutableContext::new(self, env, backend);
        let visibility = ctx.handle(id)?;
        visibility::add_task(&mut ctx, visibility)?;
        // Its children did not change.
        self.set_state(id, State::Dirty)
    }

    /// Encodes nodes that may have changed.
    fn serialize(&mut self, env: &Env, skip_unchanged: bool) -> Result<(), ServiceError> {
        for id in self.all() {
            let has_new_tasks = self.transaction.new_tasks.contains_key(&id);
            let terminated = self.terminated && id == NodeId::ROOT;
            let node = self.node_mut(id)?;
            match node.state {
                State::Clean => continue,
                State::Dirty => {}
                State::Structure => {
                    return Err(internal(
                        "the structure of a CHASM node is not synchronized",
                    ));
                }
            }
            node.state = State::Clean;
            if std::mem::take(&mut node.verified) {
                node.encoded = None;
                continue;
            }
            let data = match (node.encoded.take(), node.value.get()) {
                (Some(encoded), _) => Some(encoded),
                (None, Some(value)) => Some(value.to_blob()?),
                (None, None) => None,
            };
            if skip_unchanged
                && !node.is_pointer()
                && node.last_update().is_some()
                && !has_new_tasks
                && !terminated
                && data.as_ref().map_or(0, |blob| blob.data.len()) == node.data().len()
                && data.as_ref().is_none_or(|blob| blob.data == node.data())
            {
                continue;
            }
            // Only the root is immediately below nothing, and visibility only below the root.
            let misplaced = node
                .component()
                .is_some_and(|component| component.type_id == visibility::component_id())
                && node.parent != Some(NodeId::ROOT);
            if misplaced {
                return Err(internal(format!(
                    "CHASM visibility component must be immediate child of the root node: found at path {}",
                    node.path
                )));
            }
            if node.parent.is_none() && node.last_update().is_none() {
                // The root of a workflow without nodes is created whenever it is loaded, possibly before
                // the current version is known.
                node.stored.metadata.initial_versioned_transition = Some(env.next);
            }
            node.stored.data = data;
            self.mark_updated(env, id)?;
        }
        Ok(())
    }

    /// The node is persisted and replicated.
    pub(super) fn mark_updated(&mut self, env: &Env, id: NodeId) -> Result<(), ServiceError> {
        let node = self.node_mut(id)?;
        node.stored.metadata.last_update_versioned_transition = Some(env.next);
        let path = node.path.clone();
        self.transaction.deleted.remove(&path);
        self.transaction.updated.insert(id);
        Ok(())
    }

    fn record_principal(
        &mut self,
        env: &Env,
        prepared: Prepared,
        principal: &Principal,
    ) -> Result<(), ServiceError> {
        let enabled = self
            .component_type(NodeId::ROOT)?
            .record_principals
            .as_ref()
            .is_some_and(|enabled| enabled(&env.namespace));
        if !enabled {
            return Ok(());
        }
        let Some(root) = self.node_mut(NodeId::ROOT)?.component_mut() else {
            return Err(internal("root node is not a component"));
        };
        let mut updated = false;
        for (applies, field) in [
            (prepared.root_created, &mut root.started_by_principal),
            (prepared.root_closed, &mut root.closed_by_principal),
        ] {
            if applies && field.is_none() {
                *field = Some(principal.clone());
                updated = true;
            }
        }
        if updated {
            self.mark_updated(env, NodeId::ROOT)?;
        }
        Ok(())
    }

    /// Ends the transaction if there is nothing to persist, and returns whether that is so. If not,
    /// the caller continues with [`Self::close`].
    ///
    /// With `verify_only` the transaction stays open, and [`Self::close`] does not persist values that
    /// were found to be unchanged. See `history.verifyCHASMSkipCleanUpdates`.
    pub fn close_if_clean(&mut self, verify_only: bool) -> Result<bool, ServiceError> {
        self.sync()?;
        let transaction = &self.transaction;
        if !transaction.updated.is_empty()
            || !transaction.deleted.is_empty()
            || !transaction.system_updated.is_empty()
            || !transaction.new_tasks.is_empty()
            || !transaction.immediate_tasks.is_empty()
            || transaction.new_pointers
            || transaction.prepared.is_some()
            || self.terminated
        {
            return Ok(false);
        }
        let mut unchanged = Vec::new();
        for id in self.all() {
            let node = self.node_mut(id)?;
            if node.state == State::Clean {
                continue;
            }
            if node.last_update().is_none() {
                return Ok(false);
            }
            if let Some(value) = node.value.get() {
                let encoded = value.to_blob()?;
                let same = encoded.data == node.data();
                node.encoded = Some(encoded);
                if !same {
                    return Ok(false);
                }
            }
            unchanged.push(id);
        }
        for id in unchanged {
            let node = self.node_mut(id)?;
            if verify_only {
                node.verified = true;
            } else {
                node.state = State::Clean;
            }
        }
        if !verify_only {
            self.end_transaction();
        }
        Ok(true)
    }
}
