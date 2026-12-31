//! The tree of an execution that is loaded in memory (`tree.go`).
//!
//! Unlike Go, which finds changes of the structure by comparing components with nodes, this changes
//! the nodes at once. Only collections that became empty and fields that a component does not have
//! any more are left for [`Tree::sync`]. What is persisted is the same.

mod close;
mod replication;
mod tasks;
#[cfg(test)]
pub(crate) mod tests;

pub use tasks::SideEffectTaskState;
#[cfg(feature = "eval-scheduler-chain")]
pub use tasks::category as side_effect_category;

use std::any::{Any, type_name};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, OnceLock};

use chrono::{DateTime, Utc};
use prost::{Message, Name};
use temporal_common::error::ServiceError;
use temporal_common::metrics::{defs, tags};
use temporal_common::timestamp::to_proto_timestamp;
use temporal_persistence::blob::DataBlob;
use temporal_persistence::manager::execution::ChasmNode;
use temporal_persistence::serialization::Stored;
use temporal_proto::temporal::server::api::persistence::v1::{
    ChasmCollectionAttributes, ChasmComponentAttributes, ChasmDataAttributes, ChasmNodeMetadata,
    ChasmPointerAttributes, ChasmRequestIDs, VersionedTransition, chasm_node_metadata::Attributes,
};

use crate::backend::NodeBackend;
use crate::component::{Component, Handle, MapKey, NodeId, TerminateRequest};
use crate::component_ref::ComponentRef;
use crate::context::{Context, Env, Intent, MutableContext};
use crate::path;
use crate::registry::{self, ComponentType, Registry};
use crate::request_ids;
use crate::search_attribute::Value;
use crate::task::{TaskAttributes, TaskHandler, TaskValue};
use crate::transition_history::{StalenessError, check_staleness, compare};
use crate::type_id::workflow_archetype_id;

/// A decoded [`Stored`] message.
pub(crate) trait AnyValue: Any + Send + Sync {
    fn to_blob(&self) -> Result<DataBlob, ServiceError>;
}

impl<T: Message + Default + Name + 'static> AnyValue for Stored<T> {
    fn to_blob(&self) -> Result<DataBlob, ServiceError> {
        Ok(Stored::to_blob(self)?)
    }
}

pub(crate) fn boxed<T: Message + Default + Name + 'static>(data: T) -> Box<dyn AnyValue> {
    Box::new(Stored::new(data))
}

fn cast<'a, T: 'static>(value: &'a (dyn AnyValue + 'static)) -> Result<&'a T, ServiceError> {
    (value as &dyn Any)
        .downcast_ref::<Stored<T>>()
        .map(|stored| &**stored)
        .ok_or_else(|| wrong_type(type_name::<T>()))
}

fn wrong_type(name: &str) -> ServiceError {
    ServiceError::internal(format!("node value doesn't implement {name}"))
}

pub(crate) fn not_found() -> ServiceError {
    ServiceError::not_found("component not found")
}

fn internal(message: impl Into<String>) -> ServiceError {
    ServiceError::internal(message)
}

/// How the value of a node relates to what is persisted.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
enum State {
    /// The value may not be decoded yet.
    Clean,
    /// The value may have changed. It is decoded.
    Dirty,
    /// The children may have changed as well. Only for components and collections.
    Structure,
}

struct Node {
    parent: Option<NodeId>,
    name: String,
    /// Encoded.
    path: String,
    children: BTreeMap<String, NodeId>,
    /// What is persisted. The data is outdated if the node is not clean.
    stored: ChasmNode,
    value: OnceLock<Box<dyn AnyValue>>,
    /// The target of a new pointer. It becomes a path when the transaction is closed.
    pointer: Option<NodeId>,
    state: State,
    /// Whether this node, an ancestor or a descendant changed. Then tasks can have become invalid.
    lineage_dirty: bool,
    /// The encoded value, if it was needed before the transaction is closed.
    encoded: Option<DataBlob>,
    /// Whether the value was compared and is the same as the persisted one.
    verified: bool,
}

impl Node {
    fn attributes(&self) -> Option<&Attributes> {
        self.stored.metadata.attributes.as_ref()
    }

    fn component(&self) -> Option<&ChasmComponentAttributes> {
        match self.attributes()? {
            Attributes::ComponentAttributes(attributes) => Some(attributes),
            _ => None,
        }
    }

    fn component_mut(&mut self) -> Option<&mut ChasmComponentAttributes> {
        match self.stored.metadata.attributes.as_mut()? {
            Attributes::ComponentAttributes(attributes) => Some(attributes),
            _ => None,
        }
    }

    fn is_data(&self) -> bool {
        matches!(self.attributes(), Some(Attributes::DataAttributes(_)))
    }

    fn is_collection(&self) -> bool {
        matches!(self.attributes(), Some(Attributes::CollectionAttributes(_)))
    }

    fn is_pointer(&self) -> bool {
        matches!(self.attributes(), Some(Attributes::PointerAttributes(_)))
    }

    fn last_update(&self) -> Option<&VersionedTransition> {
        self.stored
            .metadata
            .last_update_versioned_transition
            .as_ref()
    }

    fn initial(&self) -> Option<&VersionedTransition> {
        self.stored.metadata.initial_versioned_transition.as_ref()
    }

    fn is_detached(&self) -> bool {
        self.component().is_some_and(|component| {
            component.detached || ComponentType::always_detached(component.type_id)
        })
    }

    /// Data that is not there is empty.
    fn data(&self) -> &[u8] {
        self.stored.data.as_ref().map_or(&[], |blob| &blob.data)
    }
}

/// What a transaction writes. An updated node was not deleted.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Mutation {
    pub updated: BTreeMap<String, ChasmNode>,
    pub deleted: BTreeSet<String>,
}

struct NewTask {
    type_id: u32,
    attributes: TaskAttributes,
    task: TaskValue,
}

#[derive(Clone, Copy)]
struct Prepared {
    root_created: bool,
    root_closed: bool,
}

#[derive(Default)]
struct Transaction {
    updated: BTreeSet<NodeId>,
    deleted: BTreeSet<String>,
    /// Nodes with changes that are not replicated: whether physical tasks were created.
    system_updated: BTreeSet<NodeId>,
    /// Entries of deleted nodes stay, because the transaction is not clean, as in Go.
    new_tasks: BTreeMap<NodeId, Vec<NewTask>>,
    /// Pure tasks that run before the transaction is closed.
    immediate_tasks: BTreeMap<NodeId, Vec<NewTask>>,
    new_pointers: bool,
    prepared: Option<Prepared>,
}

pub struct Tree {
    registry: Arc<Registry>,
    nodes: BTreeMap<NodeId, Node>,
    next_id: u64,
    /// By field. What visibility knows about, as far as the root component provides it.
    search_attributes: BTreeMap<&'static str, Value>,
    memo: Option<prost_types::Any>,
    terminated: bool,
    delete_after_close: bool,
    transaction: Transaction,
}

impl Tree {
    fn empty(registry: Arc<Registry>) -> Self {
        Self {
            registry,
            nodes: BTreeMap::new(),
            next_id: 0,
            search_attributes: BTreeMap::new(),
            memo: None,
            terminated: false,
            delete_after_close: false,
            transaction: Transaction::default(),
        }
    }

    /// A new execution. Go's `NewEmptyTree` with `SetRootComponent`.
    ///
    /// This is also used for a workflow without persisted nodes, whose root has no data.
    pub fn create<C: Component>(
        registry: Arc<Registry>,
        backend: &dyn NodeBackend,
        data: C::Data,
    ) -> Result<Self, ServiceError> {
        let env = Env::new(backend, Intent::Observe);
        let mut tree = Self::empty(registry);
        let attributes = tree.component_attributes::<C>(false)?;
        tree.new_node(env.next, None, String::new(), attributes, Some(boxed(data)))?;
        Ok(tree)
    }

    /// Go's `NewTreeFromDB`. `nodes` must have a root.
    pub fn load(
        registry: Arc<Registry>,
        backend: &dyn NodeBackend,
        nodes: BTreeMap<String, ChasmNode>,
    ) -> Result<Self, ServiceError> {
        let mut tree = Self::empty(registry);
        // Parents sort before their children.
        for (path, node) in nodes {
            tree.attach(path, node)?;
        }
        if tree.nodes.is_empty() {
            return Err(internal("the CHASM tree has no root node"));
        }
        tree.remember_visibility(&Env::new(backend, Intent::Observe))?;
        Ok(tree)
    }

    /// Adds a persisted node.
    fn attach(&mut self, path: String, stored: ChasmNode) -> Result<NodeId, ServiceError> {
        let mut names = path::decode(&path)?;
        let name = names.pop();
        let parent = match &name {
            Some(_) => Some(self.find(&names).ok_or_else(|| {
                internal(format!("the parent of the CHASM node {path} is missing"))
            })?),
            None => None,
        };
        Ok(self.insert(parent, name.unwrap_or_default(), path, stored, None))
    }

    fn insert(
        &mut self,
        parent: Option<NodeId>,
        name: String,
        path: String,
        stored: ChasmNode,
        value: Option<Box<dyn AnyValue>>,
    ) -> NodeId {
        let id = NodeId(self.next_id);
        self.next_id += 1;
        if let Some(parent) = parent.and_then(|parent| self.nodes.get_mut(&parent)) {
            parent.children.insert(name.clone(), id);
        }
        self.nodes.insert(
            id,
            Node {
                parent,
                name,
                path,
                children: BTreeMap::new(),
                stored,
                value: value.map(OnceLock::from).unwrap_or_default(),
                pointer: None,
                state: State::Clean,
                lineage_dirty: false,
                encoded: None,
                verified: false,
            },
        );
        id
    }

    pub fn registry(&self) -> &Arc<Registry> {
        &self.registry
    }

    /// The type of the root component.
    pub fn archetype_id(&self) -> u32 {
        self.nodes
            .get(&NodeId::ROOT)
            .and_then(Node::component)
            .map_or(0, |component| component.type_id)
    }

    fn is_workflow(&self) -> bool {
        self.archetype_id() == workflow_archetype_id()
    }

    fn node(&self, id: NodeId) -> Result<&Node, ServiceError> {
        self.nodes.get(&id).ok_or_else(not_found)
    }

    fn node_mut(&mut self, id: NodeId) -> Result<&mut Node, ServiceError> {
        self.nodes.get_mut(&id).ok_or_else(not_found)
    }

    fn find<S: AsRef<str>>(&self, names: &[S]) -> Option<NodeId> {
        self.nodes.get(&NodeId::ROOT)?;
        names.iter().try_fold(NodeId::ROOT, |id, name| {
            self.nodes.get(&id)?.children.get(name.as_ref()).copied()
        })
    }

    /// A node and everything below it, parents first.
    fn subtree(&self, id: NodeId) -> Vec<NodeId> {
        let mut found = Vec::new();
        let mut pending = vec![id];
        while let Some(id) = pending.pop() {
            if let Some(node) = self.nodes.get(&id) {
                found.push(id);
                pending.extend(node.children.values().rev());
            }
        }
        found
    }

    fn all(&self) -> Vec<NodeId> {
        self.subtree(NodeId::ROOT)
    }

    pub(crate) fn names(&self, id: NodeId) -> Result<Vec<String>, ServiceError> {
        let mut names = Vec::new();
        let mut node = self.node(id)?;
        while let Some(parent) = node.parent {
            names.push(node.name.clone());
            node = self.node(parent)?;
        }
        names.reverse();
        Ok(names)
    }

    fn component_type(&self, id: NodeId) -> Result<&ComponentType, ServiceError> {
        let component = self
            .node(id)?
            .component()
            .ok_or_else(|| internal("expect chasm node to have ComponentAttributes"))?;
        self.registry
            .component_type(component.type_id)
            .ok_or_else(|| internal(format!("unknown component type ID: {}", component.type_id)))
    }

    /// Checks the type of a component.
    pub(crate) fn typed<C: Component>(&self, id: NodeId) -> Result<Handle<C>, ServiceError> {
        let expected = self.registry.component_type_of::<C>()?.id;
        match self.node(id)?.component() {
            Some(component) if component.type_id == expected => Ok(Handle::new(id)),
            _ => Err(wrong_type(type_name::<C>())),
        }
    }

    pub(crate) fn implementation<T: ?Sized + Sync + 'static>(
        &self,
        id: NodeId,
    ) -> Result<&'static T, ServiceError> {
        self.component_type(id)?
            .implementation()
            .ok_or_else(|| wrong_type(type_name::<T>()))
    }

    fn value<T: Message + Default + Name + 'static>(&self, id: NodeId) -> Result<&T, ServiceError> {
        let node = self.node(id)?;
        let value = match node.value.get() {
            Some(value) => value,
            None => {
                let value = registry::decode::<T>(node.stored.data.as_ref())?;
                node.value.get_or_init(|| value)
            }
        };
        cast(&**value)
    }

    /// The value of a node that is marked as changed.
    pub(crate) fn value_mut<T: 'static>(&mut self, id: NodeId) -> Result<&mut T, ServiceError> {
        let value = self.node_mut(id)?.value.get_mut();
        value
            .and_then(|value| (&mut **value as &mut dyn Any).downcast_mut::<Stored<T>>())
            .map(|stored| &mut **stored)
            .ok_or_else(|| wrong_type(type_name::<T>()))
    }

    pub(crate) fn component_data<C: Component>(
        &self,
        id: NodeId,
    ) -> Result<&C::Data, ServiceError> {
        self.typed::<C>(id)?;
        self.value(id)
    }

    pub(crate) fn data<T: Message + Default + Name + 'static>(
        &self,
        id: NodeId,
    ) -> Result<&T, ServiceError> {
        if !self.node(id)?.is_data() {
            return Err(internal("expect chasm node to have DataAttributes"));
        }
        self.value(id)
    }

    /// Marks the node.
    pub(crate) fn data_mut<T: Message + Default + Name + 'static>(
        &mut self,
        id: NodeId,
    ) -> Result<&mut T, ServiceError> {
        self.data::<T>(id)?;
        self.set_state(id, State::Dirty)?;
        self.value_mut(id)
    }

    /// Decodes a component of any type.
    fn hydrate(&self, id: NodeId) -> Result<(), ServiceError> {
        let decode = self.component_type(id)?.functions.decode;
        let node = self.node(id)?;
        if node.value.get().is_none() {
            let value = decode(node.stored.data.as_ref())?;
            node.value.get_or_init(|| value);
        }
        Ok(())
    }

    /// Marks a component.
    pub(crate) fn touch_component(&mut self, id: NodeId) -> Result<(), ServiceError> {
        self.hydrate(id)?;
        self.set_state(id, State::Structure)
    }

    fn set_state(&mut self, id: NodeId, state: State) -> Result<(), ServiceError> {
        let node = self.node_mut(id)?;
        node.state = state;
        node.encoded = None;
        node.verified = false;
        if state >= State::Dirty {
            self.mark_lineage(id);
        }
        Ok(())
    }

    fn mark_lineage(&mut self, id: NodeId) {
        let mut next = Some(id);
        while let Some(node) = next.and_then(|id| self.nodes.get_mut(&id))
            && !node.lineage_dirty
        {
            node.lineage_dirty = true;
            next = node.parent;
        }
        for id in self.subtree(id) {
            if let Some(node) = self.nodes.get_mut(&id) {
                node.lineage_dirty = true;
            }
        }
    }

    /// The node in a field, or the one that a pointer in it leads to.
    pub(crate) fn target(
        &self,
        parent: NodeId,
        name: &str,
    ) -> Result<Option<NodeId>, ServiceError> {
        let Some(&id) = self.node(parent)?.children.get(name) else {
            return Ok(None);
        };
        let node = self.node(id)?;
        let Some(Attributes::PointerAttributes(pointer)) = node.attributes() else {
            return Ok(Some(id));
        };
        Ok(match node.pointer {
            Some(target) => self.nodes.contains_key(&target).then_some(target),
            None => self.find(&pointer.node_path),
        })
    }

    pub(crate) fn item(
        &self,
        parent: NodeId,
        map: &str,
        key: &str,
    ) -> Result<Option<NodeId>, ServiceError> {
        match self.node(parent)?.children.get(map) {
            Some(&collection) => self.target(collection, key),
            None => Ok(None),
        }
    }

    pub(crate) fn keys<K: MapKey>(
        &self,
        parent: NodeId,
        map: &str,
    ) -> Result<Vec<K>, ServiceError> {
        let Some(&collection) = self.node(parent)?.children.get(map) else {
            return Ok(Vec::new());
        };
        self.node(collection)?
            .children
            .keys()
            .map(|name| {
                K::from_name(name).ok_or_else(|| {
                    internal(format!(
                        "key {name} of the CHASM map {map} is not a {}",
                        type_name::<K>()
                    ))
                })
            })
            .collect()
    }

    /// The nearest component above.
    pub(crate) fn parent_component(&self, id: NodeId) -> Result<Option<NodeId>, ServiceError> {
        let mut next = self.node(id)?.parent;
        while let Some(id) = next {
            let node = self.node(id)?;
            if node.component().is_some() {
                return Ok(Some(id));
            }
            next = node.parent;
        }
        Ok(None)
    }

    /// Checks that a component has the field, since nodes in others are deleted, and marks it.
    pub(crate) fn declared<P: Component>(
        &mut self,
        parent: NodeId,
        name: &str,
    ) -> Result<(), ServiceError> {
        self.typed::<P>(parent)?;
        if !P::FIELDS.contains(&name) {
            return Err(internal(format!(
                "{} has no field {name}",
                type_name::<P>()
            )));
        }
        self.touch_component(parent)
    }

    pub(crate) fn component_attributes<C: Component>(
        &self,
        detached: bool,
    ) -> Result<Attributes, ServiceError> {
        let component = self.registry.component_type_of::<C>()?;
        Ok(Attributes::ComponentAttributes(ChasmComponentAttributes {
            type_id: component.id,
            detached: detached || component.detached,
            ..Default::default()
        }))
    }

    pub(crate) fn data_attributes() -> Attributes {
        Attributes::DataAttributes(ChasmDataAttributes::default())
    }

    fn new_node(
        &mut self,
        created: VersionedTransition,
        parent: Option<NodeId>,
        name: String,
        attributes: Attributes,
        value: Option<Box<dyn AnyValue>>,
    ) -> Result<NodeId, ServiceError> {
        let mut names = Vec::new();
        let mut in_collection = false;
        if let Some(parent) = parent {
            names = self.names(parent)?;
            names.push(name.clone());
            in_collection = self.node(parent)?.is_collection();
            if let Some(&replaced) = self.node(parent)?.children.get(&name) {
                self.delete(replaced);
            }
        }
        let path = path::encode(&names, in_collection)?;
        let state = match &attributes {
            Attributes::ComponentAttributes(_) => State::Structure,
            _ => State::Dirty,
        };
        let stored = ChasmNode {
            metadata: Stored::new(ChasmNodeMetadata {
                initial_versioned_transition: Some(created),
                last_update_versioned_transition: None,
                attributes: Some(attributes),
            }),
            data: None,
        };
        let id = self.insert(parent, name, path, stored, value);
        self.set_state(id, state)?;
        Ok(id)
    }

    /// Creates a node in a field. What was there is deleted.
    pub(crate) fn create_child(
        &mut self,
        created: VersionedTransition,
        parent: NodeId,
        name: &str,
        attributes: Attributes,
        value: Box<dyn AnyValue>,
    ) -> Result<NodeId, ServiceError> {
        self.new_node(
            created,
            Some(parent),
            name.to_owned(),
            attributes,
            Some(value),
        )
    }

    pub(crate) fn create_item(
        &mut self,
        created: VersionedTransition,
        parent: NodeId,
        map: &str,
        key: &str,
        attributes: Attributes,
        value: Box<dyn AnyValue>,
    ) -> Result<NodeId, ServiceError> {
        let collection = match self.node(parent)?.children.get(map) {
            Some(&id) => id,
            None => self.new_node(
                created,
                Some(parent),
                map.to_owned(),
                Attributes::CollectionAttributes(ChasmCollectionAttributes::default()),
                None,
            )?,
        };
        self.create_child(created, collection, key, attributes, value)
    }

    pub(crate) fn create_pointer(
        &mut self,
        created: VersionedTransition,
        parent: NodeId,
        name: &str,
        target: NodeId,
    ) -> Result<(), ServiceError> {
        self.node(target)?;
        let attributes = Attributes::PointerAttributes(ChasmPointerAttributes::default());
        let id = self.new_node(created, Some(parent), name.to_owned(), attributes, None)?;
        self.node_mut(id)?.pointer = Some(target);
        self.transaction.new_pointers = true;
        Ok(())
    }

    pub(crate) fn remove(&mut self, parent: NodeId, name: &str) -> Result<(), ServiceError> {
        if let Some(&id) = self.node(parent)?.children.get(name) {
            self.touch_component(parent)?;
            self.delete(id);
        }
        Ok(())
    }

    /// The collection is deleted later if nothing is added to it.
    pub(crate) fn remove_item(
        &mut self,
        parent: NodeId,
        map: &str,
        key: &str,
    ) -> Result<(), ServiceError> {
        let Some(&collection) = self.node(parent)?.children.get(map) else {
            return Ok(());
        };
        if let Some(&id) = self.node(collection)?.children.get(key) {
            self.touch_component(parent)?;
            self.delete(id);
        }
        Ok(())
    }

    /// Deletes a node and everything below it. Only what was persisted is recorded.
    fn delete(&mut self, id: NodeId) {
        for id in self.subtree(id).into_iter().rev() {
            let Some(node) = self.nodes.remove(&id) else {
                continue;
            };
            if let Some(parent) = node.parent.and_then(|parent| self.nodes.get_mut(&parent)) {
                parent.children.remove(&node.name);
            }
            self.transaction.updated.remove(&id);
            self.transaction.system_updated.remove(&id);
            if node.last_update().is_some() {
                self.transaction.deleted.insert(node.path);
            }
        }
    }

    pub(crate) fn add_task<H: TaskHandler>(
        &mut self,
        id: NodeId,
        attributes: TaskAttributes,
        task: TaskValue,
    ) -> Result<(), ServiceError> {
        self.node(id)?;
        let task_type = self.registry.task_type_of::<H>()?;
        let task = NewTask {
            type_id: task_type.id,
            attributes,
            task,
        };
        let tasks = if task_type.pure && task.attributes.is_immediate() {
            &mut self.transaction.immediate_tasks
        } else {
            &mut self.transaction.new_tasks
        };
        tasks.entry(id).or_default().push(task);
        Ok(())
    }

    pub(crate) fn reference(&self, env: &Env, id: NodeId) -> Result<ComponentRef, ServiceError> {
        let node = self.node(id)?;
        if node.component().is_none() {
            return Err(not_found());
        }
        Ok(ComponentRef {
            key: env.key.clone(),
            archetype_id: self.archetype_id(),
            execution_last_update: env.current,
            path: self.names(id)?,
            // The root cannot be replaced, and an older version persisted wrong values for it.
            component_initial: node.parent.and(node.initial().copied()),
        })
    }

    /// Checks whether the tree is recent enough for a reference.
    pub fn check_staleness(
        backend: &dyn NodeBackend,
        reference: &ComponentRef,
    ) -> Result<(), StalenessError> {
        match &reference.execution_last_update {
            Some(last_update) => {
                check_staleness(&backend.execution_info().transition_history, last_update)
            }
            None => Ok(()),
        }
    }

    /// The component that a reference leads to, if the caller can use it.
    fn locate(&self, env: &Env, reference: &ComponentRef) -> Result<NodeId, ServiceError> {
        let id = self.find(&reference.path).ok_or_else(not_found)?;
        let node = self.node(id)?;
        if node.parent.is_some()
            && reference.component_initial.is_some()
            && compare(reference.component_initial.as_ref(), node.initial()).is_ne()
        {
            return Err(not_found());
        }
        self.hydrate(id)?;
        if !self.is_accessible(env, id, false)? {
            return Err(ServiceError::not_found(
                "access check failed, CHASM tree is closed for writes",
            ));
        }
        Ok(id)
    }

    /// Whether the component can change: no ancestor is closed. With `unpaused` it and its ancestors
    /// must not be paused either.
    fn is_accessible(&self, env: &Env, id: NodeId, unpaused: bool) -> Result<bool, ServiceError> {
        let node = self.node(id)?;
        if env.intent != Intent::Progress || node.is_detached() {
            return Ok(true);
        }
        let ctx = Context::new(self, env);
        let lifecycle_state = |id: NodeId| {
            let get = self.component_type(id)?.functions.lifecycle_state;
            get(&ctx, id)
        };
        let mut next = node.parent;
        while let Some(id) = next {
            let ancestor = self.node(id)?;
            if ancestor.component().is_some() {
                let state = lifecycle_state(id)?;
                let closed = state.is_closed()
                    || (ancestor.parent.is_none() && (self.terminated || env.completed));
                if closed || (unpaused && state.is_paused()) {
                    return Ok(false);
                }
            }
            if ancestor.is_detached() {
                break;
            }
            next = ancestor.parent;
        }
        Ok(!(unpaused && node.component().is_some() && lifecycle_state(id)?.is_paused()))
    }

    /// Reads a component.
    pub fn read<C: Component, R>(
        &self,
        backend: &dyn NodeBackend,
        reference: &ComponentRef,
        read: impl FnOnce(&Context<'_>, Handle<C>) -> Result<R, ServiceError>,
    ) -> Result<R, ServiceError> {
        let env = Env::new(backend, Intent::Observe);
        let component = self.typed(self.locate(&env, reference)?)?;
        read(&Context::new(self, &env), component)
    }

    /// Changes a component. Marks it, whatever the caller does. The tree must be discarded after an
    /// error of `update`.
    pub fn update<C: Component, R>(
        &mut self,
        backend: &mut dyn NodeBackend,
        reference: &ComponentRef,
        intent: Intent,
        update: impl FnOnce(&mut MutableContext<'_>, Handle<C>) -> Result<R, ServiceError>,
    ) -> Result<R, ServiceError> {
        let env = Env::new(backend, intent);
        let component = self.typed(self.locate(&env, reference)?)?;
        self.touch_component(component.id)?;
        update(&mut MutableContext::new(self, &env, backend), component)
    }

    /// Closes the execution by force.
    pub fn terminate(
        &mut self,
        backend: &mut dyn NodeBackend,
        request: &TerminateRequest,
        reason: &str,
    ) -> Result<(), ServiceError> {
        let env = Env::new(backend, Intent::Observe);
        self.touch_component(NodeId::ROOT)?;
        let root = self.component_type(NodeId::ROOT)?;
        let archetype = root.fqn.clone();
        let terminate = root.functions.terminate;
        terminate(
            &mut MutableContext::new(self, &env, backend),
            NodeId::ROOT,
            request,
        )?;
        self.terminated = true;
        defs::EXECUTION_FORCE_TERMINATIONS
            .with(backend.metrics())
            .record_with(
                1,
                &[
                    tags::namespace(env.namespace.name()),
                    tags::archetype(&archetype),
                    tags::reason(reason),
                ],
            );
        Ok(())
    }

    /// The execution is deleted once it is closed, so visibility does not need the closed state. Call
    /// this before [`Self::terminate`].
    pub fn set_delete_after_close(&mut self, delete_after_close: bool) {
        self.delete_after_close = delete_after_close;
    }

    fn request_ids_node(&self) -> Result<Option<NodeId>, ServiceError> {
        let root = self.node(NodeId::ROOT)?;
        Ok(root.children.get(request_ids::NODE_NAME).copied())
    }

    /// Whether [`Self::attach_request_id`] recorded an ID that did not expire since then.
    pub fn has_request_id(
        &self,
        id: &str,
        now: DateTime<Utc>,
        max_age_ns: i64,
    ) -> Result<bool, ServiceError> {
        Ok(match self.request_ids_node()? {
            Some(node) => request_ids::has(
                self.data::<ChasmRequestIDs>(node)?,
                id,
                to_proto_timestamp(now),
                max_age_ns,
            ),
            None => false,
        })
    }

    /// Records a request ID so that a request with the same ID is recognized. Marks only the node with
    /// the request IDs.
    pub fn attach_request_id(
        &mut self,
        backend: &dyn NodeBackend,
        id: String,
        max_count: i64,
        max_age_ns: i64,
    ) -> Result<(), ServiceError> {
        let env = Env::new(backend, Intent::Observe);
        let node = match self.request_ids_node()? {
            Some(node) => node,
            None => self.create_child(
                env.next,
                NodeId::ROOT,
                request_ids::NODE_NAME,
                Self::data_attributes(),
                boxed(ChasmRequestIDs::default()),
            )?,
        };
        // An error leaves the node marked, but then the caller discards the tree.
        request_ids::attach(
            self.data_mut(node)?,
            id,
            to_proto_timestamp(env.now),
            max_count,
            max_age_ns,
        )
    }

    /// Whether something has to be persisted.
    pub fn is_dirty(&self) -> bool {
        self.is_state_dirty() || !self.transaction.system_updated.is_empty()
    }

    /// Whether something has to be persisted and replicated.
    pub fn is_state_dirty(&self) -> bool {
        let root_dirty = self
            .nodes
            .get(&NodeId::ROOT)
            .is_some_and(|root| root.lineage_dirty);
        root_dirty || !self.transaction.updated.is_empty() || !self.transaction.deleted.is_empty()
    }

    /// The persisted nodes that changed after a transition, or all of them. Call this only between
    /// transactions.
    pub fn snapshot(
        &self,
        exclusive_min: Option<&VersionedTransition>,
    ) -> BTreeMap<String, ChasmNode> {
        self.nodes
            .values()
            .filter(|node| compare(node.last_update(), exclusive_min).is_gt())
            .map(|node| (node.path.clone(), node.stored.clone()))
            .collect()
    }
}
