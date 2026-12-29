//! What components and task handlers use to reach the tree (`context.go`, `field.go`, `map.go`,
//! `parent_pointer.go`).
//!
//! Getting a component or data through a [`MutableContext`] marks its node as changed, even if the
//! caller only reads it. See `doc/memory/chasm.md`.

use chrono::{DateTime, Utc};
use prost::{Message, Name};
use temporal_common::error::ServiceError;
use temporal_namespace::Namespace;
use temporal_proto::temporal::api::enums::v1::WorkflowExecutionStatus as Status;
use temporal_proto::temporal::server::api::enums::v1::WorkflowExecutionState as State;
use temporal_proto::temporal::server::api::persistence::v1::VersionedTransition;

use crate::backend::{NodeBackend, WorkflowBackend};
use crate::component::{
    Component, ComponentField, ComponentMap, DataField, DataMap, Handle, MapKey, NodeId,
};
use crate::component_ref::{ComponentRef, ExecutionKey};
use crate::live::{Tree, boxed};
use crate::scheduler::Tweakables;
use crate::task::{TaskAttributes, TaskHandler};

/// How a caller means to use a component (`OperationIntent`).
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum Intent {
    /// Only reads. Always allowed. Also what Go does if nothing is specified.
    #[default]
    Observe,
    /// Refused if an ancestor is closed, unless the component is detached.
    Progress,
}

/// The state of the execution when the context was created. The time is constant.
#[derive(Clone, Debug)]
pub(crate) struct Env {
    pub key: ExecutionKey,
    pub namespace: Namespace,
    pub now: DateTime<Utc>,
    pub current: Option<VersionedTransition>,
    /// What the current transaction will be.
    pub next: VersionedTransition,
    pub completed: bool,
    pub status: Status,
    pub intent: Intent,
    pub scheduler: Tweakables,
}

impl Env {
    pub fn new(backend: &dyn NodeBackend, intent: Intent) -> Self {
        Self {
            key: backend.execution_key(),
            namespace: backend.namespace().clone(),
            now: backend.now(),
            current: backend.current_versioned_transition(),
            next: VersionedTransition {
                namespace_failover_version: backend.current_version(),
                transition_count: backend.next_transition_count(),
            },
            completed: backend.execution_state().state == State::Completed as i32,
            status: backend.execution_state().status(),
            intent,
            scheduler: backend.scheduler_tweakables(),
        }
    }
}

/// Reads the tree.
#[derive(Clone, Copy)]
pub struct Context<'a> {
    tree: &'a Tree,
    env: &'a Env,
}

/// Changes the tree.
pub struct MutableContext<'a> {
    tree: &'a mut Tree,
    env: &'a Env,
    backend: &'a mut dyn NodeBackend,
}

fn missing(what: &str) -> ServiceError {
    ServiceError::internal(format!("field value of type {what} not found"))
}

impl<'a> Context<'a> {
    pub(crate) fn new(tree: &'a Tree, env: &'a Env) -> Self {
        Self { tree, env }
    }

    pub fn execution_key(&self) -> &'a ExecutionKey {
        &self.env.key
    }

    pub fn namespace(&self) -> &'a Namespace {
        &self.env.namespace
    }

    pub fn now(&self) -> DateTime<Utc> {
        self.env.now
    }

    pub(crate) fn scheduler_tweakables(&self) -> Tweakables {
        self.env.scheduler
    }

    /// The status in the mutable state. Only that of a workflow is not derived from its component.
    pub(crate) fn execution_status(&self) -> Status {
        self.env.status
    }

    /// The component with an ID, for example one from [`Self::parent_as`].
    pub fn handle<C: Component>(&self, id: NodeId) -> Result<Handle<C>, ServiceError> {
        self.tree.typed(id)
    }

    /// The names from the root to a component. The root has none.
    pub fn path<C>(&self, component: Handle<C>) -> Result<Vec<String>, ServiceError> {
        self.tree.names(component.id)
    }

    /// A reference to the state at the start of the transaction.
    pub fn reference<C>(&self, component: Handle<C>) -> Result<ComponentRef, ServiceError> {
        self.tree.reference(self.env, component.id)
    }

    pub fn data<C: Component>(&self, component: Handle<C>) -> Result<&'a C::Data, ServiceError> {
        self.tree.component_data::<C>(component.id)
    }

    pub fn component<P, C: Component>(
        &self,
        parent: Handle<P>,
        field: ComponentField<C>,
    ) -> Result<Option<Handle<C>>, ServiceError> {
        self.tree
            .target(parent.id, field.name())?
            .map(|id| self.tree.typed(id))
            .transpose()
    }

    pub fn data_field<P, T: Message + Default + Name + 'static>(
        &self,
        parent: Handle<P>,
        field: DataField<T>,
    ) -> Result<Option<&'a T>, ServiceError> {
        self.tree
            .target(parent.id, field.name())?
            .map(|id| self.tree.data(id))
            .transpose()
    }

    /// The keys of a map in the order of their names.
    pub fn keys<P, K: MapKey, C>(
        &self,
        parent: Handle<P>,
        map: ComponentMap<K, C>,
    ) -> Result<Vec<K>, ServiceError> {
        self.tree.keys(parent.id, map.name())
    }

    pub fn data_keys<P, K: MapKey, T>(
        &self,
        parent: Handle<P>,
        map: DataMap<K, T>,
    ) -> Result<Vec<K>, ServiceError> {
        self.tree.keys(parent.id, map.name())
    }

    pub fn item<P, K: MapKey, C: Component>(
        &self,
        parent: Handle<P>,
        map: ComponentMap<K, C>,
        key: &K,
    ) -> Result<Option<Handle<C>>, ServiceError> {
        self.tree
            .item(parent.id, map.name(), &key.to_name())?
            .map(|id| self.tree.typed(id))
            .transpose()
    }

    pub fn data_item<P, K: MapKey, T: Message + Default + Name + 'static>(
        &self,
        parent: Handle<P>,
        map: DataMap<K, T>,
        key: &K,
    ) -> Result<Option<&'a T>, ServiceError> {
        self.tree
            .item(parent.id, map.name(), &key.to_name())?
            .map(|id| self.tree.data(id))
            .transpose()
    }

    /// The nearest component above, or `None` for the root.
    pub fn parent<P: Component, C>(
        &self,
        component: Handle<C>,
    ) -> Result<Option<Handle<P>>, ServiceError> {
        self.tree
            .parent_component(component.id)?
            .map(|id| self.tree.typed(id))
            .transpose()
    }

    /// The nearest component above as something that several types implement, see
    /// [`ComponentType::implements`](crate::registry::ComponentType::implements).
    pub fn parent_as<T: ?Sized + Sync + 'static, C>(
        &self,
        component: Handle<C>,
    ) -> Result<Option<(NodeId, &'static T)>, ServiceError> {
        self.tree
            .parent_component(component.id)?
            .map(|id| Ok((id, self.tree.implementation::<T>(id)?)))
            .transpose()
    }
}

impl<'a> MutableContext<'a> {
    pub(crate) fn new(tree: &'a mut Tree, env: &'a Env, backend: &'a mut dyn NodeBackend) -> Self {
        Self { tree, env, backend }
    }

    pub(crate) fn workflow(&mut self) -> Result<&mut dyn WorkflowBackend, ServiceError> {
        self.backend
            .workflow()
            .ok_or_else(|| ServiceError::internal("the CHASM execution is not a workflow"))
    }

    /// Reads without marking anything as changed. Go's libraries do this with a separate context.
    pub fn as_context(&self) -> Context<'_> {
        Context::new(self.tree, self.env)
    }

    pub fn execution_key(&self) -> &'a ExecutionKey {
        &self.env.key
    }

    pub fn namespace(&self) -> &'a Namespace {
        &self.env.namespace
    }

    pub fn now(&self) -> DateTime<Utc> {
        self.env.now
    }

    pub(crate) fn scheduler_tweakables(&self) -> Tweakables {
        self.env.scheduler
    }

    /// Like Go's access through a mutable context, this marks the component.
    pub fn handle<C: Component>(&mut self, id: NodeId) -> Result<Handle<C>, ServiceError> {
        let handle = self.tree.typed(id)?;
        self.tree.touch_component(id)?;
        Ok(handle)
    }

    pub fn path<C>(&self, component: Handle<C>) -> Result<Vec<String>, ServiceError> {
        self.tree.names(component.id)
    }

    pub fn reference<C>(&self, component: Handle<C>) -> Result<ComponentRef, ServiceError> {
        self.tree.reference(self.env, component.id)
    }

    pub fn data<C: Component>(&self, component: Handle<C>) -> Result<&C::Data, ServiceError> {
        self.tree.component_data::<C>(component.id)
    }

    pub fn data_mut<C: Component>(
        &mut self,
        component: Handle<C>,
    ) -> Result<&mut C::Data, ServiceError> {
        self.tree.typed::<C>(component.id)?;
        self.tree.touch_component(component.id)?;
        self.tree.value_mut(component.id)
    }

    pub fn component<P, C: Component>(
        &mut self,
        parent: Handle<P>,
        field: ComponentField<C>,
    ) -> Result<Option<Handle<C>>, ServiceError> {
        self.tree
            .target(parent.id, field.name())?
            .map(|id| self.handle(id))
            .transpose()
    }

    pub fn data_field<P, T: Message + Default + Name + 'static>(
        &mut self,
        parent: Handle<P>,
        field: DataField<T>,
    ) -> Result<Option<&mut T>, ServiceError> {
        match self.tree.target(parent.id, field.name())? {
            Some(id) => self.tree.data_mut(id).map(Some),
            None => Ok(None),
        }
    }

    pub fn keys<P, K: MapKey, C>(
        &self,
        parent: Handle<P>,
        map: ComponentMap<K, C>,
    ) -> Result<Vec<K>, ServiceError> {
        self.tree.keys(parent.id, map.name())
    }

    pub fn data_keys<P, K: MapKey, T>(
        &self,
        parent: Handle<P>,
        map: DataMap<K, T>,
    ) -> Result<Vec<K>, ServiceError> {
        self.tree.keys(parent.id, map.name())
    }

    pub fn item<P, K: MapKey, C: Component>(
        &mut self,
        parent: Handle<P>,
        map: ComponentMap<K, C>,
        key: &K,
    ) -> Result<Option<Handle<C>>, ServiceError> {
        self.tree
            .item(parent.id, map.name(), &key.to_name())?
            .map(|id| self.handle(id))
            .transpose()
    }

    pub fn data_item<P, K: MapKey, T: Message + Default + Name + 'static>(
        &mut self,
        parent: Handle<P>,
        map: DataMap<K, T>,
        key: &K,
    ) -> Result<Option<&mut T>, ServiceError> {
        match self.tree.item(parent.id, map.name(), &key.to_name())? {
            Some(id) => self.tree.data_mut(id).map(Some),
            None => Ok(None),
        }
    }

    pub fn parent<P: Component, C>(
        &mut self,
        component: Handle<C>,
    ) -> Result<Option<Handle<P>>, ServiceError> {
        self.tree
            .parent_component(component.id)?
            .map(|id| self.handle(id))
            .transpose()
    }

    pub fn parent_as<T: ?Sized + Sync + 'static, C>(
        &mut self,
        component: Handle<C>,
    ) -> Result<Option<(NodeId, &'static T)>, ServiceError> {
        let Some(id) = self.tree.parent_component(component.id)? else {
            return Ok(None);
        };
        self.tree.touch_component(id)?;
        Ok(Some((id, self.tree.implementation::<T>(id)?)))
    }

    /// Creates a component in a field. What was there is deleted.
    pub fn set_component<P: Component, C: Component>(
        &mut self,
        parent: Handle<P>,
        field: ComponentField<C>,
        data: C::Data,
    ) -> Result<Handle<C>, ServiceError> {
        self.create_component(parent, field, data, false)
    }

    /// Like [`Self::set_component`], but the component can change after an ancestor was closed, even
    /// if its type is not registered as detached.
    pub fn set_detached_component<P: Component, C: Component>(
        &mut self,
        parent: Handle<P>,
        field: ComponentField<C>,
        data: C::Data,
    ) -> Result<Handle<C>, ServiceError> {
        self.create_component(parent, field, data, true)
    }

    fn create_component<P: Component, C: Component>(
        &mut self,
        parent: Handle<P>,
        field: ComponentField<C>,
        data: C::Data,
        detached: bool,
    ) -> Result<Handle<C>, ServiceError> {
        self.tree.declared::<P>(parent.id, field.name())?;
        let attributes = self.tree.component_attributes::<C>(detached)?;
        self.tree
            .create_child(
                self.env.next,
                parent.id,
                field.name(),
                attributes,
                boxed(data),
            )
            .map(Handle::new)
    }

    pub fn insert_component<P: Component, K: MapKey, C: Component>(
        &mut self,
        parent: Handle<P>,
        map: ComponentMap<K, C>,
        key: &K,
        data: C::Data,
    ) -> Result<Handle<C>, ServiceError> {
        self.tree.declared::<P>(parent.id, map.name())?;
        let attributes = self.tree.component_attributes::<C>(false)?;
        self.tree
            .create_item(
                self.env.next,
                parent.id,
                map.name(),
                &key.to_name(),
                attributes,
                boxed(data),
            )
            .map(Handle::new)
    }

    pub fn set_data<P: Component, T: Message + Default + Name + 'static>(
        &mut self,
        parent: Handle<P>,
        field: DataField<T>,
        data: T,
    ) -> Result<(), ServiceError> {
        self.tree.declared::<P>(parent.id, field.name())?;
        self.tree.create_child(
            self.env.next,
            parent.id,
            field.name(),
            Tree::data_attributes(),
            boxed(data),
        )?;
        Ok(())
    }

    pub fn insert_data<P: Component, K: MapKey, T: Message + Default + Name + 'static>(
        &mut self,
        parent: Handle<P>,
        map: DataMap<K, T>,
        key: &K,
        data: T,
    ) -> Result<(), ServiceError> {
        self.tree.declared::<P>(parent.id, map.name())?;
        self.tree.create_item(
            self.env.next,
            parent.id,
            map.name(),
            &key.to_name(),
            Tree::data_attributes(),
            boxed(data),
        )?;
        Ok(())
    }

    /// Sets a field to a pointer to an ancestor. Fails when the transaction is closed if the target is
    /// no longer in the tree or not an ancestor.
    pub fn point_to_component<P: Component, C: Component>(
        &mut self,
        parent: Handle<P>,
        field: ComponentField<C>,
        target: Handle<C>,
    ) -> Result<(), ServiceError> {
        self.tree.declared::<P>(parent.id, field.name())?;
        self.tree
            .create_pointer(self.env.next, parent.id, field.name(), target.id)
    }

    /// Sets a field to a pointer to data in a field of any component.
    pub fn point_to_data<P: Component, Q: Component, T: Message + Default + Name + 'static>(
        &mut self,
        parent: Handle<P>,
        field: DataField<T>,
        owner: Handle<Q>,
        target: DataField<T>,
    ) -> Result<(), ServiceError> {
        self.tree.declared::<P>(parent.id, field.name())?;
        let id = self
            .tree
            .target(owner.id, target.name())?
            .ok_or_else(|| missing(target.name()))?;
        self.tree
            .create_pointer(self.env.next, parent.id, field.name(), id)
    }

    /// Empties a field. Does nothing if it is empty.
    pub fn remove_component<P: Component, C>(
        &mut self,
        parent: Handle<P>,
        field: ComponentField<C>,
    ) -> Result<(), ServiceError> {
        self.tree.remove(parent.id, field.name())
    }

    pub fn remove_data<P: Component, T>(
        &mut self,
        parent: Handle<P>,
        field: DataField<T>,
    ) -> Result<(), ServiceError> {
        self.tree.remove(parent.id, field.name())
    }

    pub fn remove_item<P: Component, K: MapKey, C>(
        &mut self,
        parent: Handle<P>,
        map: ComponentMap<K, C>,
        key: &K,
    ) -> Result<(), ServiceError> {
        self.tree.remove_item(parent.id, map.name(), &key.to_name())
    }

    pub fn remove_data_item<P: Component, K: MapKey, T>(
        &mut self,
        parent: Handle<P>,
        map: DataMap<K, T>,
        key: &K,
    ) -> Result<(), ServiceError> {
        self.tree.remove_item(parent.id, map.name(), &key.to_name())
    }

    /// Adds a task of the type that `H` handles. An immediate pure task runs when the transaction is
    /// closed, others are persisted then.
    pub fn add_task<H: TaskHandler>(
        &mut self,
        component: Handle<H::Component>,
        attributes: TaskAttributes,
        task: H::Task,
    ) -> Result<(), ServiceError> {
        self.tree
            .add_task::<H>(component.id, attributes, Box::new(task))
    }
}
