//! The types of components and tasks (`registry.go`, `registrable_component.go`). Their IDs are
//! persisted. Components and tasks have separate namespaces.

use std::any::{Any, TypeId, type_name};
use std::collections::{BTreeMap, HashMap};

use prost::{Message, Name};
use temporal_common::error::ServiceError;
use temporal_namespace::Namespace;
use temporal_persistence::blob::DataBlob;
use temporal_persistence::serialization::Stored;

use crate::component::{Component, Handle, LifecycleState, NodeId, TerminateRequest};
use crate::context::{Context, MutableContext};
use crate::live::AnyValue;
use crate::search_attribute::SearchAttribute;
use crate::task::{TaskHandler, TaskType};
use crate::type_id::{callback_component_id, fully_qualified_name, generate_type_id};

#[derive(Default)]
pub struct Registry {
    components: Types,
    tasks: Types,
    component_types: HashMap<u32, ComponentType>,
    component_ids: HashMap<TypeId, u32>,
    task_types: HashMap<u32, TaskType>,
    task_ids: HashMap<TypeId, u32>,
}

/// Components and tasks that belong together.
pub struct Library {
    name: &'static str,
    components: Vec<ComponentType>,
    tasks: Vec<TaskType>,
}

impl Library {
    pub fn new(name: &'static str) -> Self {
        Self {
            name,
            components: Vec::new(),
            tasks: Vec::new(),
        }
    }

    pub fn component(mut self, component: ComponentType) -> Self {
        self.components.push(component);
        self
    }

    pub fn task(mut self, task: TaskType) -> Self {
        self.tasks.push(task);
        self
    }
}

type PrincipalsEnabled = Box<dyn Fn(&Namespace) -> bool + Send + Sync>;

type Shared = Box<dyn Any + Send + Sync>;

/// A type of components for [`Library::component`].
pub struct ComponentType {
    pub(crate) name: &'static str,
    /// The following two are set by the registration.
    pub(crate) fqn: String,
    pub(crate) id: u32,
    rust_type: TypeId,
    pub(crate) fields: &'static [&'static str],
    pub(crate) detached: bool,
    pub(crate) record_principals: Option<PrincipalsEnabled>,
    /// `&'static T` by the type of `T`.
    implementations: HashMap<TypeId, Shared>,
    pub(crate) functions: Functions,
}

/// The functions of a [`Component`], with nodes in place of handles.
#[derive(Clone, Copy)]
pub(crate) struct Functions {
    pub decode: fn(Option<&DataBlob>) -> Result<Box<dyn AnyValue>, ServiceError>,
    pub lifecycle_state: fn(&Context<'_>, NodeId) -> Result<LifecycleState, ServiceError>,
    pub search_attributes:
        fn(&Context<'_>, NodeId) -> Result<Option<Vec<SearchAttribute>>, ServiceError>,
    pub memo: fn(&Context<'_>, NodeId) -> Result<Option<prost_types::Any>, ServiceError>,
    pub terminate:
        fn(&mut MutableContext<'_>, NodeId, &TerminateRequest) -> Result<(), ServiceError>,
}

/// Data that is not there is empty.
pub(crate) fn decode<T: Message + Default + Name + 'static>(
    data: Option<&DataBlob>,
) -> Result<Box<dyn AnyValue>, ServiceError> {
    Ok(Box::new(match data {
        Some(blob) if !blob.data.is_empty() => Stored::<T>::from_blob(blob)?,
        _ => Stored::<T>::default(),
    }))
}

impl ComponentType {
    pub fn new<C: Component>(name: &'static str) -> Self {
        Self {
            name,
            fqn: String::new(),
            id: 0,
            rust_type: TypeId::of::<C>(),
            fields: C::FIELDS,
            detached: false,
            record_principals: None,
            implementations: HashMap::new(),
            functions: Functions {
                decode: decode::<C::Data>,
                lifecycle_state: |ctx, id| C::lifecycle_state(ctx, Handle::new(id)),
                search_attributes: |ctx, id| C::search_attributes(ctx, Handle::new(id)),
                memo: |ctx, id| C::memo(ctx, Handle::new(id)),
                terminate: |ctx, id, request| C::terminate(ctx, Handle::new(id), request),
            },
        }
    }

    /// These components can change after an ancestor was closed.
    pub fn detached(mut self) -> Self {
        self.detached = true;
        self
    }

    /// Records who started and closed an execution with this root component.
    pub fn record_principals(
        mut self,
        enabled: impl Fn(&Namespace) -> bool + Send + Sync + 'static,
    ) -> Self {
        self.record_principals = Some(Box::new(enabled));
        self
    }

    /// Lets children use this component without knowing its type, as in Go with a `ParentPtr` to an
    /// interface. `T` is a trait object.
    pub fn implements<T: ?Sized + Sync + 'static>(mut self, implementation: &'static T) -> Self {
        self.implementations
            .insert(TypeId::of::<T>(), Box::new(implementation));
        self
    }

    pub(crate) fn implementation<T: ?Sized + Sync + 'static>(&self) -> Option<&'static T> {
        self.implementations
            .get(&TypeId::of::<T>())?
            .downcast_ref::<&'static T>()
            .copied()
    }

    pub fn full_name(&self) -> &str {
        &self.fqn
    }

    pub fn id(&self) -> u32 {
        self.id
    }

    /// Whether `detached` applies to a node of this type.
    pub(crate) fn always_detached(id: u32) -> bool {
        id == callback_component_id() || id == crate::visibility::component_id()
    }
}

#[derive(Default)]
pub struct Types {
    names: BTreeMap<u32, String>,
    ids: HashMap<String, u32>,
}

fn validate(name: &str) -> Result<(), String> {
    if name.is_empty() {
        return Err("name must not be empty".into());
    }
    if name.starts_with(|c: char| c.is_ascii_digit())
        || !name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
    {
        return Err(format!("invalid CHASM identifier {name:?}"));
    }
    Ok(())
}

impl Registry {
    pub fn components(&self) -> &Types {
        &self.components
    }

    pub fn tasks(&self) -> &Types {
        &self.tasks
    }

    pub fn register_component(
        &mut self,
        library: &str,
        name: &str,
        fields: &[&str],
    ) -> Result<u32, String> {
        if let Some(field) = fields.iter().find(|f| f.starts_with("__chasm")) {
            return Err(format!("reserved CHASM field name {field}"));
        }
        self.components.insert(library, name, true)
    }

    pub fn register_task(&mut self, library: &str, name: &str) -> Result<u32, String> {
        self.tasks.insert(library, name, false)
    }

    pub fn register(&mut self, library: Library) -> Result<(), String> {
        for mut component in library.components {
            if self.component_ids.contains_key(&component.rust_type) {
                return Err(format!(
                    "the type of {} is already registered",
                    component.name
                ));
            }
            let id = self.register_component(library.name, component.name, component.fields)?;
            component.fqn = fully_qualified_name(library.name, component.name);
            component.id = id;
            self.component_ids.insert(component.rust_type, id);
            self.component_types.insert(id, component);
        }
        for mut task in library.tasks {
            if self.task_ids.contains_key(&task.handler_type) {
                return Err(format!("{} is already registered", task.handler_name));
            }
            let id = self.register_task(library.name, task.name)?;
            task.fqn = fully_qualified_name(library.name, task.name);
            task.id = id;
            if task.group.is_empty() {
                task.group.clone_from(&task.fqn);
            }
            self.task_ids.insert(task.handler_type, id);
            self.task_types.insert(id, task);
        }
        Ok(())
    }

    pub fn component_type(&self, id: u32) -> Option<&ComponentType> {
        self.component_types.get(&id)
    }

    pub fn component_type_of<C: Component>(&self) -> Result<&ComponentType, ServiceError> {
        self.component_ids
            .get(&TypeId::of::<C>())
            .and_then(|id| self.component_types.get(id))
            .ok_or_else(|| {
                ServiceError::internal(format!(
                    "component type is not registered: {}",
                    type_name::<C>()
                ))
            })
    }

    pub fn task_type(&self, id: u32) -> Option<&TaskType> {
        self.task_types.get(&id)
    }

    pub fn task_type_of<H: TaskHandler>(&self) -> Result<&TaskType, ServiceError> {
        self.task_ids
            .get(&TypeId::of::<H>())
            .and_then(|id| self.task_types.get(id))
            .ok_or_else(|| {
                ServiceError::internal(format!("task type is not registered: {}", type_name::<H>()))
            })
    }
}

impl Types {
    fn insert(&mut self, library: &str, name: &str, component: bool) -> Result<u32, String> {
        validate(library)?;
        validate(name)?;
        let fqn = fully_qualified_name(library, name);
        let id = generate_type_id(&fqn);
        if component && id == 0 {
            return Err(format!("reserved archetype ID for {fqn}"));
        }
        if let Some(existing) = self.names.get(&id) {
            if existing == &fqn {
                return Err(format!("{fqn} is already registered"));
            }
            return Err(format!("ID {id} collision between {fqn} and {existing}"));
        }
        self.names.insert(id, fqn.clone());
        self.ids.insert(fqn, id);
        Ok(id)
    }

    pub fn name(&self, id: u32) -> Option<&str> {
        self.names.get(&id).map(String::as_str)
    }

    pub fn id(&self, name: &str) -> Option<u32> {
        self.ids.get(name).copied()
    }

    pub fn iter(&self) -> impl Iterator<Item = (u32, &str)> {
        self.names.iter().map(|(&id, name)| (id, name.as_str()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_invalid_registrations_without_modifying_indices() {
        let mut r = Registry::default();
        for name in ["", "1a", "a.b", "é", "a\n"] {
            assert!(r.register_task(name, "_").is_err());
            assert!(r.register_component("_", name, &[]).is_err());
        }
        assert!(r.register_component("L", "A", &["__chasmX"]).is_err());
        let id = r.register_component("L", "A", &[]).unwrap();
        assert!(r.register_component("L", "A", &[]).is_err());
        assert_eq!(r.register_task("L", "A").unwrap(), id);
        assert_eq!(r.components().name(id), Some("L.A"));
        assert_eq!(r.tasks().id("L.A"), Some(id));
    }

    #[test]
    #[ignore = "needs the Go registry fixture from evals/chasm"]
    fn go_registry() {
        let path = std::env::var("CHASM_IDS").unwrap() + ".types";
        let data = std::fs::read_to_string(path).unwrap();
        let mut r = Registry::default();
        for line in data.lines() {
            let mut parts = line.split_whitespace();
            let kind = parts.next().unwrap();
            let id: u32 = parts.next().unwrap().parse().unwrap();
            let (lib, name) = parts.next().unwrap().split_once('.').unwrap();
            let actual = match kind {
                "component" => r.register_component(lib, name, &[]),
                "task" => r.register_task(lib, name),
                _ => panic!("unexpected type {kind}"),
            };
            assert_eq!(actual.unwrap(), id);
        }
        let mut output = String::new();
        for (kind, types) in [("component", r.components()), ("task", r.tasks())] {
            use std::fmt::Write;
            for (id, name) in types.iter() {
                writeln!(output, "{kind} {id} {name}").unwrap();
            }
        }
        assert!(!output.is_empty());
        assert_eq!(output, data);
    }
}
