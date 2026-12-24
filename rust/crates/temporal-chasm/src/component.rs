//! What libraries implement and use to describe components (`component.go`, `field.go`, `map.go`).
//!
//! A component is a marker type. Its data and children live in the tree and are reached through a
//! [`Context`] or [`MutableContext`] with a [`Handle`].

use std::any::{TypeId, type_name};
use std::collections::BTreeMap;
use std::fmt;
use std::marker::PhantomData;

use prost::{Message, Name};
use prost_types::Any;
use temporal_common::error::ServiceError;
use temporal_proto::temporal::api::common::v1::Payloads;

use crate::context::{Context, MutableContext};
use crate::search_attribute::SearchAttribute;

/// Identifies a node of a loaded tree. IDs are not reused, so one of a removed node stays invalid.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct NodeId(pub(crate) u64);

impl NodeId {
    pub(crate) const ROOT: Self = Self(0);
}

/// A component of type `C` in a tree.
pub struct Handle<C> {
    pub(crate) id: NodeId,
    component: PhantomData<fn() -> C>,
}

impl<C> Handle<C> {
    pub(crate) fn new(id: NodeId) -> Self {
        Self {
            id,
            component: PhantomData,
        }
    }

    pub fn id(self) -> NodeId {
        self.id
    }
}

impl<C> Clone for Handle<C> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<C> Copy for Handle<C> {}

impl<C> fmt::Debug for Handle<C> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}({})", type_name::<C>(), self.id.0)
    }
}

impl<C> PartialEq for Handle<C> {
    fn eq(&self, other: &Self) -> bool {
        self.id == other.id
    }
}

impl<C> Eq for Handle<C> {}

/// Paused is an open state. The last two are closed.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub enum LifecycleState {
    Running,
    Paused,
    Completed,
    Failed,
}

impl LifecycleState {
    pub fn is_closed(self) -> bool {
        self >= Self::Completed
    }
}

/// `TerminateComponentRequest`.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct TerminateRequest {
    pub identity: String,
    pub reason: String,
    pub details: Option<Payloads>,
    pub request_id: String,
}

pub trait Component: Sized + 'static {
    /// The data of the component itself. Go's only field of a protobuf type.
    type Data: Message + Default + Name + 'static;

    /// Every child that a component can have. Others are deleted when the component changes, as in Go
    /// after a field was removed from the struct.
    const FIELDS: &'static [Field] = &[];

    fn lifecycle_state(ctx: &Context, this: Handle<Self>) -> Result<LifecycleState, ServiceError>;

    /// For root components: `None` if the archetype has no search attributes of its own.
    fn search_attributes(
        _ctx: &Context,
        _this: Handle<Self>,
    ) -> Result<Option<Vec<SearchAttribute>>, ServiceError> {
        Ok(None)
    }

    /// For root components: `None` if the archetype has no memo of its own.
    fn memo(_ctx: &Context, _this: Handle<Self>) -> Result<Option<Any>, ServiceError> {
        Ok(None)
    }

    /// For root components: the execution is terminated by force.
    fn terminate(
        _ctx: &mut MutableContext,
        _this: Handle<Self>,
        _request: &TerminateRequest,
    ) -> Result<(), ServiceError> {
        Err(ServiceError::internal(
            "root node must implement RootComponent interface",
        ))
    }

    /// For root components: metadata for the context of the request.
    fn context_metadata(
        _ctx: &Context,
        _this: Handle<Self>,
    ) -> Result<BTreeMap<String, String>, ServiceError> {
        Ok(BTreeMap::new())
    }
}

/// A child in [`Component::FIELDS`], made with `def` of one of the types below.
#[derive(Clone, Copy)]
pub struct Field {
    pub(crate) name: &'static str,
    /// The component type, if the child is a single component.
    pub(crate) component: Option<fn() -> TypeId>,
}

macro_rules! field_types {
    ($($(#[$doc:meta])* $name:ident<$($param:ident),+>, $component:expr;)*) => {
        $($(#[$doc])*
        pub struct $name<$($param),+> {
            pub(crate) name: &'static str,
            types: PhantomData<fn() -> ($($param,)+)>,
        }

        impl<$($param: 'static),+> $name<$($param),+> {
            /// Takes the name of the Go field, which is persisted.
            pub const fn new(name: &'static str) -> Self {
                Self { name, types: PhantomData }
            }

            pub const fn def(self) -> Field {
                Field { name: self.name, component: $component }
            }
        }

        impl<$($param),+> Clone for $name<$($param),+> {
            fn clone(&self) -> Self {
                *self
            }
        }

        impl<$($param),+> Copy for $name<$($param),+> {})*
    };
}

field_types! {
    /// Go's `Field[C]` with a component.
    ComponentField<C>, Some(TypeId::of::<C>);
    /// Go's `Field[T]` with a protobuf message.
    DataField<T>, None;
    /// Go's `Map[K, C]` with components.
    ComponentMap<K, C>, None;
    /// Go's `Map[K, T]` with protobuf messages.
    DataMap<K, T>, None;
}

/// Keys of maps, which are persisted as names of nodes.
pub trait MapKey: Sized + 'static {
    fn to_name(&self) -> String;
    fn from_name(name: &str) -> Option<Self>;
}

impl MapKey for String {
    fn to_name(&self) -> String {
        self.clone()
    }

    fn from_name(name: &str) -> Option<Self> {
        Some(name.to_owned())
    }
}

macro_rules! integer_keys {
    ($($type:ty)*) => {
        $(impl MapKey for $type {
            fn to_name(&self) -> String {
                self.to_string()
            }

            fn from_name(name: &str) -> Option<Self> {
                name.parse().ok()
            }
        })*
    };
}

integer_keys!(i32 i64 u32 u64);
