//! Tasks of components (`task.go`, `registrable_task.go`).

use std::any::{Any, TypeId, type_name};

use chrono::{DateTime, Utc};
use prost::{Message, Name};
use prost_types::Timestamp;
use temporal_common::error::ServiceError;
use temporal_common::timestamp::{from_proto_timestamp, to_proto_timestamp};
use temporal_persistence::blob::DataBlob;
use temporal_persistence::serialization;

use crate::component::{Component, Handle, NodeId};
use crate::context::{Context, MutableContext};

/// Go's zero time, which stands for an immediate task.
const GO_ZERO_TIME: Timestamp = Timestamp {
    seconds: -62_135_596_800,
    nanos: 0,
};

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct TaskAttributes {
    /// `None` for as soon as possible.
    pub scheduled_time: Option<DateTime<Utc>>,
    /// Puts a side effect task on the outbound queue. Excludes a scheduled time.
    pub destination: String,
}

impl TaskAttributes {
    pub fn immediate() -> Self {
        Self::default()
    }

    pub fn at(time: DateTime<Utc>) -> Self {
        Self {
            scheduled_time: Some(time),
            destination: String::new(),
        }
    }

    pub fn to(destination: impl Into<String>) -> Self {
        Self {
            scheduled_time: None,
            destination: destination.into(),
        }
    }

    pub fn is_immediate(&self) -> bool {
        self.scheduled_time.is_none()
    }

    pub(crate) fn is_valid(&self) -> bool {
        self.destination.is_empty() || self.is_immediate()
    }
}

pub(crate) fn scheduled_time_to_proto(time: Option<DateTime<Utc>>) -> Timestamp {
    time.map_or(GO_ZERO_TIME, to_proto_timestamp)
}

/// Like Go's `AsTime`, a missing field is the epoch, not an immediate task.
pub(crate) fn scheduled_time_from_proto(time: Option<&Timestamp>) -> Option<DateTime<Utc>> {
    (time != Some(&GO_ZERO_TIME)).then(|| from_proto_timestamp(time))
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct TaskInvocation {
    pub attributes: TaskAttributes,
    /// Only known when a side effect task is about to be executed.
    pub attempt: u32,
}

/// Changes a component in a transaction. Must not have other effects.
pub trait PureTaskHandler: TaskHandler + Send + Sync {
    /// Whether the task still has to run. A successful run must make it invalid.
    fn validate(
        &self,
        ctx: &Context<'_>,
        component: Handle<Self::Component>,
        invocation: &TaskInvocation,
        task: &Self::Task,
    ) -> Result<bool, ServiceError>;

    fn execute(
        &self,
        ctx: &mut MutableContext<'_>,
        component: Handle<Self::Component>,
        attributes: &TaskAttributes,
        task: &Self::Task,
    ) -> Result<(), ServiceError>;
}

/// Works outside of a transaction. Execution is not ported yet.
pub trait SideEffectTaskHandler: TaskHandler + Send + Sync {
    /// Whether the task still has to run.
    fn validate(
        &self,
        ctx: &Context<'_>,
        component: Handle<Self::Component>,
        invocation: &TaskInvocation,
        task: &Self::Task,
    ) -> Result<bool, ServiceError>;
}

/// What happens to a new task if the component already has one of the same type.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Singleton {
    /// The new task replaces it.
    Replace,
    /// The new task is dropped.
    Ignore,
}

/// A type of tasks for [`Library::task`](crate::registry::Library::task).
pub struct TaskType {
    pub(crate) name: &'static str,
    /// The following two are set by the registration.
    pub(crate) fqn: String,
    pub(crate) id: u32,
    /// The type of the handler, which identifies the type of the task.
    pub(crate) handler_type: TypeId,
    pub(crate) handler_name: &'static str,
    pub(crate) pure: bool,
    pub(crate) singleton: Option<Singleton>,
    pub(crate) count_threshold: Option<i64>,
    pub(crate) group: String,
    pub(crate) handler: Box<dyn ErasedTaskHandler>,
}

impl TaskType {
    pub fn pure<H: PureTaskHandler>(name: &'static str, handler: H) -> Self {
        Self::new::<H>(name, true, Box::new(Pure(handler)))
    }

    pub fn side_effect<H: SideEffectTaskHandler>(name: &'static str, handler: H) -> Self {
        Self::new::<H>(name, false, Box::new(SideEffect(handler)))
    }

    fn new<H: 'static>(
        name: &'static str,
        pure: bool,
        handler: Box<dyn ErasedTaskHandler>,
    ) -> Self {
        Self {
            name,
            fqn: String::new(),
            id: 0,
            handler_type: TypeId::of::<H>(),
            handler_name: type_name::<H>(),
            pure,
            singleton: None,
            count_threshold: None,
            group: String::new(),
            handler,
        }
    }

    pub fn singleton(mut self, singleton: Singleton) -> Self {
        self.singleton = Some(singleton);
        self
    }

    /// Groups tasks on the outbound queue. Defaults to the full name.
    pub fn group(mut self, group: impl Into<String>) -> Self {
        self.group = group.into();
        self
    }

    /// Records metrics if an execution has more tasks of this type.
    pub fn count_metric(mut self, threshold: i64) -> Self {
        self.count_threshold = Some(threshold);
        self
    }

    pub fn full_name(&self) -> &str {
        &self.fqn
    }

    pub fn id(&self) -> u32 {
        self.id
    }

    pub fn task_group(&self) -> &str {
        &self.group
    }

    pub fn is_pure(&self) -> bool {
        self.pure
    }
}

pub(crate) type TaskValue = Box<dyn Any + Send + Sync>;

/// What a task belongs to and carries. The type that implements it identifies the type of the task.
pub trait TaskHandler: 'static {
    type Component: Component;
    type Task: Message + Default + Name + 'static;
}

/// A handler for tasks and components whose types were checked by the registry.
pub(crate) trait ErasedTaskHandler: Send + Sync {
    fn decode(&self, data: Option<&DataBlob>) -> Result<TaskValue, ServiceError>;

    fn encode(&self, task: &TaskValue) -> Result<DataBlob, ServiceError>;

    fn validate(
        &self,
        ctx: &Context<'_>,
        node: NodeId,
        invocation: &TaskInvocation,
        task: &TaskValue,
    ) -> Result<bool, ServiceError>;

    fn execute(
        &self,
        ctx: &mut MutableContext<'_>,
        node: NodeId,
        attributes: &TaskAttributes,
        task: &TaskValue,
    ) -> Result<(), ServiceError>;
}

struct Pure<H>(H);
struct SideEffect<H>(H);

fn decode<T: Message + Default + Name + 'static>(
    data: Option<&DataBlob>,
) -> Result<TaskValue, ServiceError> {
    let task: T = match data {
        Some(blob) if !blob.data.is_empty() => serialization::decode(blob)?,
        _ => T::default(),
    };
    Ok(Box::new(task))
}

fn encode<T: Message + 'static>(task: &TaskValue) -> Result<DataBlob, ServiceError> {
    Ok(serialization::encode(cast::<T>(task)?))
}

fn cast<T: 'static>(task: &TaskValue) -> Result<&T, ServiceError> {
    task.downcast_ref()
        .ok_or_else(|| ServiceError::internal("the task has another type"))
}

impl<H: PureTaskHandler> ErasedTaskHandler for Pure<H> {
    fn decode(&self, data: Option<&DataBlob>) -> Result<TaskValue, ServiceError> {
        decode::<H::Task>(data)
    }

    fn encode(&self, task: &TaskValue) -> Result<DataBlob, ServiceError> {
        encode::<H::Task>(task)
    }

    fn validate(
        &self,
        ctx: &Context<'_>,
        node: NodeId,
        invocation: &TaskInvocation,
        task: &TaskValue,
    ) -> Result<bool, ServiceError> {
        self.0
            .validate(ctx, ctx.handle(node)?, invocation, cast(task)?)
    }

    fn execute(
        &self,
        ctx: &mut MutableContext<'_>,
        node: NodeId,
        attributes: &TaskAttributes,
        task: &TaskValue,
    ) -> Result<(), ServiceError> {
        let component = ctx.handle(node)?;
        self.0.execute(ctx, component, attributes, cast(task)?)
    }
}

impl<H: SideEffectTaskHandler> ErasedTaskHandler for SideEffect<H> {
    fn decode(&self, data: Option<&DataBlob>) -> Result<TaskValue, ServiceError> {
        decode::<H::Task>(data)
    }

    fn encode(&self, task: &TaskValue) -> Result<DataBlob, ServiceError> {
        encode::<H::Task>(task)
    }

    fn validate(
        &self,
        ctx: &Context<'_>,
        node: NodeId,
        invocation: &TaskInvocation,
        task: &TaskValue,
    ) -> Result<bool, ServiceError> {
        self.0
            .validate(ctx, ctx.handle(node)?, invocation, cast(task)?)
    }

    fn execute(
        &self,
        _ctx: &mut MutableContext<'_>,
        _node: NodeId,
        _attributes: &TaskAttributes,
        _task: &TaskValue,
    ) -> Result<(), ServiceError> {
        Err(ServiceError::internal(
            "ExecutePureTask called on a SideEffect task",
        ))
    }
}
