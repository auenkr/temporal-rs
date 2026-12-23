//! Task queue identity: names of task queues and of their partitions, as they appear in RPCs and
//! as they are routed to matching hosts.

use std::sync::Arc;

use temporal_proto::temporal::{
    api::{
        enums::v1::{TaskQueueKind, TaskQueueType},
        taskqueue::v1::TaskQueue as TaskQueueProto,
    },
    server::api::taskqueue::v1::{TaskQueuePartition, task_queue_partition::PartitionId},
};

use crate::{enums::GoEnum, error::ServiceError, go::Duration, primitives};

const NON_ROOT_PREFIX: &str = "/_sys/";

/// A task queue name in a namespace, for all task types.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct TaskQueueFamily {
    namespace_id: Arc<str>,
    name: Arc<str>,
}

impl TaskQueueFamily {
    /// Rejects names of partitions.
    pub fn new(namespace_id: &str, name: &str) -> Result<Self, ServiceError> {
        if name.starts_with(NON_ROOT_PREFIX) {
            return Err(reserved_family(name));
        }
        Ok(Self::unchecked(namespace_id, name))
    }

    pub fn unchecked(namespace_id: &str, name: &str) -> Self {
        Self {
            namespace_id: namespace_id.into(),
            name: name.into(),
        }
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn namespace_id(&self) -> &str {
        &self.namespace_id
    }

    pub fn task_queue(&self, task_type: TaskQueueType) -> TaskQueue {
        TaskQueue {
            family: self.clone(),
            task_type: task_type.into(),
        }
    }
}

/// One task type of a [`TaskQueueFamily`]. The type is kept as a number because Go passes values
/// it does not know through as well.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct TaskQueue {
    family: TaskQueueFamily,
    task_type: i32,
}

impl TaskQueue {
    fn unchecked(namespace_id: &str, name: &str, task_type: i32) -> Self {
        Self {
            family: TaskQueueFamily::unchecked(namespace_id, name),
            task_type,
        }
    }

    pub fn name(&self) -> &str {
        self.family.name()
    }

    pub fn namespace_id(&self) -> &str {
        self.family.namespace_id()
    }

    pub fn family(&self) -> &TaskQueueFamily {
        &self.family
    }

    pub fn task_type(&self) -> i32 {
        self.task_type
    }

    pub fn root_partition(&self) -> Partition {
        self.normal_partition(0)
    }

    pub fn normal_partition(&self, id: i64) -> Partition {
        self.partition(PartitionKind::Normal(id))
    }

    pub fn sticky_partition(&self, sticky_name: &str) -> Partition {
        self.partition(PartitionKind::Sticky(sticky_name.into()))
    }

    pub fn worker_commands_partition(&self) -> Partition {
        self.partition(PartitionKind::WorkerCommands)
    }

    fn partition(&self, kind: PartitionKind) -> Partition {
        Partition {
            task_queue: self.clone(),
            kind,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum PartitionKind {
    /// Partition 0 is the root.
    Normal(i64),
    /// The queue of one worker, by its name. The normal name of the task queue may be missing.
    Sticky(Arc<str>),
    WorkerCommands,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Partition {
    task_queue: TaskQueue,
    kind: PartitionKind,
}

/// Identifies a partition. Unlike [`Partition`] it ignores the normal name of sticky queues.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct PartitionKey {
    namespace_id: Arc<str>,
    name: Arc<str>,
    partition_id: i64,
    task_type: i32,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum ParentError {
    #[error("root task queue partition has no parent")]
    NoParent,
    #[error("invalid task queue partition branching degree")]
    InvalidDegree,
}

impl Partition {
    pub fn from_proto(
        proto: &TaskQueueProto,
        namespace_id: &str,
        task_type: i32,
    ) -> Result<Self, ServiceError> {
        let (base_name, partition) = parse_rpc_name(&proto.name)?;
        let kind = TaskQueueKind::try_from(proto.kind).unwrap_or_default();
        let normal_name = &proto.normal_name;
        if !normal_name.is_empty() && kind != TaskQueueKind::Sticky {
            return Err(ServiceError::invalid_argument(format!(
                "only sticky queues can have normal name. tq: {base_name}, normal name: {normal_name}"
            )));
        }
        match kind {
            TaskQueueKind::Sticky => {
                if partition != 0 {
                    // Go does not use a service error here.
                    return Err(ServiceError::unknown(format!(
                        "only sticky partitions can not have non-zero partition ID. base name: {base_name}, normal name: {normal_name}"
                    )));
                }
                Ok(TaskQueue::unchecked(namespace_id, normal_name, task_type)
                    .sticky_partition(base_name))
            }
            TaskQueueKind::WorkerCommands => {
                if partition != 0 {
                    return Err(ServiceError::invalid_argument(format!(
                        "worker-commands partitions cannot have non-zero partition ID. base name: {base_name}"
                    )));
                }
                if task_type != TaskQueueType::Nexus as i32 {
                    return Err(ServiceError::invalid_argument(format!(
                        "worker-commands partitions must have nexus task type, got: {}. base name: {base_name}",
                        TaskQueueType::go_name_of(task_type)
                    )));
                }
                Ok(TaskQueue::unchecked(namespace_id, base_name, task_type)
                    .worker_commands_partition())
            }
            _ => Ok(TaskQueue::unchecked(namespace_id, base_name, task_type)
                .normal_partition(partition)),
        }
    }

    /// Like [`Partition::from_proto`], but accepts names that are not valid.
    pub fn from_proto_unchecked(
        proto: &TaskQueueProto,
        namespace_id: &str,
        task_type: i32,
    ) -> Self {
        Self::from_proto(proto, namespace_id, task_type).unwrap_or_else(|_| {
            let queue = |name: &str| TaskQueue::unchecked(namespace_id, name, task_type);
            match TaskQueueKind::try_from(proto.kind) {
                Ok(TaskQueueKind::Sticky) => {
                    queue(&proto.normal_name).sticky_partition(&proto.name)
                }
                Ok(TaskQueueKind::WorkerCommands) => queue(&proto.name).worker_commands_partition(),
                _ => queue(&proto.name).root_partition(),
            }
        })
    }

    pub fn from_partition_proto(proto: &TaskQueuePartition, namespace_id: &str) -> Self {
        let queue = TaskQueue::unchecked(namespace_id, &proto.task_queue, proto.task_queue_type);
        match &proto.partition_id {
            Some(PartitionId::StickyName(name)) => queue.sticky_partition(name),
            Some(PartitionId::WorkerCommands(_)) => queue.worker_commands_partition(),
            Some(PartitionId::NormalPartitionId(id)) => queue.normal_partition((*id).into()),
            None => queue.root_partition(),
        }
    }

    pub fn from_rpc_name(
        rpc_name: &str,
        namespace_id: &str,
        task_type: TaskQueueType,
    ) -> Result<Self, ServiceError> {
        let (base_name, partition) = parse_rpc_name(rpc_name)?;
        Ok(
            TaskQueue::unchecked(namespace_id, base_name, task_type.into())
                .normal_partition(partition),
        )
    }

    pub fn task_queue(&self) -> &TaskQueue {
        &self.task_queue
    }

    pub fn partition_kind(&self) -> &PartitionKind {
        &self.kind
    }

    pub fn namespace_id(&self) -> &str {
        self.task_queue.namespace_id()
    }

    pub fn task_type(&self) -> i32 {
        self.task_queue.task_type
    }

    pub fn kind(&self) -> TaskQueueKind {
        match self.kind {
            PartitionKind::Normal(_) => TaskQueueKind::Normal,
            PartitionKind::Sticky(_) => TaskQueueKind::Sticky,
            PartitionKind::WorkerCommands => TaskQueueKind::WorkerCommands,
        }
    }

    fn is_normal(&self) -> bool {
        matches!(self.kind, PartitionKind::Normal(_))
    }

    /// The number of a normal partition; 0 for others.
    pub fn partition_id(&self) -> i64 {
        match self.kind {
            PartitionKind::Normal(id) => id,
            _ => 0,
        }
    }

    pub fn sticky_name(&self) -> Option<&str> {
        match &self.kind {
            PartitionKind::Sticky(name) => Some(name),
            _ => None,
        }
    }

    /// Whether this is the root of a tree of normal partitions.
    pub fn is_root(&self) -> bool {
        self.kind == PartitionKind::Normal(0)
    }

    pub fn is_child(&self) -> bool {
        self.is_normal() && !self.is_root()
    }

    /// How long to keep the metadata of an unused partition; zero for ever.
    pub fn persistence_ttl(&self) -> Duration {
        if self.is_normal() {
            Duration::ZERO
        } else {
            Duration::from_hours(24)
        }
    }

    pub fn supports_fairness(&self) -> bool {
        self.is_normal()
    }

    pub fn supports_versioning(&self) -> bool {
        self.is_normal()
    }

    pub fn supports_partitions(&self) -> bool {
        self.is_normal()
    }

    pub fn metric_tag(&self, partition_id_breakdown: bool) -> String {
        match self.kind {
            PartitionKind::Normal(id) if partition_id_breakdown => id.to_string(),
            PartitionKind::Normal(_) => "__normal__".into(),
            PartitionKind::Sticky(_) => "__sticky__".into(),
            PartitionKind::WorkerCommands => "__worker_commands__".into(),
        }
    }

    pub fn parent(&self, degree: i64) -> Result<Self, ParentError> {
        if !self.is_child() {
            return Err(ParentError::NoParent);
        }
        if degree < 1 {
            return Err(ParentError::InvalidDegree);
        }
        let parent = (self.partition_id().wrapping_add(degree - 1) / degree).wrapping_sub(1);
        Ok(self.task_queue.normal_partition(parent))
    }

    /// The name that stands for this partition in RPCs.
    pub fn rpc_name(&self) -> String {
        match &self.kind {
            PartitionKind::Sticky(name) => name.to_string(),
            PartitionKind::Normal(id) if *id != 0 => {
                format!("{NON_ROOT_PREFIX}{}/{id}", self.task_queue.name())
            }
            _ => self.task_queue.name().into(),
        }
    }

    pub fn key(&self) -> PartitionKey {
        PartitionKey {
            namespace_id: self.task_queue.family.namespace_id.clone(),
            name: match &self.kind {
                PartitionKind::Sticky(name) => name.clone(),
                _ => self.task_queue.family.name.clone(),
            },
            partition_id: self.partition_id(),
            task_type: self.task_type(),
        }
    }

    /// The key to look up in the membership ring, and which of the owners it returns to use.
    /// Partitions of a batch share a key so that they spread over different hosts.
    pub fn routing_key(&self, batch_size: i64) -> (String, i64) {
        let (namespace, name, task_type) = (
            self.namespace_id(),
            self.task_queue.name(),
            self.task_type(),
        );
        match self.kind {
            PartitionKind::Normal(id) if batch_size != 0 => match id / batch_size {
                0 => (format!("{namespace}:{name}:{task_type}"), id),
                batch => (
                    format!("{namespace}:{name}:{batch}:{task_type}"),
                    id % batch_size,
                ),
            },
            _ => (self.gradual_change_key(), 0),
        }
    }

    /// The key that decides when a gradual change of dynamic config reaches this partition.
    pub fn gradual_change_key(&self) -> String {
        format!(
            "{}:{}:{}",
            self.namespace_id(),
            self.rpc_name(),
            self.task_type()
        )
    }
}

fn reserved_family(name: &str) -> ServiceError {
    ServiceError::invalid_argument(format!(
        "task queue family name cannot have prefix /_sys/ {name}"
    ))
}

fn parse_rpc_name(rpc_name: &str) -> Result<(&str, i64), ServiceError> {
    let invalid =
        || ServiceError::invalid_argument(format!("invalid task queue partition name {rpc_name}"));
    let (base_name, partition) = match rpc_name.strip_prefix(NON_ROOT_PREFIX) {
        None => (rpc_name, 0),
        Some(rest) => {
            let (base_name, id) = rest.rsplit_once('/').ok_or_else(invalid)?;
            let id = id.parse().ok().filter(|id| *id > 0);
            if base_name.is_empty() {
                return Err(invalid());
            }
            (base_name, id.ok_or_else(invalid)?)
        }
    };
    if base_name.starts_with(NON_ROOT_PREFIX) {
        return Err(reserved_family(base_name));
    }
    Ok((base_name, partition))
}

/// Validates a task queue that may name a partition, after filling in the default name and kind.
pub fn normalize_and_validate_partition(
    task_queue: Option<&mut TaskQueueProto>,
    default_name: &str,
    max_length: i64,
) -> Result<(), ServiceError> {
    normalize(task_queue, default_name, max_length, false).map(drop)
}

/// Like [`normalize_and_validate_partition`], but rejects names of partitions.
pub fn normalize_and_validate(
    task_queue: Option<&mut TaskQueueProto>,
    default_name: &str,
    max_length: i64,
) -> Result<(), ServiceError> {
    normalize(task_queue, default_name, max_length, true).map(drop)
}

/// Like [`normalize_and_validate`], and rejects system task queues unless the parent is on one.
pub fn normalize_and_validate_user_defined(
    task_queue: Option<&mut TaskQueueProto>,
    default_name: &str,
    parent_task_queue: &str,
    max_length: i64,
) -> Result<(), ServiceError> {
    let task_queue = normalize(task_queue, default_name, max_length, true)?;
    primitives::check_internal_per_ns_task_queue_allowed(&task_queue.name, parent_task_queue)
        .map_err(ServiceError::invalid_argument)
}

fn normalize<'a>(
    task_queue: Option<&'a mut TaskQueueProto>,
    default_name: &str,
    max_length: i64,
    expect_root: bool,
) -> Result<&'a TaskQueueProto, ServiceError> {
    let task_queue = task_queue.ok_or_else(not_set)?;
    if task_queue.kind == TaskQueueKind::Unspecified as i32 {
        task_queue.kind = TaskQueueKind::Normal.into();
    }
    if task_queue.name.is_empty() {
        if default_name.is_empty() {
            return Err(ServiceError::invalid_argument("missing task queue name"));
        }
        task_queue.name = default_name.into();
    }
    validate_name(&task_queue.name, max_length, expect_root)?;
    if task_queue.kind == TaskQueueKind::Sticky as i32 && !task_queue.normal_name.is_empty() {
        validate_name(&task_queue.normal_name, max_length, false)?;
    }
    Ok(task_queue)
}

fn not_set() -> ServiceError {
    ServiceError::invalid_argument("taskQueue is not set")
}

/// Validates the name of a task queue, which must not be a partition.
pub fn validate(name: &str, max_length: i64) -> Result<(), ServiceError> {
    validate_name(name, max_length, true)
}

fn validate_name(name: &str, max_length: i64, expect_root: bool) -> Result<(), ServiceError> {
    if name.is_empty() {
        return Err(not_set());
    }
    if i64::try_from(name.len()).is_ok_and(|len| len > max_length) {
        return Err(ServiceError::invalid_argument(
            "taskQueue length exceeds limit",
        ));
    }
    if expect_root && name.starts_with(NON_ROOT_PREFIX) {
        return Err(ServiceError::invalid_argument(format!(
            "task queue name cannot start with reserved prefix {NON_ROOT_PREFIX}"
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    const WORKFLOW: TaskQueueType = TaskQueueType::Workflow;

    #[test]
    fn rpc_names() {
        let partition = Partition::from_rpc_name("/_sys/a/b/7", "ns", WORKFLOW).unwrap();
        assert_eq!(partition.task_queue().name(), "a/b");
        assert_eq!(partition.partition_id(), 7);
        assert_eq!(partition.rpc_name(), "/_sys/a/b/7");
        assert_eq!(partition.parent(3).unwrap().partition_id(), 2);
        assert_eq!(partition.routing_key(0), ("ns:/_sys/a/b/7:1".into(), 0));
        assert_eq!(partition.routing_key(5), ("ns:a/b:1:1".into(), 2));
        assert_eq!(partition.routing_key(8), ("ns:a/b:1".into(), 7));
        for (rpc_name, name, id) in [
            ("0", "0", 0),
            ("/list0", "/list0", 0),
            ("/list0/", "/list0/", 0),
            ("__temporal_sys/list0", "__temporal_sys/list0", 0),
            ("/__temporal_sys_list0", "/__temporal_sys_list0", 0),
            ("/_sys/list0/1", "list0", 1),
            ("/_sys//list0//41", "/list0/", 41),
        ] {
            let partition = Partition::from_rpc_name(rpc_name, "", WORKFLOW).unwrap();
            assert_eq!(
                (partition.task_queue().name(), partition.partition_id()),
                (name, id)
            );
            assert_eq!(partition.is_root(), id == 0);
            assert_eq!(partition.rpc_name(), rpc_name);
        }
        for name in [
            "/_sys/",
            "/_sys/0",
            "/_sys//0",
            "/_sys//1",
            "/_sys/list0",
            "/_sys/list0/0",
            "/_sys/list0/-1",
            "/_sys/list0/abc",
            "/_sys//_sys/sys/0/41",
            "/_sys/list0:verxyz:23",
            "/_sys/list0/verxyz:23",
            "/_sys/list0/verxyz#23",
        ] {
            assert!(
                Partition::from_rpc_name(name, "ns", WORKFLOW).is_err(),
                "{name}"
            );
        }
    }

    #[test]
    fn parents() {
        for (name, degree, parent) in [
            ("list0", 0, None),
            ("list0", 1, None),
            ("/_sys/list0/1", 0, None),
            ("/_sys/list0/1", 1, Some("list0")),
            ("/_sys/list0/2", 1, Some("/_sys/list0/1")),
            ("/_sys/list0/2", 2, Some("list0")),
            ("/_sys/list0/3", 2, Some("/_sys/list0/1")),
            ("/_sys/list0/6", 2, Some("/_sys/list0/2")),
            ("/_sys/list0/3", 3, Some("list0")),
            ("/_sys/list0/4", 3, Some("/_sys/list0/1")),
            ("/_sys/list0/10", 3, Some("/_sys/list0/3")),
        ] {
            let parent_of = Partition::from_rpc_name(name, "", TaskQueueType::Activity)
                .unwrap()
                .parent(degree)
                .ok();
            assert_eq!(
                parent_of.as_ref().map(Partition::rpc_name).as_deref(),
                parent,
                "{name} {degree}"
            );
            assert!(parent_of.is_none_or(|p| p.task_type() == TaskQueueType::Activity as i32));
        }
    }

    #[test]
    fn partitions_from_proto() {
        let parse = |name: &str, kind: TaskQueueKind, normal_name: &str, task_type| {
            let proto = TaskQueueProto {
                name: name.into(),
                kind: kind.into(),
                normal_name: normal_name.into(),
            };
            Partition::from_proto(&proto, "ns", i32::from(task_type))
        };
        assert!(parse("/_sys/a/23", TaskQueueKind::Sticky, "", WORKFLOW).is_err());
        assert!(parse("a", TaskQueueKind::Normal, "b", WORKFLOW).is_err());
        let child = parse("/_sys/a/23", TaskQueueKind::Normal, "", WORKFLOW).unwrap();
        assert!(child.is_child());
        assert_eq!(child.metric_tag(false), "__normal__");
        assert_eq!(child.metric_tag(true), "23");

        let name = "/temporal-sys/worker-commands/ns/key";
        let kind = TaskQueueKind::WorkerCommands;
        let commands = parse(name, kind, "", TaskQueueType::Nexus).unwrap();
        assert_eq!((commands.kind(), commands.rpc_name()), (kind, name.into()));
        assert!(!commands.is_root() && !commands.is_child());
        assert_eq!(commands.persistence_ttl(), Duration::from_hours(24));
        assert_eq!(commands.metric_tag(true), "__worker_commands__");
        assert!(parse(name, kind, "", WORKFLOW).is_err());
        assert!(parse("/_sys/a/1", kind, "", TaskQueueType::Nexus).is_err());
    }

    #[test]
    fn root_does_not_move_when_batching_is_turned_on() {
        let root = TaskQueueFamily::new("ns", "a")
            .unwrap()
            .task_queue(WORKFLOW)
            .root_partition();
        assert_eq!(root.routing_key(0), root.routing_key(6));
        assert!(TaskQueueFamily::new("ns", "/_sys/a/23").is_err());
    }

    #[test]
    fn sticky_partitions_ignore_the_normal_name_in_keys() {
        let sticky = |normal_name: &str| {
            let proto = TaskQueueProto {
                name: "worker-1".into(),
                kind: TaskQueueKind::Sticky.into(),
                normal_name: normal_name.into(),
            };
            Partition::from_proto(&proto, "ns", WORKFLOW.into()).unwrap()
        };
        assert_ne!(sticky("a"), sticky(""));
        assert_eq!(sticky("a").key(), sticky("").key());
        assert!(!sticky("a").is_root() && !sticky("a").is_child());
        assert_eq!(sticky("a").parent(1), Err(ParentError::NoParent));
    }

    #[test]
    fn normalizes() {
        let mut queue = TaskQueueProto::default();
        normalize_and_validate(Some(&mut queue), "default", 10).unwrap();
        assert_eq!(
            (queue.name.as_str(), queue.kind()),
            ("default", TaskQueueKind::Normal)
        );
        queue.name = "/_sys/a/1".into();
        assert!(normalize_and_validate(Some(&mut queue), "", 10).is_err());
        assert!(normalize_and_validate_partition(Some(&mut queue), "", 10).is_ok());
        assert!(normalize_and_validate_partition(Some(&mut queue), "", 8).is_err());
        assert!(normalize_and_validate(None, "", 10).is_err());
    }
}
