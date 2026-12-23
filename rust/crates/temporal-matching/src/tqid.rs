//! Task queue partitions and their names. Port of `go/common/tqid`.

use std::sync::Arc;
use std::time::Duration;

use temporal_proto::temporal::api::enums::v1::{TaskQueueKind, TaskQueueType};
use temporal_proto::temporal::api::taskqueue::v1::TaskQueue as TaskQueueProto;
use temporal_proto::temporal::server::api::taskqueue::v1::TaskQueuePartition;
use temporal_proto::temporal::server::api::taskqueue::v1::task_queue_partition::PartitionId;

use crate::error::{Error, Result};

/// Starts all mangled task queue names, and is not allowed at the start of others.
pub const NON_ROOT_PREFIX: &str = "/_sys/";

/// A task queue for one type of task, as users know it: a namespace, a name and a type.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct TaskQueue {
    pub namespace_id: Arc<str>,
    /// Empty for sticky queues of old clients, which do not send the normal name.
    pub name: Arc<str>,
    pub task_type: TaskQueueType,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum PartitionKind {
    /// Partition 0 is the root.
    Normal(i32),
    /// The queue of a single workflow worker, with the unique name its SDK generated.
    Sticky(Arc<str>),
    /// Carries commands from the server to one worker process.
    WorkerCommands,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Partition {
    pub task_queue: TaskQueue,
    pub kind: PartitionKind,
}

/// Identifies a partition. The kind, and the normal name of a sticky queue, are not part of it.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct PartitionKey {
    pub namespace_id: Arc<str>,
    pub name: Arc<str>,
    pub partition_id: i32,
    pub task_type: TaskQueueType,
}

impl TaskQueue {
    /// Fails if `name` looks like a mangled name.
    pub fn new(namespace_id: &str, name: &str, task_type: TaskQueueType) -> Result<Self> {
        check_family_name(name)?;
        Ok(Self::new_unchecked(namespace_id, name, task_type))
    }

    pub fn new_unchecked(namespace_id: &str, name: &str, task_type: TaskQueueType) -> Self {
        Self {
            namespace_id: namespace_id.into(),
            name: name.into(),
            task_type,
        }
    }

    /// The queue with the same name for another type of task.
    pub fn with_type(&self, task_type: TaskQueueType) -> Self {
        Self {
            task_type,
            ..self.clone()
        }
    }

    pub fn partition(&self, id: i32) -> Partition {
        self.with_kind(PartitionKind::Normal(id))
    }

    pub fn root(&self) -> Partition {
        self.partition(0)
    }

    pub fn sticky(&self, sticky_name: &str) -> Partition {
        self.with_kind(PartitionKind::Sticky(sticky_name.into()))
    }

    pub fn worker_commands(&self) -> Partition {
        self.with_kind(PartitionKind::WorkerCommands)
    }

    fn with_kind(&self, kind: PartitionKind) -> Partition {
        Partition {
            task_queue: self.clone(),
            kind,
        }
    }
}

impl Partition {
    pub fn from_proto(
        proto: &TaskQueueProto,
        namespace_id: &str,
        task_type: TaskQueueType,
    ) -> Result<Self> {
        let (name, id) = parse_rpc_name(&proto.name)?;
        let kind = proto.kind();
        let normal_name = &proto.normal_name;
        if !normal_name.is_empty() && kind != TaskQueueKind::Sticky {
            return Err(Error::invalid_argument(format!(
                "only sticky queues can have normal name. tq: {name}, normal name: {normal_name}"
            )));
        }
        let queue = |name| TaskQueue::new_unchecked(namespace_id, name, task_type);
        match kind {
            // A plain error in Go, so clients see it as unknown. It means the same as the others.
            TaskQueueKind::Sticky if id != 0 => Err(Error::invalid_argument(format!(
                "only sticky partitions can not have non-zero partition ID. base name: {name}, normal name: {normal_name}"
            ))),
            TaskQueueKind::Sticky => Ok(queue(normal_name).sticky(name)),
            TaskQueueKind::WorkerCommands if id != 0 => Err(Error::invalid_argument(format!(
                "worker-commands partitions cannot have non-zero partition ID. base name: {name}"
            ))),
            TaskQueueKind::WorkerCommands if task_type != TaskQueueType::Nexus => {
                Err(Error::invalid_argument(format!(
                    "worker-commands partitions must have nexus task type, got: {}. base name: {name}",
                    type_name(task_type)
                )))
            }
            TaskQueueKind::WorkerCommands => Ok(queue(name).worker_commands()),
            _ => Ok(queue(name).partition(id)),
        }
    }

    pub fn from_partition_proto(proto: &TaskQueuePartition, namespace_id: &str) -> Self {
        let queue =
            TaskQueue::new_unchecked(namespace_id, &proto.task_queue, proto.task_queue_type());
        match &proto.partition_id {
            Some(PartitionId::StickyName(name)) => queue.sticky(name),
            Some(PartitionId::WorkerCommands(_)) => queue.worker_commands(),
            Some(PartitionId::NormalPartitionId(id)) => queue.partition(*id),
            None => queue.root(),
        }
    }

    pub fn from_rpc_name(
        rpc_name: &str,
        namespace_id: &str,
        task_type: TaskQueueType,
    ) -> Result<Self> {
        let (name, id) = parse_rpc_name(rpc_name)?;
        Ok(TaskQueue::new_unchecked(namespace_id, name, task_type).partition(id))
    }

    pub fn namespace_id(&self) -> &str {
        &self.task_queue.namespace_id
    }

    pub fn task_type(&self) -> TaskQueueType {
        self.task_queue.task_type
    }

    /// False for sticky and worker commands queues.
    pub fn is_root(&self) -> bool {
        self.kind == PartitionKind::Normal(0)
    }

    pub fn is_child(&self) -> bool {
        self.is_normal() && !self.is_root()
    }

    /// Only normal partitions support fairness, versioning and more than one partition.
    pub fn is_normal(&self) -> bool {
        matches!(self.kind, PartitionKind::Normal(_))
    }

    pub fn is_sticky(&self) -> bool {
        matches!(self.kind, PartitionKind::Sticky(_))
    }

    /// 0 for sticky and worker commands queues.
    pub fn id(&self) -> i32 {
        match self.kind {
            PartitionKind::Normal(id) => id,
            _ => 0,
        }
    }

    pub fn proto_kind(&self) -> TaskQueueKind {
        match self.kind {
            PartitionKind::Normal(_) => TaskQueueKind::Normal,
            PartitionKind::Sticky(_) => TaskQueueKind::Sticky,
            PartitionKind::WorkerCommands => TaskQueueKind::WorkerCommands,
        }
    }

    /// How long the metadata is kept after its last write; `None` is forever.
    pub fn persistence_ttl(&self) -> Option<Duration> {
        (!self.is_normal()).then_some(Duration::from_secs(24 * 3600))
    }

    /// The `partition` metric tag.
    pub fn metric_tag(&self, partition_id_breakdown: bool) -> String {
        match self.kind {
            PartitionKind::Normal(id) if partition_id_breakdown => id.to_string(),
            PartitionKind::Normal(_) => "__normal__".into(),
            PartitionKind::Sticky(_) => "__sticky__".into(),
            PartitionKind::WorkerCommands => "__worker_commands__".into(),
        }
    }

    /// The name in RPCs. The root partition and sticky queues have bare names, others are
    /// `/_sys/<name>/<partition id>`.
    pub fn rpc_name(&self) -> String {
        match &self.kind {
            PartitionKind::Normal(0) | PartitionKind::WorkerCommands => {
                self.task_queue.name.to_string()
            }
            PartitionKind::Normal(id) => format!("{NON_ROOT_PREFIX}{}/{id}", self.task_queue.name),
            PartitionKind::Sticky(name) => name.to_string(),
        }
    }

    pub fn key(&self) -> PartitionKey {
        PartitionKey {
            namespace_id: self.task_queue.namespace_id.clone(),
            name: match &self.kind {
                PartitionKind::Sticky(name) => name.clone(),
                _ => self.task_queue.name.clone(),
            },
            partition_id: self.id(),
            task_type: self.task_type(),
        }
    }

    /// The key to look up in the hash ring to find the owner, and which of its hosts to use.
    ///
    /// With a `batch_size`, that many partitions share a key and are spread over distinct hosts.
    /// The first batch uses the key of the root without batching, so that the root does not move
    /// when batching is turned on.
    pub fn routing_key(&self, batch_size: i32) -> (String, i32) {
        let PartitionKind::Normal(id) = self.kind else {
            return (self.gradual_change_key(), 0);
        };
        if batch_size == 0 {
            return (self.gradual_change_key(), 0);
        }
        let (namespace, name) = (self.namespace_id(), &self.task_queue.name);
        let task_type = self.task_type() as i32;
        match id / batch_size {
            0 => (format!("{namespace}:{name}:{task_type}"), id),
            batch => (
                format!("{namespace}:{name}:{batch}:{task_type}"),
                id % batch_size,
            ),
        }
    }

    /// The key that decides when a gradual config change applies to this partition.
    pub fn gradual_change_key(&self) -> String {
        format!(
            "{}:{}:{}",
            self.namespace_id(),
            self.rpc_name(),
            self.task_type() as i32
        )
    }

    /// The parent in the tree of partitions, in which each has `degree` children.
    pub fn parent(&self, degree: i32) -> Result<Self> {
        if !self.is_child() {
            return Err(Error::internal("root task queue partition has no parent"));
        }
        if degree < 1 {
            return Err(Error::internal(
                "invalid task queue partition branching degree",
            ));
        }
        Ok(self
            .task_queue
            .partition((self.id() + degree - 1) / degree - 1))
    }
}

/// The name of a task type in messages, as Go prints it.
pub fn type_name(task_type: TaskQueueType) -> &'static str {
    match task_type {
        TaskQueueType::Workflow => "Workflow",
        TaskQueueType::Activity => "Activity",
        TaskQueueType::Nexus => "Nexus",
        _ => "Unspecified",
    }
}

fn check_family_name(name: &str) -> Result<()> {
    if name.starts_with(NON_ROOT_PREFIX) {
        return Err(Error::invalid_argument(format!(
            "task queue family name cannot have prefix /_sys/ {name}"
        )));
    }
    Ok(())
}

fn parse_rpc_name(rpc_name: &str) -> Result<(&str, i32)> {
    let Some(rest) = rpc_name.strip_prefix(NON_ROOT_PREFIX) else {
        return Ok((rpc_name, 0));
    };
    let (name, id) = rest
        .rsplit_once('/')
        .filter(|(name, _)| !name.is_empty())
        .and_then(|(name, id)| Some((name, id.parse::<i32>().ok()?)))
        .filter(|(_, id)| *id > 0)
        .ok_or_else(|| {
            Error::invalid_argument(format!("invalid task queue partition name {rpc_name}"))
        })?;
    check_family_name(name)?;
    Ok((name, id))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;

    const NS: &str = "my-namespace";

    fn proto(name: &str, kind: TaskQueueKind, normal_name: &str) -> TaskQueueProto {
        TaskQueueProto {
            name: name.into(),
            kind: kind as i32,
            normal_name: normal_name.into(),
        }
    }

    fn key(name: &str, partition_id: i32, task_type: TaskQueueType) -> PartitionKey {
        PartitionKey {
            namespace_id: NS.into(),
            name: name.into(),
            partition_id,
            task_type,
        }
    }

    #[test]
    fn sticky_from_proto() {
        let parse = |name, normal| {
            let proto = proto(name, TaskQueueKind::Sticky, normal);
            Partition::from_proto(&proto, NS, TaskQueueType::Workflow)
        };
        // Old clients may not send the normal name.
        for normal in ["very-normal", ""] {
            let p = parse("a8sdkf5ks", normal).unwrap();
            assert_eq!(p.namespace_id(), NS);
            assert_eq!(p.proto_kind(), TaskQueueKind::Sticky);
            assert_eq!(&*p.task_queue.name, normal);
            assert_eq!(p.rpc_name(), "a8sdkf5ks");
            assert!(!p.is_root() && !p.is_child());
            assert_eq!(p.key(), key("a8sdkf5ks", 0, TaskQueueType::Workflow));
        }
        assert!(parse("/_sys/my-basic-tq-name/23", "").is_err());
    }

    #[test]
    fn worker_commands_from_proto() {
        let name = "/temporal-sys/worker-commands/ns/key";
        let parse = |name: &str, task_type| {
            Partition::from_proto(
                &proto(name, TaskQueueKind::WorkerCommands, ""),
                NS,
                task_type,
            )
        };
        let p = parse(name, TaskQueueType::Nexus).unwrap();
        assert_eq!(p.proto_kind(), TaskQueueKind::WorkerCommands);
        assert_eq!(p.rpc_name(), name);
        assert!(!p.is_root() && !p.is_child() && !p.is_normal());
        assert_eq!(p.key(), key(name, 0, TaskQueueType::Nexus));
        assert_eq!(p.persistence_ttl(), Some(Duration::from_secs(86400)));
        assert_eq!(p.metric_tag(false), "__worker_commands__");

        assert!(parse(&format!("/_sys/{name}/1"), TaskQueueType::Nexus).is_err());
        assert!(parse(name, TaskQueueType::Workflow).is_err());
    }

    #[test]
    fn normal_from_proto() {
        let parse = |name, normal| {
            let proto = proto(name, TaskQueueKind::Normal, normal);
            Partition::from_proto(&proto, NS, TaskQueueType::Workflow)
        };
        let p = parse("my-basic-tq-name", "").unwrap();
        assert_eq!(p.rpc_name(), "my-basic-tq-name");
        assert!(p.is_root());
        assert_eq!(p.persistence_ttl(), None);
        assert_eq!(p.key(), key("my-basic-tq-name", 0, TaskQueueType::Workflow));

        assert!(parse("my-basic-tq-name", "something").is_err());

        let p = parse("/_sys/my-basic-tq-name/23", "").unwrap();
        assert_eq!(&*p.task_queue.name, "my-basic-tq-name");
        assert_eq!(p.id(), 23);
        assert_eq!(p.rpc_name(), "/_sys/my-basic-tq-name/23");
        assert!(p.is_child());
        assert_eq!(
            p.key(),
            key("my-basic-tq-name", 23, TaskQueueType::Workflow)
        );
        assert_eq!(p.parent(5).unwrap().id(), 4);
        assert_eq!(p.parent(32).unwrap().id(), 0);
        assert_eq!(p.metric_tag(false), "__normal__");
        assert_eq!(p.metric_tag(true), "23");
    }

    #[test]
    fn family_names() {
        assert!(TaskQueue::new("", "my-basic-tq-name", TaskQueueType::Workflow).is_ok());
        assert!(TaskQueue::new("", "/_sys/my-basic-tq-name/23", TaskQueueType::Workflow).is_err());
    }

    #[test]
    fn valid_rpc_names() {
        for (rpc_name, name, id) in [
            ("0", "0", 0),
            ("list0", "list0", 0),
            ("/list0", "/list0", 0),
            ("/list0/", "/list0/", 0),
            ("__temporal_sys/list0", "__temporal_sys/list0", 0),
            ("__temporal_sys/list0/", "__temporal_sys/list0/", 0),
            ("/__temporal_sys_list0", "/__temporal_sys_list0", 0),
            ("/_sys/list0/1", "list0", 1),
            ("/_sys//list0//41", "/list0/", 41),
        ] {
            let p = Partition::from_rpc_name(rpc_name, "", TaskQueueType::Workflow).unwrap();
            assert_eq!((&*p.task_queue.name, p.id()), (name, id));
            assert_eq!(p.is_root(), id == 0);
            assert_eq!(p.rpc_name(), rpc_name);
        }
    }

    #[test]
    fn invalid_rpc_names() {
        for name in [
            "/_sys/",
            "/_sys/0",
            "/_sys//1",
            "/_sys//0",
            "/_sys/list0",
            "/_sys/list0/0",
            "/_sys/list0/-1",
            "/_sys/list0/abc",
            "/_sys//_sys/sys/0/41",
            "/_sys/list0:verxyz:23",
            "/_sys/list0/verxyz:23",
            "/_sys/list0/verxyz#23",
        ] {
            let p = Partition::from_rpc_name(name, "", TaskQueueType::Workflow);
            assert!(p.is_err(), "{name}");
        }
    }

    #[test]
    fn parents() {
        for (name, degree, parent) in [
            ("list0", 0, None),
            ("list0", 1, None),
            ("/_sys/list0/1", 1, Some("list0")),
            ("/_sys/list0/2", 1, Some("/_sys/list0/1")),
            ("list0", 2, None),
            ("/_sys/list0/1", 2, Some("list0")),
            ("/_sys/list0/2", 2, Some("list0")),
            ("/_sys/list0/3", 2, Some("/_sys/list0/1")),
            ("/_sys/list0/4", 2, Some("/_sys/list0/1")),
            ("/_sys/list0/5", 2, Some("/_sys/list0/2")),
            ("/_sys/list0/6", 2, Some("/_sys/list0/2")),
            ("/_sys/list0/1", 3, Some("list0")),
            ("/_sys/list0/2", 3, Some("list0")),
            ("/_sys/list0/3", 3, Some("list0")),
            ("/_sys/list0/4", 3, Some("/_sys/list0/1")),
            ("/_sys/list0/5", 3, Some("/_sys/list0/1")),
            ("/_sys/list0/6", 3, Some("/_sys/list0/1")),
            ("/_sys/list0/7", 3, Some("/_sys/list0/2")),
            ("/_sys/list0/10", 3, Some("/_sys/list0/3")),
        ] {
            let p = Partition::from_rpc_name(name, "", TaskQueueType::Activity).unwrap();
            let got = p.parent(degree).ok();
            assert_eq!(got.as_ref().map(Partition::rpc_name).as_deref(), parent);
            assert!(got.is_none_or(|p| p.task_type() == TaskQueueType::Activity));
        }
    }

    #[test]
    fn routing_keys() {
        let queue = TaskQueue::new_unchecked("asdf1234", "some-tq", TaskQueueType::Workflow);
        let keys = |batch| -> Vec<_> {
            (0..5)
                .map(|id| queue.partition(id).routing_key(batch))
                .collect()
        };

        let unbatched = keys(0);
        assert!(unbatched.iter().all(|(_, n)| *n == 0));
        let distinct: HashSet<_> = unbatched.iter().map(|(key, _)| key).collect();
        assert_eq!(distinct.len(), 5);

        let first = "asdf1234:some-tq:1";
        let second = "asdf1234:some-tq:1:1";
        let want = [(first, 0), (first, 1), (first, 2), (second, 0), (second, 1)];
        assert_eq!(keys(3), want.map(|(key, n)| (key.to_owned(), n)));

        // The root does not move when batching is turned on.
        assert_eq!(queue.root().routing_key(0), queue.root().routing_key(6));
    }
}
