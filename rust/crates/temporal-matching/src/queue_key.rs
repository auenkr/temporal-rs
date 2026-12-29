//! Physical task queues: the queues of a partition, each with its own backlog in the database.
//! Port of `physical_task_queue_key.go`.

use std::sync::Arc;

use base64::Engine;
use base64::engine::general_purpose::{URL_SAFE, URL_SAFE_NO_PAD};
use temporal_common::tqid::{Partition, PartitionKind};
use temporal_proto::temporal::api::deployment::v1::Deployment;
use temporal_proto::temporal::server::api::deployment::v1::WorkerDeploymentVersion;
use temporal_worker_versioning::version::{from_string_v32, to_string_v31, to_string_v32};

/// Starts all names that are not the plain name of a queue.
const PREFIX: &str = "/_sys/";

#[derive(Debug, Clone, Default, PartialEq, Eq, Hash)]
pub enum QueueVersion {
    #[default]
    Unversioned,
    /// The first generation of versioning.
    VersionSet(Arc<str>),
    /// The second generation of versioning.
    BuildId(Arc<str>),
    /// A pinned queue of a worker deployment version.
    Deployment { name: Arc<str>, build_id: Arc<str> },
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct QueueKey {
    pub partition: Partition,
    pub version: QueueVersion,
}

impl QueueVersion {
    /// An empty ID is the unversioned queue.
    pub fn version_set(id: &str) -> Self {
        if id.is_empty() {
            Self::Unversioned
        } else {
            Self::VersionSet(id.into())
        }
    }

    /// An empty ID is the unversioned queue.
    pub fn build_id(id: &str) -> Self {
        if id.is_empty() {
            Self::Unversioned
        } else {
            Self::BuildId(id.into())
        }
    }

    /// Without a deployment name this is the queue of the build ID.
    pub fn deployment(name: &str, build_id: &str) -> Self {
        if name.is_empty() {
            Self::build_id(build_id)
        } else {
            Self::Deployment {
                name: name.into(),
                build_id: build_id.into(),
            }
        }
    }

    pub fn is_versioned(&self) -> bool {
        match self {
            Self::Unversioned => false,
            // As in Go, where only the build ID is looked at.
            Self::Deployment { build_id, .. } => !build_id.is_empty(),
            _ => true,
        }
    }

    pub fn to_deployment(&self) -> Option<Deployment> {
        match self {
            Self::Deployment { name, build_id } => Some(Deployment {
                series_name: name.to_string(),
                build_id: build_id.to_string(),
            }),
            _ => None,
        }
    }

    pub fn to_deployment_version(&self) -> Option<WorkerDeploymentVersion> {
        match self {
            Self::Deployment { name, build_id } => Some(WorkerDeploymentVersion {
                deployment_name: name.to_string(),
                build_id: build_id.to_string(),
            }),
            _ => None,
        }
    }

    /// The build ID of a second generation queue, otherwise empty.
    pub fn v2_build_id(&self) -> &str {
        match self {
            Self::BuildId(id) => id,
            _ => "",
        }
    }

    /// The name in the response of DescribeTaskQueuePartition. Empty for the unversioned queue.
    pub fn describe_key(&self) -> String {
        match self.to_deployment_version() {
            Some(version) => to_string_v32(Some(&version)),
            None => self.v2_build_id().into(),
        }
    }

    /// The queue that DescribeTaskQueuePartition reports for this one. As in Go, version sets are
    /// not reported: their tasks are stored in the unversioned queue, whose name they share.
    pub fn described(&self) -> Self {
        match self {
            Self::VersionSet(_) => Self::Unversioned,
            version => version.clone(),
        }
    }

    /// The queue that a build ID in a request of DescribeTaskQueuePartition selects.
    ///
    /// The names of the `loaded` queues come first, since a second generation build ID may look like
    /// a deployment version. As in Go, a loaded queue without a deployment is also `__unversioned__`.
    pub fn from_describe_id(id: &str, loaded: &[Self]) -> Self {
        if id.is_empty() {
            return Self::Unversioned;
        }
        let is_named = |version: &&Self| {
            let deployment = version.to_deployment_version();
            version.v2_build_id() == id
                || to_string_v32(deployment.as_ref()) == id
                || to_string_v31(deployment.as_ref()) == id
        };
        if let Some(version) = loaded.iter().find(is_named) {
            return version.described();
        }
        match from_string_v32(id) {
            Ok(Some(version)) => Self::deployment(&version.deployment_name, &version.build_id),
            _ => Self::build_id(id),
        }
    }

    /// The version set of a first generation queue, otherwise empty.
    pub fn version_set_id(&self) -> &str {
        match self {
            Self::VersionSet(id) => id,
            _ => "",
        }
    }

    /// The build ID metric tag.
    pub fn metric_tag(&self) -> String {
        match self {
            Self::Unversioned => String::new(),
            Self::VersionSet(id) | Self::BuildId(id) => id.to_string(),
            Self::Deployment { name, build_id } => format!("{name}:{build_id}"),
        }
    }
}

impl QueueKey {
    pub fn unversioned(partition: Partition) -> Self {
        Self::new(partition, QueueVersion::Unversioned)
    }

    pub fn new(partition: Partition, version: QueueVersion) -> Self {
        Self { partition, version }
    }

    /// The name in the database, which Go nodes have to agree on:
    ///
    /// ```text
    /// sticky                <sticky name>
    /// unversioned, root     <name>
    /// unversioned           /_sys/<name>/<partition>
    /// deployment version    /_sys/<name>/<deployment>|<build ID>#<partition>
    /// build ID              /_sys/<name>/<build ID>#<partition>
    /// version set           /_sys/<name>/<version set>:<partition>
    /// ```
    ///
    /// Deployments and build IDs are in URL-safe base64, which is padded only in the build ID form.
    pub fn persistence_name(&self) -> String {
        let PartitionKind::Normal(id) = self.partition.partition_kind() else {
            return self.partition.rpc_name();
        };
        let name = self.partition.task_queue().name();
        match &self.version {
            QueueVersion::Unversioned => self.partition.rpc_name(),
            QueueVersion::VersionSet(set) => format!("{PREFIX}{name}/{set}:{id}"),
            QueueVersion::BuildId(build_id) => {
                format!("{PREFIX}{name}/{}#{id}", URL_SAFE.encode(&**build_id))
            }
            QueueVersion::Deployment {
                name: deployment,
                build_id,
            } => format!(
                "{PREFIX}{name}/{}|{}#{id}",
                URL_SAFE_NO_PAD.encode(&**deployment),
                URL_SAFE_NO_PAD.encode(&**build_id)
            ),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::slice::from_ref;
    use temporal_common::tqid::{TaskQueue, TaskQueueFamily};
    use temporal_proto::temporal::api::enums::v1::TaskQueueType;

    fn task_queue(name: &str, task_type: TaskQueueType) -> TaskQueue {
        TaskQueueFamily::unchecked("ns", name).task_queue(task_type)
    }

    fn queue(partition: i64, version: QueueVersion) -> QueueKey {
        let queue = task_queue("tq", TaskQueueType::Workflow);
        QueueKey::new(queue.normal_partition(partition), version)
    }

    #[test]
    fn persistence_names() {
        let q = |partition, version| queue(partition, version).persistence_name();
        assert_eq!(q(0, QueueVersion::Unversioned), "tq");
        assert_eq!(q(2, QueueVersion::Unversioned), "/_sys/tq/2");
        assert_eq!(q(0, QueueVersion::version_set("abc3")), "/_sys/tq/abc3:0");
        assert_eq!(q(2, QueueVersion::build_id("abc3")), "/_sys/tq/YWJjMw==#2");
        assert_eq!(
            q(2, QueueVersion::deployment("my_app", "abc3")),
            "/_sys/tq/bXlfYXBw|YWJjMw#2"
        );

        let queue = task_queue("tq", TaskQueueType::Workflow);
        assert_eq!(
            QueueKey::unversioned(queue.sticky_partition("s")).persistence_name(),
            "s"
        );
        let name = "/temporal-sys/worker-commands/ns/key";
        let queue = task_queue(name, TaskQueueType::Nexus);
        let key = QueueKey::unversioned(queue.worker_commands_partition());
        assert_eq!(key.persistence_name(), name);
    }

    #[test]
    fn versions() {
        let v = QueueVersion::version_set("abc3");
        assert_eq!((v.version_set_id(), v.v2_build_id()), ("abc3", ""));
        assert_eq!((v.to_deployment(), v.is_versioned()), (None, true));

        let v = QueueVersion::build_id("abc3");
        assert_eq!((v.version_set_id(), v.v2_build_id()), ("", "abc3"));
        assert_eq!((v.to_deployment(), v.is_versioned()), (None, true));

        let v = QueueVersion::deployment("my_app", "abc");
        assert_eq!((v.version_set_id(), v.v2_build_id()), ("", ""));
        assert_eq!(v.to_deployment().unwrap().series_name, "my_app");
        assert_eq!(v.to_deployment_version().unwrap().build_id, "abc");
        assert_eq!(v.metric_tag(), "my_app:abc");

        assert_eq!(QueueVersion::deployment("", ""), QueueVersion::Unversioned);
        assert!(!QueueVersion::Unversioned.is_versioned());
    }

    #[test]
    fn describe_ids() {
        let build = QueueVersion::build_id("my_app:abc");
        let deployment = QueueVersion::deployment("my_app", "abc");
        let set = QueueVersion::version_set("abc3");
        let select = QueueVersion::from_describe_id;

        assert_eq!(select("my_app:abc", &[]), deployment);
        assert_eq!(select("abc", &[]), QueueVersion::build_id("abc"));
        assert_eq!(select("my_app:abc", &[set.clone(), build.clone()]), build);
        assert_eq!(select("my_app.abc", from_ref(&deployment)), deployment);
        assert_eq!(select("", from_ref(&build)), QueueVersion::Unversioned);

        let name = "__unversioned__";
        assert_eq!(select(name, &[]), QueueVersion::build_id(name));
        assert_eq!(select(name, &[deployment.clone(), build.clone()]), build);
        assert_eq!(select(name, from_ref(&set)), QueueVersion::Unversioned);

        assert_eq!(set.described(), QueueVersion::Unversioned);
        assert_eq!(build.described(), build);
        assert_eq!(deployment.described(), deployment);
    }
}
