//! What several tests need.

use std::sync::Arc;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use temporal_common::clock::{Callback, RealTimeSource, Sleep, TimeSource, Timer};
use temporal_common::go::Duration;
use temporal_common::metrics::Handler;
use temporal_dynamicconfig::Property;
use temporal_namespace::{
    Lookup, Namespace, NamespacePage, NamespacePersistence, NamespaceRecord, Registry,
};
use temporal_proto::temporal::api::deployment::v1::Deployment;
use temporal_proto::temporal::api::enums::v1::TaskQueueType;
use temporal_proto::temporal::server::api::historyservice::v1::{
    IsActivityTaskValidRequest, IsWorkflowTaskValidRequest, UnbindSessionRequest,
};
use temporal_proto::temporal::server::api::matchingservice::v1::{
    AddActivityTaskRequest, AddWorkflowTaskRequest, DescribeTaskQueuePartitionRequest,
    DescribeTaskQueuePartitionResponse, DispatchNexusTaskRequest, DispatchNexusTaskResponse,
    ForceLoadTaskQueuePartitionRequest, ForceLoadTaskQueuePartitionResponse,
    PollActivityTaskQueueRequest, PollActivityTaskQueueResponse, PollNexusTaskQueueRequest,
    PollNexusTaskQueueResponse, PollWorkflowTaskQueueRequest, PollWorkflowTaskQueueResponse,
    QueryWorkflowRequest, QueryWorkflowResponse,
};
use temporal_proto::temporal::server::api::persistence::v1::{
    NamespaceConfig, NamespaceDetail, NamespaceInfo, NamespaceReplicationConfig,
};
use tokio::time::Instant;

use crate::client::{Added, DeploymentClient, HistoryClient, MatchingClient};
use crate::error::{Error, Result};

/// Wall-clock time that passes as fast as the paused time of tokio.
#[derive(Debug)]
pub(crate) struct TokioTime {
    base: DateTime<Utc>,
    start: Instant,
}

impl TokioTime {
    pub fn started_now() -> Arc<dyn TimeSource> {
        Arc::new(Self {
            base: RealTimeSource.now(),
            start: Instant::now(),
        })
    }
}

impl TimeSource for TokioTime {
    fn now(&self) -> DateTime<Utc> {
        self.base + self.start.elapsed()
    }

    fn after_func(&self, d: Duration, f: Callback) -> Box<dyn Timer> {
        RealTimeSource.after_func(d, f)
    }

    fn sleep(&self, d: Duration) -> Sleep {
        RealTimeSource.sleep(d)
    }
}

struct Namespaces;

#[async_trait]
impl NamespacePersistence for Namespaces {
    async fn get_namespace(&self, lookup: Lookup<'_>) -> Result<NamespaceRecord> {
        let (Lookup::Id(id) | Lookup::Name(id)) = lookup;
        if !["active", "passive", "local"].contains(&id) {
            return Err(Error::namespace_not_found(id));
        }
        Ok(NamespaceRecord {
            namespace: NamespaceDetail {
                info: Some(NamespaceInfo {
                    id: id.to_owned(),
                    name: id.to_owned(),
                    ..Default::default()
                }),
                config: Some(NamespaceConfig::default()),
                replication_config: Some(NamespaceReplicationConfig {
                    active_cluster_name: id.to_owned(),
                    clusters: vec!["active".to_owned(), "passive".to_owned()],
                    ..Default::default()
                }),
                ..Default::default()
            },
            is_global: id != "local",
            notification_version: 1,
        })
    }

    async fn list_namespaces(&self, _: i32, _: Vec<u8>) -> Result<NamespacePage> {
        panic!("not started")
    }
}

/// Knows the global namespaces `active` and `passive`, which are active in the clusters of these
/// names, and the namespace `local`, which is not global. The current cluster is `active`.
pub(crate) fn namespaces() -> Arc<Registry> {
    Registry::new(
        Arc::new(Namespaces),
        "active",
        Property::fixed(Duration::SECOND),
        Property::fixed(false),
        &Handler::noop(),
    )
}

type Deadline = Option<Instant>;

/// Other services for tests that do not need any. Every call fails the test.
pub(crate) struct NoCalls;

#[async_trait]
impl MatchingClient for NoCalls {
    async fn add_workflow_task(&self, request: AddWorkflowTaskRequest, _: Deadline) -> Added {
        panic!("unexpected {request:?}")
    }

    async fn add_activity_task(&self, request: AddActivityTaskRequest, _: Deadline) -> Added {
        panic!("unexpected {request:?}")
    }

    async fn query_workflow(
        &self,
        request: QueryWorkflowRequest,
        _: Deadline,
    ) -> Result<QueryWorkflowResponse> {
        panic!("unexpected {request:?}")
    }

    async fn dispatch_nexus_task(
        &self,
        request: DispatchNexusTaskRequest,
        _: Deadline,
    ) -> Result<DispatchNexusTaskResponse> {
        panic!("unexpected {request:?}")
    }

    async fn poll_workflow_task_queue(
        &self,
        request: PollWorkflowTaskQueueRequest,
        _: Deadline,
    ) -> Result<PollWorkflowTaskQueueResponse> {
        panic!("unexpected {request:?}")
    }

    async fn poll_activity_task_queue(
        &self,
        request: PollActivityTaskQueueRequest,
        _: Deadline,
    ) -> Result<PollActivityTaskQueueResponse> {
        panic!("unexpected {request:?}")
    }

    async fn poll_nexus_task_queue(
        &self,
        request: PollNexusTaskQueueRequest,
        _: Deadline,
    ) -> Result<PollNexusTaskQueueResponse> {
        panic!("unexpected {request:?}")
    }

    async fn describe_task_queue_partition(
        &self,
        request: DescribeTaskQueuePartitionRequest,
        _: Deadline,
    ) -> Result<DescribeTaskQueuePartitionResponse> {
        panic!("unexpected {request:?}")
    }

    async fn force_load_task_queue_partition(
        &self,
        request: ForceLoadTaskQueuePartitionRequest,
        _: Deadline,
    ) -> Result<ForceLoadTaskQueuePartitionResponse> {
        panic!("unexpected {request:?}")
    }
}

/// History that still needs all tasks.
pub(crate) struct AllTasksValid;

#[async_trait]
impl HistoryClient for AllTasksValid {
    async fn is_workflow_task_valid(
        &self,
        _: IsWorkflowTaskValidRequest,
        _: Deadline,
    ) -> Result<bool> {
        Ok(true)
    }

    async fn is_activity_task_valid(
        &self,
        _: IsActivityTaskValidRequest,
        _: Deadline,
    ) -> Result<bool> {
        Ok(true)
    }

    async fn unbind_session(&self, _: UnbindSessionRequest, _: Deadline) -> Result<()> {
        Ok(())
    }
}

#[async_trait]
impl DeploymentClient for NoCalls {
    async fn register_task_queue_worker(
        &self,
        _: &Namespace,
        deployment: &Deployment,
        _: &str,
        _: TaskQueueType,
        _: Deadline,
    ) -> Result<()> {
        panic!("unexpected {deployment:?}")
    }
}
